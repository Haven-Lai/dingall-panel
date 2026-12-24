#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
N5-Wencai · 自然语言选股（同花顺问财风格）

纯标准库。服务端：把中文条件句解析成结构化条件 -> 用全市场快照过滤 -> 排序返回。
数据源：东财 push2 clist（全市场约 5570 只，含集合竞价字段 f615-f620、行业 f100、概念 f103）。
"""
import os
import re
import json
import time
import threading
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

import auction_core as ac

# ---------------------------------------------------------------- 快照
_FS = "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
_FIELDS = ("f2,f3,f5,f6,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f22,f23,f26,"
           "f100,f102,f103,f615,f616,f617,f620")
_HOSTS = ("https://push2dycalc.eastmoney.com", "https://push2.eastmoney.com")
_UT = "bd1d9ddb04089700cf9c27f6f7426281"
_LAZY_MAX = 250          # 依赖「昨日成交额」的派生条件最多算这么多只候选
_DEFAULT_LIMIT = 200
_MAX_LIMIT = 500


def _in_session():
    now = datetime.now()
    if now.weekday() >= 5:
        return False
    hm = now.hour * 100 + now.minute
    return 915 <= hm <= 1505


def _num(v):
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    return None


def _norm(r):
    code = str(r.get("f12") or "").strip()
    name = str(r.get("f14") or "").strip()
    d = {
        "code": code, "name": name,
        "price": _num(r.get("f2")), "pct": _num(r.get("f3")), "vol": _num(r.get("f5")),
        "amt": _num(r.get("f6")), "turn": _num(r.get("f8")), "pe": _num(r.get("f9")),
        "vr": _num(r.get("f10")), "high": _num(r.get("f15")), "low": _num(r.get("f16")),
        "open": _num(r.get("f17")), "pre": _num(r.get("f18")), "mcap": _num(r.get("f20")),
        "fcap": _num(r.get("f21")), "speed": _num(r.get("f22")), "pb": _num(r.get("f23")),
        "ind": str(r.get("f100") or "").strip(), "region": str(r.get("f102") or "").strip(),
        "concepts": str(r.get("f103") or "").strip(),
        "bidpct": _num(r.get("f615")), "bidamt": _num(r.get("f616")),
        "bidvol": _num(r.get("f617")), "bidturn": _num(r.get("f620")),
        "listdate": str(r.get("f26") or ""),
    }
    d["limit"] = ac._limit_pct(code, name)
    if d["high"] is not None and d["low"] is not None and d["pre"]:
        d["amp"] = round((d["high"] - d["low"]) / d["pre"] * 100, 2)
    else:
        d["amp"] = None
    d["bid_ratio"] = round(d["bidamt"] / d["fcap"] * 100, 4) if (d["bidamt"] is not None and d["fcap"]) else None
    d["limitprice"] = round(d["pre"] * (1 + d["limit"] / 100), 2) if d["pre"] else None
    d["dist"] = round((d["limitprice"] / d["price"] - 1) * 100, 2) if (d["limitprice"] and d["price"]) else None
    ld = d["listdate"]
    d["listdays"] = None
    if len(ld) == 8 and ld.isdigit():
        try:
            d["listdays"] = (datetime.now() - datetime.strptime(ld, "%Y%m%d")).days
        except Exception:
            pass
    d["board"] = _board(code)
    d["market"] = ("sh" if code.startswith(("6", "9")) else
                   "sz" if code.startswith(("0", "2", "3")) else "bj")
    d["concept_list"] = [c for c in d["concepts"].split(",") if c][:8]
    return d


def _board(code):
    if code.startswith(("300", "301")):
        return "gem"
    if code.startswith(("688", "689")):
        return "star"
    if code.startswith("60") or code.startswith(("000", "001", "002", "003")):
        return "main"
    if code.startswith(("83", "87", "43", "92", "88", "82")):
        return "bj"
    return "other"


def _fetch_host(host):
    base = ("%s/api/qt/clist/get?fs=%s&fltt=2&invt=2&fields=%s&fid=f3&po=1&pn=%%d&pz=500&np=1&ut=%s"
            % (host, _FS, _FIELDS, _UT))
    first = json.loads(ac.http_get(base % 1, timeout=6, retries=1))
    data = first.get("data") or {}
    diff = list(data.get("diff") or [])
    total = int(data.get("total") or 0)
    if not diff or total < 1000:
        raise RuntimeError("bad total=%s" % total)
    pages = (total + 499) // 500
    if pages > 1:
        def fetch(p):
            try:
                d = json.loads(ac.http_get(base % p, timeout=6, retries=1))
                return (d.get("data") or {}).get("diff") or []
            except Exception:
                return []
        with ThreadPoolExecutor(max_workers=5) as ex:
            for ch in ex.map(fetch, range(2, pages + 1)):
                diff.extend(ch)
    out = [_norm(r) for r in diff if isinstance(r, dict)]
    out = [x for x in out if x["price"] is not None and x["pre"]]
    if len(out) < 3000:
        raise RuntimeError("too few rows: %d" % len(out))
    return out


def _snapshot():
    ttl = 8 if _in_session() else 120

    def _load():
        last = None
        for host in _HOSTS:
            try:
                rows = _fetch_host(host)
                return {"rows": rows, "ts": time.time(), "host": host, "total": len(rows)}
            except Exception as e:
                last = e
        raise last or RuntimeError("eastmoney clist unavailable")

    return ac._cached(("wc_snap",), ttl, _load)


# ---------------------------------------------------------------- 字段/单位
# (key, kind, label, aliases)
_FIELD_DEFS = [
    ("bid_ratio_prev", "pct", "竞价额/昨日成交额",
     ["竞价额占昨日成交额比", "竞价额占昨日成交额", "竞价额/昨日成交额", "竞价额/昨天成交额",
      "竞价额占昨天成交额", "竞价额占昨成交额", "竞价额/昨成交额", "竞价额/昨日成交",
      "集合竞价占昨日成交额", "竞价额占比", "竞价占比"]),
    ("bid_ratio", "pct", "竞价额/流通市值",
     ["竞价额占流通市值比", "竞价额占流通市值", "竞价额/流通市值", "竞价额流通市值比", "竞价占流通市值"]),
    ("y_amt", "money", "昨日成交额", ["昨日成交额", "昨天成交额", "昨日成交金额", "昨日金额"]),
    ("y_hs", "pct", "昨日换手率", ["昨日换手率", "昨天换手率", "昨日换手", "昨天换手"]),
    ("bidpct", "pct", "竞价涨幅",
     ["集合竞价涨幅", "竞价开盘涨幅", "竞价高开幅度", "竞价涨跌幅", "开盘涨跌幅", "开盘涨幅",
      "竞价涨幅", "竞价高开", "高开幅度"]),
    ("bidturn", "pct", "竞价换手率",
     ["集合竞价换手率", "竞价换手率", "集合竞价换手", "竞价换手"]),
    ("bidamt", "money", "竞价额",
     ["集合竞价成交额", "集合竞价成交金额", "竞价成交金额", "竞价成交额", "集合竞价金额",
      "集合竞价额", "竞价金额", "竞价额"]),
    ("bidvol", "lots", "竞价量", ["集合竞价成交量", "竞价成交量", "竞价量"]),
    ("turn", "pct", "换手率", ["换手率", "换手"]),
    ("speed", "pct", "涨速", ["涨速"]),
    ("amp", "pct", "振幅", ["振幅"]),
    ("pct", "pct", "涨跌幅", ["涨跌幅", "今日涨幅", "涨幅", "涨跌"]),
    ("vr", "ratio", "量比", ["量比"]),
    ("amt", "money", "成交额", ["今日成交额", "成交额", "成交金额", "交易额", "金额"]),
    ("vol", "lots", "成交量", ["今日成交量", "成交量", "成交手数", "成交"]),
    ("fcap", "money", "流通市值", ["流通市值", "流通盘", "流通值"]),
    ("mcap", "money", "总市值", ["总市值", "市值"]),
    ("price", "price", "现价", ["最新价", "现价", "股价", "价格"]),
    ("open", "price", "今开", ["今日开盘价", "开盘价", "今开"]),
    ("pre", "price", "昨收", ["昨日收盘价", "昨收价", "昨收"]),
    ("high", "price", "最高价", ["最高价", "最高"]),
    ("low", "price", "最低价", ["最低价", "最低"]),
    ("pe", "ratio", "市盈率", ["市盈率TTM", "动态市盈率", "市盈率", "市盈TTM", "PE"]),
    ("pb", "ratio", "市净率", ["市净率", "PB"]),
    ("listdays", "days", "上市天数", ["上市天数", "上市交易日", "上市多少天"]),
    ("dist", "pct", "距涨停空间", ["距涨停空间", "距涨停", "离涨停"]),
]

_LABEL = {k: lab for k, _, lab, _ in _FIELD_DEFS}
_LABEL.update({"y_zt": "昨日涨停", "y_zb": "昨日炸板", "lbc": "连板数", "oneword": "昨日一字",
               "is_st": "ST", "board": "板块", "market": "市场", "bid_zt": "竞价涨停",
               "zt_today": "今日涨停", "ind": "行业", "concepts": "概念", "region": "地区", "name": "名称"})

_ALIAS_IDX = []
for _k, _kind, _lab, _al in _FIELD_DEFS:
    for _a in _al:
        _ALIAS_IDX.append((_a, _k, _kind))
_ALIAS_IDX.sort(key=lambda x: -len(x[0]))
_KIND = {k: kind for k, kind, _, _ in _FIELD_DEFS}
_KIND.update({"y_zt": "bool", "y_zb": "bool", "lbc": "num", "oneword": "bool", "is_st": "bool",
              "board": "str", "market": "str", "bid_zt": "bool", "zt_today": "bool"})
_LAZY = {"y_amt", "bid_ratio_prev"}

_UNIT_MULT = {"亿": 1e8, "万": 1e4, "千": 1e3, "元": 1.0, "手": 1.0, "%": 1.0, "％": 1.0,
              "倍": 1.0, "天": 1.0, "个交易日": 1.0}


def _conv(val, unit, kind):
    if kind == "money":
        if unit in ("亿", "万", "千", "元"):
            return val * _UNIT_MULT[unit]
        # 裸数字：<100 按亿，>=100 按万
        return val * (1e8 if val < 100 else 1e4)
    if kind == "lots":
        if unit == "万":
            return val * 1e4
        if unit == "亿":
            return val * 1e8
        return val
    return val


def _fmt_val(kind, v):
    if kind == "pct":
        return ("%g" % round(v, 4)) + "%"
    if kind == "money":
        if abs(v) >= 1e8:
            return ("%g" % round(v / 1e8, 4)) + "亿"
        if abs(v) >= 1e4:
            return ("%g" % round(v / 1e4, 2)) + "万"
        return ("%g" % v) + "元"
    if kind == "lots":
        if abs(v) >= 1e4:
            return ("%g" % round(v / 1e4, 4)) + "万手"
        return ("%g" % v) + "手"
    if kind == "price":
        return ("%g" % v) + "元"
    if kind == "days":
        return ("%g" % v) + "天"
    return "%g" % v


# ---------------------------------------------------------------- 解析
_NUM = r"\d+(?:\.\d+)?"
_UNIT = r"(?:%|％|亿|万|千|手|元|倍|天|个交易日)?"
_RANGE_SEP = r"(?:到|至|~|～|—|–|－|-|－)"

_OP_MAP = {
    "大于等于": ">=", "不低于": ">=", "不小于": ">=", "不少于": ">=", "大于或等于": ">=",
    "至少": ">=", "最少": ">=", ">=": ">=", "≥": ">=", "以上": ">=",
    "不超过": "<=", "不高于": "<=", "不大于": "<=", "小于等于": "<=", "至多": "<=",
    "最多": "<=", "<=": "<=", "≤": "<=", "以下": "<=", "以内": "<=",
    "大于": ">", "超过": ">", "高于": ">", "多于": ">", "突破": ">", ">": ">",
    "小于": "<", "低于": "<", "少于": "<", "不足": "<", "不到": "<", "<": "<",
    "等于": "=", "==": "=", "=": "=",
}
_OP_KEYS = sorted(_OP_MAP.keys(), key=lambda x: -len(x))
_OP_PAT = "|".join(re.escape(k) for k in _OP_KEYS)
_OP2_KEYS = ["以上", "以下", "以内", "大于等于", "不超过", "不高于", "不低于", "不小于", "不大于",
             "少于", "大于", "小于", "高于", "低于", "超过", "不足", "不到", "等于", ">=", "<=", ">", "<", "="]
_OP2_PAT = "|".join(re.escape(k) for k in sorted(set(_OP2_KEYS), key=lambda x: -len(x)))
_RE_RANGE = re.compile(r"(%s)\s*(%s)\s*%s\s*(%s)\s*(%s)" % (_NUM, _UNIT, _RANGE_SEP, _NUM, _UNIT))
_RE_OP_NUM = re.compile(r"(%s)\s*(%s)\s*(%s)?" % (_OP_PAT, _NUM, _UNIT))
_RE_NUM_OP = re.compile(r"(%s)\s*(%s)?\s*(%s)" % (_NUM, _UNIT, _OP2_PAT))

_NEG_PREFIXES = ["不包括", "不包含", "过滤掉", "排除掉", "剔除", "排除", "去掉", "去除", "不要",
                 "不含", "不是", "删掉", "删去", "除去", "非", "除"]

_RE_SORT = re.compile(
    r"^(?:按|按照|以)(.+?)(降序|升序|从高到低|从低到高|从大到小|从小到大|由高到低|由低到高|倒序|正序)?(?:排序|排列)?$")
_SORT_ASC = ("升序", "从低到高", "从小到大", "由低到高", "正序")
_RE_LIMIT = re.compile(r"^(?:只显示|仅显示|只列|显示|列出|取|前|top|TOP|Top)\s*(?:前)?\s*(\d+)\s*(?:只|个|名|条)?$")

_TAG_RULES = [
    (("竞价未涨停", "竞价不涨停", "竞价没涨停", "竞价没有涨停"), [("bid_zt", "=", False)], "竞价未涨停"),
    (("竞价涨停", "竞价一字"), [("bid_zt", "=", True)], "竞价涨停"),
    (("昨日非一字涨停", "昨天非一字涨停", "昨日非一字板", "昨日非一字", "昨天非一字"),
     [("y_zt", "=", True), ("oneword", "=", False)], "昨日非一字"),
    (("昨日一字涨停", "昨日一字板", "昨天一字板", "昨日一字", "昨天一字"),
     [("y_zt", "=", True), ("oneword", "=", True)], "昨日一字"),
    (("非一字", "不是一字"), [("oneword", "=", False)], "非一字"),
    (("一字板", "一字"), [("oneword", "=", True)], "昨日一字"),
    (("昨日炸板", "昨天炸板", "昨炸板"), [("y_zb", "=", True)], "昨日炸板"),
    (("昨日涨停", "昨天涨停", "昨涨停"), [("y_zt", "=", True)], "昨日涨停"),
    (("昨日连板", "昨天连板", "昨连板"), [("lbc", ">=", 2)], "昨日连板"),
    (("昨日首板", "昨天首板", "昨首板"), [("y_zt", "=", True), ("lbc", "=", 1)], "昨日首板"),
    (("首板",), [("lbc", "=", 1)], "昨日首板"),
    (("今日涨停", "今天涨停"), [("zt_today", "=", True)], "今日涨停"),
    (("涨停",), [("zt_today", "=", True)], "今日涨停"),
    (("红盘",), [("pct", ">", 0)], "红盘"),
    (("绿盘",), [("pct", "<", 0)], "绿盘"),
    (("高开",), [("bidpct", ">", 0)], "高开"),
    (("低开",), [("bidpct", "<", 0)], "低开"),
    (("平开",), [("bidpct", "=", 0)], "平开"),
    (("放量",), [("vr", ">=", 1.5)], "放量(量比≥1.5)"),
    (("缩量",), [("vr", "<=", 0.8)], "缩量(量比≤0.8)"),
    (("创业板",), [("board", "=", "gem")], None),
    (("科创板",), [("board", "=", "star")], None),
    (("北交所", "北证"), [("board", "=", "bj")], None),
    (("主板",), [("board", "=", "main")], None),
    (("沪市", "上证"), [("market", "=", "sh")], None),
    (("深市", "深证"), [("market", "=", "sz")], None),
    (("ST",), [("is_st", "=", True)], None),
]

_RE_IND = re.compile(r"^(?:所属)?行业(?:是|为|属于|包含|含|:)?(.+)$")
_RE_CONCEPT = re.compile(r"^(?:所属)?(?:概念|题材)(?:是|为|属于|包含|含|:)?(.+)$")
_RE_REGION = re.compile(r"^(?:所属)?地区(?:是|为|:)?(.+)$")
_RE_NAME = re.compile(r"^名称(?:包含|含|有|是|为|:)?(.+)$")
_RE_BELONG = re.compile(r"^(?:属于|是)(.+?)(?:概念|题材|板块|行业)$")
_RE_TAIL = re.compile(r"^(.+?)(概念|题材|板块|行业)$")

_TAG_SINGLE = {
    "y_zt": "昨日涨停", "y_zb": "昨日炸板", "oneword": "昨日一字", "is_st": "ST",
    "bid_zt": "竞价涨停", "zt_today": "今日涨停",
}
_BOARD_TXT = {"gem": "创业板", "star": "科创板", "bj": "北交所", "main": "主板", "other": "其他"}
_MKT_TXT = {"sh": "沪市", "sz": "深市", "bj": "北交所"}
_SYM = {">=": "≥", "<=": "≤", ">": ">", "<": "<", "=": "="}


def _norm_q(s):
    s = (s or "").replace("\u3000", " ").replace("，", ",").replace("；", ";").replace("：", ":")
    s = s.replace("＞", ">").replace("＜", "<").replace("＝", "=").replace("％", "%")
    s = s.replace("（", "(").replace("）", ")")
    return s.strip()


def _hit_kw(s, kw):
    if kw in s:
        return True
    if kw.isascii():
        return kw.upper() in s.upper()
    return False


def _match_field(s):
    """最长别名优先，返回 (alias, key, kind, pos) 或 None"""
    for alias, key, kind in _ALIAS_IDX:
        if alias in s:
            return alias, key, kind, s.index(alias)
    return None


def _fmt_num_cond(key, kind, op, a, b):
    lab = _LABEL.get(key, key)
    if op == "between":
        return "%s %s ~ %s" % (lab, _fmt_val(kind, a), _fmt_val(kind, b))
    return "%s %s %s" % (lab, _SYM.get(op, op), _fmt_val(kind, a))


def _fmt_tag_cond(field, op, a, neg):
    if field == "board":
        return ("排除" if neg else "") + _BOARD_TXT.get(a, str(a))
    if field == "market":
        return ("排除" if neg else "") + _MKT_TXT.get(a, str(a))
    if field in _TAG_SINGLE:
        base = _TAG_SINGLE[field]
        truth = bool(a)
        if neg:
            truth = not truth
        return base if truth else ("非" + base)
    lab = _LABEL.get(field, field)
    if field == "lbc" and op == "=" and a == 1:
        return "非昨日首板" if neg else "昨日首板"
    if neg:
        return "非(%s %s %s)" % (lab, _SYM.get(op, op), a)
    return "%s %s %s" % (lab, _SYM.get(op, op), a)


def _mk_num_cond(key, kind, op, a, b, neg, raw):
    c = {"kind": "num", "field": key, "op": op, "a": a, "neg": bool(neg), "raw": raw,
         "lazy": key in _LAZY}
    if op == "between":
        c["b"] = b
    txt = _fmt_num_cond(key, kind, op, a, b)
    c["text"] = ("非(" + txt + ")") if neg else txt
    return c


def _mk_tag_cond(field, op, a, neg, raw, label=None):
    if label:
        txt = label
        if neg:
            txt = txt[1:] if txt.startswith("非") else ("非" + txt)
        c = {"kind": "tag", "field": field, "op": op, "a": a, "neg": bool(neg), "raw": raw, "text": txt}
        return c
    c = {"kind": "tag", "field": field, "op": op, "a": a, "neg": bool(neg), "raw": raw,
         "text": _fmt_tag_cond(field, op, a, neg)}
    return c


def _mk_group_cond(subs, neg, raw, label):
    txt = label or " + ".join(_fmt_tag_cond(f, op, a, False) for f, op, a in subs)
    if neg:
        txt = txt[1:] if txt.startswith("非") else ("非" + txt)
    return {"kind": "group", "subs": [{"field": f, "op": op, "a": a} for f, op, a in subs],
            "neg": bool(neg), "raw": raw, "text": txt}


def _mk_text_cond(field, value, neg, raw):
    lab = {"ind": "行业", "concepts": "概念", "region": "地区", "name": "名称", "any": "关键词"}.get(field, field)
    txt = "%s 含 %s" % (lab, value)
    if neg:
        txt = "排除 " + txt
    return {"kind": "text", "field": field, "value": value, "neg": bool(neg), "raw": raw, "text": txt}


def _extract_pairs(rest, kind):
    """从剩余文本提取 (op, a[, b]) 列表"""
    rest = rest.strip()
    if not rest:
        return []
    m = _RE_RANGE.search(rest)
    if m:
        a, ua, b, ub = m.group(1), m.group(2), m.group(3), m.group(4)
        if ua and not ub:
            ub = ua
        elif ub and not ua:
            ua = ub
        va = _conv(float(a), ua or "", kind)
        vb = _conv(float(b), ub or "", kind)
        if va > vb:
            va, vb = vb, va
        return [("between", va, vb)]
    pairs = []
    for mm in _RE_OP_NUM.finditer(rest):
        op = _OP_MAP.get(mm.group(1))
        if not op:
            continue
        val = _conv(float(mm.group(2)), mm.group(3) or "", kind)
        pairs.append((op, val))
    if pairs:
        return pairs
    for mm in _RE_NUM_OP.finditer(rest):
        op = _OP_MAP.get(mm.group(3))
        if not op:
            continue
        val = _conv(float(mm.group(1)), mm.group(2) or "", kind)
        pairs.append((op, val))
    return pairs


def _parse_clause(raw, out):
    """解析一个分句，结果追加到 out（conds/sorts/limit/unparsed/warnings）"""
    s = raw.strip()
    if not s:
        return

    # 排序语句
    m = _RE_SORT.match(s)
    if m and not any(ch.isdigit() for ch in m.group(1)):
        f = _match_field(m.group(1))
        if f:
            _, key, kind, _ = f
            asc = (m.group(2) in _SORT_ASC)
            out["sorts"].append({"field": key, "label": _LABEL.get(key, key), "kind": kind, "desc": not asc})
            return

    # 前 N 只
    m = _RE_LIMIT.match(s)
    if m:
        out["limit"] = max(1, min(int(m.group(1)), _MAX_LIMIT))
        return

    # 否定前缀
    neg = False
    for p in _NEG_PREFIXES:
        if s.startswith(p) and len(s) > len(p):
            neg = True
            s = s[len(p):].strip()
            break
    if not s:
        return

    # 连板数：N连板 / N板
    m = re.fullmatch(r"(?:昨日|昨天)?\s*(\d+)\s*(?:连板|板)", s)
    if m:
        n = int(m.group(1))
        out["conds"].append(_mk_tag_cond("lbc", ">=", n, neg, raw, "昨日%d连板" % n))
        return

    # 标签类
    for kws, conds, label in _TAG_RULES:
        if any(_hit_kw(s, kw) for kw in kws):
            if len(conds) > 1:
                out["conds"].append(_mk_group_cond(conds, neg, raw, label))
            else:
                f0, op0, a0 = conds[0]
                out["conds"].append(_mk_tag_cond(f0, op0, a0, neg, raw, label))
            return

    # 文本类
    for rx, field in ((_RE_IND, "ind"), (_RE_CONCEPT, "concepts"), (_RE_REGION, "region"), (_RE_NAME, "name")):
        m = rx.match(s)
        if m:
            val = m.group(1).strip(" 的\"'“”")
            if val:
                out["conds"].append(_mk_text_cond(field, val, neg, raw))
                return
    m = _RE_BELONG.match(s)
    if m:
        out["conds"].append(_mk_text_cond("any", m.group(1).strip(" 的"), neg, raw))
        return
    m = _RE_TAIL.match(s)
    if m and len(m.group(1)) >= 2:
        field = "ind" if m.group(2) == "行业" else "any"
        out["conds"].append(_mk_text_cond(field, m.group(1).strip(" 的"), neg, raw))
        return

    # 数值字段
    f = _match_field(s)
    if f:
        alias, key, kind, pos = f
        rest = s[:pos] + " " + s[pos + len(alias):]
        pairs = _extract_pairs(rest, kind)
        if pairs:
            for p in pairs:
                if p[0] == "between":
                    out["conds"].append(_mk_num_cond(key, kind, "between", p[1], p[2], neg, raw))
                else:
                    out["conds"].append(_mk_num_cond(key, kind, p[0], p[1], None, neg, raw))
            return

    # 兜底：短关键词（行业/概念/名称任一包含）
    plain = re.sub(r"\s+", "", s)
    if (2 <= len(plain) <= 10 and not re.search(r"\d", plain)
            and not any(ch in plain for ch in "的了是吗呢怎么我你他这那")
            and not any(k in plain for k in (">", "<", "=", "大于", "小于", "超过", "低于"))):
        out["conds"].append(_mk_text_cond("any", plain, neg, raw))
        return

    out["unparsed"].append(raw.strip())


def parse_query(q):
    q = _norm_q(q)
    out = {"conds": [], "sorts": [], "limit": None, "unparsed": [], "warnings": []}
    parts = re.split(r"[,;\n\r]+", q)
    for p in parts:
        for c in re.split(r"且|并且|同时|而且|以及|\+", p):
            _parse_clause(c, out)
    return out


# ---------------------------------------------------------------- 取值/比较
def _get(row, key, ctx):
    if key == "y_zt":
        return row["code"] in ctx["pool_map"]
    if key == "y_zb":
        return row["code"] in ctx["zb_map"]
    if key == "lbc":
        x = ctx["pool_map"].get(row["code"])
        return int(x.get("lbc") or 1) if x else 0
    if key == "oneword":
        x = ctx["pool_map"].get(row["code"])
        if not x:
            return False
        try:
            fbt = int(x.get("fbt") or 0)
        except Exception:
            fbt = 0
        hs = x.get("hs")
        return bool(fbt and fbt <= 92510) or (hs is not None and float(hs or 99) < 1.5)
    if key == "y_hs":
        x = ctx["pool_map"].get(row["code"])
        if not x:
            return None
        try:
            return float(x.get("hs"))
        except Exception:
            return None
    if key == "is_st":
        return "ST" in row["name"].upper()
    if key == "bid_zt":
        return row["bidpct"] is not None and row["bidpct"] >= row["limit"] - 0.3
    if key == "zt_today":
        return row["pct"] is not None and row["pct"] >= row["limit"] - 0.3
    if key == "y_amt":
        return ctx["yamt"].get(row["code"])
    if key == "bid_ratio_prev":
        y = ctx["yamt"].get(row["code"])
        if not y or row["bidamt"] is None:
            return None
        return row["bidamt"] / y * 100
    return row.get(key)


def _cmp(v, op, a, b=None):
    if v is None:
        return False
    if isinstance(a, bool):
        if op == "=":
            return bool(v) == a
        return False
    if isinstance(a, str):
        return (v == a) if op == "=" else False
    try:
        v = float(v)
    except Exception:
        return False
    if op == ">=":
        return v >= a
    if op == ">":
        return v > a
    if op == "<=":
        return v <= a
    if op == "<":
        return v < a
    if op == "=":
        return abs(v - a) <= max(1e-6, abs(a) * 1e-9)
    if op == "between":
        return a <= v <= b
    return False


def _pass(row, c, ctx):
    if c["kind"] == "text":
        f = c["field"]
        if f == "ind":
            vals = [row["ind"]]
        elif f == "concepts":
            vals = [row["concepts"]]
        elif f == "region":
            vals = [row["region"]]
        elif f == "name":
            vals = [row["name"]]
        else:
            vals = [row["ind"], row["concepts"], row["name"]]
        v = c["value"].lower()
        hit = any(v in (x or "").lower() for x in vals)
        return (not hit) if c.get("neg") else hit
    if c["kind"] == "group":
        ok = all(_cmp(_get(row, s["field"], ctx), s["op"], s["a"]) for s in c["subs"])
        return (not ok) if c.get("neg") else ok
    v = _get(row, c["field"], ctx)
    ok = _cmp(v, c["op"], c["a"], c.get("b"))
    return (not ok) if c.get("neg") else ok


def _prev_trade_date():
    today = datetime.now().strftime("%Y%m%d")
    try:
        dates = ac.trade_dates(12) or []
    except Exception:
        dates = []
    prev = [d for d in dates if d.replace("-", "") < today]
    if prev:
        return prev[-1].replace("-", "")
    if dates:
        return dates[-1].replace("-", "")
    return None


def _fill_yamt(rows, prev_dash, ctx):
    if not prev_dash:
        return

    def one(code):
        try:
            _c, amt_wan = ac.prev_amount(code, prev_dash)
            if amt_wan:
                return code, float(amt_wan) * 1e4
        except Exception:
            pass
        return code, None

    with ThreadPoolExecutor(max_workers=10) as ex:
        for code, v in ex.map(one, [r["code"] for r in rows]):
            if v is not None:
                ctx["yamt"][code] = v


# ---------------------------------------------------------------- 查询
_POOL_FIELDS = {"y_zt", "y_zb", "lbc", "oneword", "y_hs"}


def _out_row(r, ctx):
    x = ctx["pool_map"].get(r["code"])
    return {
        "code": r["code"], "name": r["name"], "price": r["price"], "pct": r["pct"],
        "bidpct": r["bidpct"], "bidamt": r["bidamt"], "bidturn": r["bidturn"],
        "vr": r["vr"], "turn": r["turn"], "amt": r["amt"], "fcap": r["fcap"],
        "mcap": r["mcap"], "pe": r["pe"], "pb": r["pb"], "speed": r["speed"], "amp": r["amp"],
        "ind": r["ind"], "concepts": r["concept_list"][:4], "board": r["board"],
        "bid_ratio": r["bid_ratio"], "bid_ratio_prev": _get(r, "bid_ratio_prev", ctx),
        "y_amt": ctx["yamt"].get(r["code"]),
        "y_zt": x is not None, "lbc": int(x.get("lbc") or 1) if x else 0,
        "y_hs": _get(r, "y_hs", ctx), "oneword": bool(_get(r, "oneword", ctx)),
    }


def query(q, sort=None, desc=None, limit=None):
    t0 = time.time()
    q = (q or "").strip()
    if not q:
        return {"ok": False, "error": "请输入选股语句，例如：竞价涨幅3%到8%，竞价额大于3000万，流通市值30亿到300亿"}
    pq = parse_query(q)
    conds = pq["conds"]
    if not conds:
        return {"ok": False, "q": q, "error": "没识别出任何选股条件，请检查语句（可看下方“支持的条件”）",
                "unparsed": pq["unparsed"],
                "hint": "用逗号分隔多个条件；例：竞价涨幅3%到8%，竞价额大于3000万，流通市值30亿到300亿，非ST"}

    try:
        snap = _snapshot()
    except Exception as e:
        return {"ok": False, "q": q, "error": "全市场行情快照获取失败：%s" % str(e)[:160]}

    warnings = list(pq["warnings"])
    now = datetime.now()
    if now.weekday() < 5 and now.strftime("%H:%M") < "09:25":
        warnings.append("集合竞价尚未结束（9:25 撮合），竞价类字段现在还是空的/上一日值")
    elif now.weekday() < 5 and now.strftime("%H:%M") < "09:30":
        warnings.append("9:30 前还未开盘：成交额、换手率、涨跌幅等盘中字段基本为 0，请以竞价类字段为主")

    ctx = {"pool_map": {}, "zb_map": {}, "yamt": {}, "prev_date": None}
    pool_n = zb_n = 0
    need_pool = any(c["kind"] == "tag" and c["field"] in _POOL_FIELDS for c in conds)
    lazy_conds = [c for c in conds if c.get("lazy")]
    need_pool = need_pool or bool(lazy_conds)
    if need_pool:
        pdate = _prev_trade_date()
        ctx["prev_date"] = pdate
        if pdate:
            try:
                pool = ac.em_pool(pdate, "zt") or []
                ctx["pool_map"] = ac._pool_record_map(pool)
                pool_n = len(ctx["pool_map"])
            except Exception:
                warnings.append("昨日涨停池获取失败（%s），昨日涨停/连板条件可能全部不通过" % pdate)
            try:
                zb = ac.em_pool(pdate, "zb") or []
                ctx["zb_map"] = ac._pool_record_map(zb)
                zb_n = len(ctx["zb_map"])
            except Exception:
                pass

    # 排序
    sfield, sdesc = "bidpct", True
    if pq["sorts"]:
        sfield, sdesc = pq["sorts"][-1]["field"], pq["sorts"][-1]["desc"]
    if sort:
        f = _match_field(str(sort))
        sfield = f[1] if f else str(sort)
    if desc is not None:
        sdesc = bool(desc)

    def skey(r):
        v = _get(r, sfield, ctx)
        if isinstance(v, bool):
            v = 1.0 if v else 0.0
        if v is None:
            return (1, 0.0)
        return (0, -v if sdesc else v)

    rows = snap["rows"]
    base_conds = [c for c in conds if not c.get("lazy")]
    hits = [r for r in rows if all(_pass(r, c, ctx) for c in base_conds)]

    if lazy_conds:
        hits.sort(key=skey)
        if len(hits) > _LAZY_MAX:
            warnings.append("含「昨日成交额」派生条件：只对前 %d 只候选计算（命中 %d 只）" % (_LAZY_MAX, len(hits)))
            hits = hits[:_LAZY_MAX]
        pdash = None
        if ctx["prev_date"]:
            pdash = "%s-%s-%s" % (ctx["prev_date"][:4], ctx["prev_date"][4:6], ctx["prev_date"][6:])
        _fill_yamt(hits, pdash, ctx)
        hits = [r for r in hits if all(_pass(r, c, ctx) for c in lazy_conds)]
        miss = sum(1 for r in hits if _get(r, "y_amt", ctx) is None)
        if miss:
            warnings.append("其中 %d 只取不到昨日成交额（新股/停牌）" % miss)

    hits.sort(key=skey)

    lim = limit if limit else (pq["limit"] or _DEFAULT_LIMIT)
    lim = max(1, min(int(lim), _MAX_LIMIT))
    total = len(hits)
    rows_out = [_out_row(r, ctx) for r in hits[:lim]]

    return {
        "ok": True, "q": q,
        "conds": [{"text": c["text"], "kind": c["kind"], "neg": c.get("neg", False), "raw": c["raw"]} for c in conds],
        "unparsed": pq["unparsed"],
        "sort": {"field": sfield, "label": _LABEL.get(sfield, sfield), "desc": sdesc},
        "total": total, "shown": len(rows_out), "rows": rows_out,
        "universe": len(rows), "pool_date": ctx["prev_date"], "pool_n": pool_n, "zb_n": zb_n,
        "limit": lim,
        "elapsed": round(time.time() - t0, 2),
        "ts": snap["ts"], "data_time": datetime.fromtimestamp(snap["ts"]).strftime("%H:%M:%S"),
        "snap_host": snap.get("host", ""),
        "warnings": warnings,
    }


# ---------------------------------------------------------------- meta
EXAMPLES = [
    "竞价涨幅3%到8%，竞价额大于3000万，流通市值30亿到300亿，非ST，剔除创业板",
    "昨日涨停，竞价涨幅大于3%，竞价额大于3000万，竞价额/流通市值大于1%，流通市值30亿到300亿，非ST，昨日非一字",
    "竞价涨幅3%到8%，竞价额大于3000万，竞价额/流通市值大于1%，竞价额/昨日成交额8%到25%，流通市值30亿到300亿，昨日涨停，昨日换手率大于1.5%，非ST，昨日非一字",
    "涨幅大于5%，换手率大于5%，量比大于2，流通市值50亿到200亿，非ST",
    "半导体行业，竞价涨幅大于2%，流通市值小于200亿",
    "昨日连板，竞价涨幅大于3%，按竞价额降序，前20只",
]

_META_FIELDS = [
    ("竞价类", ["竞价涨幅", "竞价额", "竞价换手率", "竞价量", "竞价额/流通市值", "竞价额/昨日成交额", "高开", "低开", "竞价涨停"]),
    ("行情类", ["现价", "涨跌幅", "涨速", "今开", "昨收", "最高", "最低", "振幅", "成交量", "成交额", "换手率", "量比", "距涨停空间"]),
    ("市值/估值", ["流通市值", "总市值", "市盈率", "市净率", "上市天数"]),
    ("标签类", ["昨日涨停", "昨日连板", "首板", "昨日一字", "非一字", "昨日炸板", "今日涨停", "红盘", "绿盘", "放量", "缩量", "ST", "非ST", "创业板", "科创板", "主板", "沪市", "深市"]),
    ("文本类", ["半导体行业", "人工智能概念", "所属行业是电池", "概念包含储能", "地区是上海", "名称含光电"]),
]


def meta():
    try:
        snap = _snapshot()
        uni, dtime = snap["total"], datetime.fromtimestamp(snap["ts"]).strftime("%H:%M:%S")
    except Exception:
        uni, dtime = 0, ""
    return {"examples": EXAMPLES, "fields": [{"group": g, "items": it} for g, it in _META_FIELDS],
            "universe": uni, "data_time": dtime,
            "operators": "大于 / 大于等于 / 小于 / 小于等于 / 超过 / 不低于 / 不超过 / 3%到8% / 30亿-300亿 / 等于",
            "rules": ["逗号、分号、换行分隔条件（多条件同时满足）", "也可用「且 / 并且 / 同时 / +」连接",
                      "排除类：剔除ST、非ST、剔除创业板、不要科创板、剔除昨日一字板",
                      "金额不带单位时：数值 < 100 按「亿」，≥ 100 按「万」",
                      "排序：按竞价额降序 / 按换手率从高到低；条数：前20只"]}


# ---------------------------------------------------------------- 我的收藏（策略快照）
# 浏览器 localStorage 为主（换浏览器/清缓存也不怕服务端重启丢），服务端 .runtime 存一份快照
# 供多设备对齐：谁的时间戳（逻辑时钟，单调递增）新谁说了算，旧快照直接回传服务端最新版。
_FAV_FILE = os.path.join(ac.RUNTIME_DIR, "screener_favorites.json")
_FAV_LOCK = threading.Lock()
_FAV_MAX = 80


def _fav_clean(payload):
    """校验并规整 {updated, items:[{id,name,q,sort,desc,created,updated}]}；坏数据返回 None。"""
    if not isinstance(payload, dict):
        return None
    items = payload.get("items")
    if not isinstance(items, list):
        return None
    out, seen = [], set()
    for it in items:
        if not isinstance(it, dict):
            continue
        q = str(it.get("q") or "").strip()[:500]
        if not q:
            continue
        fid = str(it.get("id") or "").strip()[:48]
        if not fid or fid in seen:
            continue
        seen.add(fid)
        name = re.sub(r"\s+", " ", str(it.get("name") or "")).strip()[:40]
        if not name:
            name = "策略 %d" % (len(out) + 1)
        sort = it.get("sort")
        sort = str(sort).strip()[:24] if sort else ""
        try:
            created = float(it.get("created") or 0)
        except Exception:
            created = 0.0
        try:
            updated = float(it.get("updated") or 0)
        except Exception:
            updated = 0.0
        out.append({"id": fid, "name": name, "q": q, "sort": sort,
                    "desc": bool(it.get("desc", True)),
                    "created": created, "updated": updated})
    if len(out) > _FAV_MAX:
        out.sort(key=lambda x: x["updated"], reverse=True)
        out = out[:_FAV_MAX]
    try:
        upd = float(payload.get("updated") or 0)
    except Exception:
        upd = 0.0
    return {"updated": upd, "items": out}


def _fav_read():
    try:
        with open(_FAV_FILE, "r", encoding="utf-8") as f:
            d = _fav_clean(json.load(f))
        if d:
            return d
    except Exception:
        pass
    return {"updated": 0.0, "items": []}


def favorites_get():
    with _FAV_LOCK:
        cur = _fav_read()
    return {"ok": True, "updated": cur["updated"], "items": cur["items"]}


def favorites_put(payload):
    incoming = _fav_clean(payload)
    if incoming is None:
        return {"ok": False, "error": "bad payload", "updated": 0.0, "items": []}
    if incoming["updated"] <= 0:
        incoming["updated"] = time.time() * 1000
    with _FAV_LOCK:
        cur = _fav_read()
        if incoming["updated"] <= cur["updated"]:
            # 旧快照（另一端已经改过）：不回写，直接把服务端最新版回给前端对齐
            return {"ok": True, "stale": True, "updated": cur["updated"], "items": cur["items"]}
        try:
            os.makedirs(os.path.dirname(_FAV_FILE), exist_ok=True)
            tmp = _FAV_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(incoming, f, ensure_ascii=False)
            os.replace(tmp, _FAV_FILE)
        except Exception as e:
            return {"ok": False, "error": "%s: %s" % (type(e).__name__, str(e)[:120]),
                    "updated": cur["updated"], "items": cur["items"]}
    return {"ok": True, "updated": incoming["updated"], "items": incoming["items"]}
