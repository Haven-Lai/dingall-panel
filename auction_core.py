# -*- coding: utf-8 -*-
"""集合竞价四层工作台 - 云端核心 (纯标准库)

给 dingall-panel (Render) 用：
  - 问财 Layer1 语句生成
  - 粘贴问财清单 -> 腾讯快照 + 东财涨停/炸板池 + 日K -> Layer2 六维打分
  - 9:30-9:33 盘口确认状态机 (回踩不破开盘价 / 二次上冲创新高 / 跌破放弃 / 封板)
  - 今日仓位用「层」直接给出 (10层制, 单票上限3层), 空仓也照常打分和监控
"""
import os
import re
import json
import math
import time
import threading
import urllib.request
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RUNTIME_DIR = os.path.join(BASE_DIR, ".runtime")
STATE_FILE = os.path.join(RUNTIME_DIR, "auction_state.json")

CFG = {
    "ltsz_min": 30.0, "ltsz_max": 300.0,
    "min_amt": 3000.0,
    "r_turn_min": 1.0,
    "ratio_min": 8.0, "ratio_max": 25.0,
    "open_pct_min": 3.0, "open_pct_max": 8.0,
    "exclude_oneword": True, "exclude_zb": True,
    "max_pool_3d": 3,
    "min_score": 70.0, "top_n": 3,
    "pullback_band": 1.005, "abandon_line": 0.985, "breakout_confirm": 1.015,
    "watch_start": "09:29:50", "watch_end": "09:33:10",
    # 仓位：10 层制，单票上限 3 层；情绪达标 Top1/2/3 = 3/2/1 层；情绪走弱仅 Top1 试仓 1 层
    "layer_plan": [3, 2, 1], "weak_layers": 1,
    # Layer0: 全市场竞价额 / 昨日同期 >= 该值 且 昨日涨停股竞价均涨幅 > 0 才是正常层数
    "market_ratio_min": 1.0,
}

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_CACHE = {}
_CACHE_LOCK = threading.Lock()
_SCORE_LOCK = threading.Lock()
_STATE_LOCK = threading.Lock()
_STATE = None
_LAST_WATCH = {"ts": 0.0, "date": None}


# ------------------------------------------------------------ 基础抓取
def http_get(url, ref="", enc="utf-8", timeout=7, retries=2):
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Referer": ref or "https://quote.eastmoney.com/",
                "Connection": "close",
            })
            return _OPENER.open(req, timeout=timeout).read().decode(enc, "ignore")
        except Exception as e:
            last = e
            time.sleep(0.25 * (i + 1))
    raise last


def _cached(key, ttl, fn):
    now = time.time()
    with _CACHE_LOCK:
        hit = _CACHE.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    val = fn()
    with _CACHE_LOCK:
        _CACHE[key] = (time.time(), val)
    return val


def tx_code(code, mkt=None):
    if mkt in (0, "0"):
        return "sz" + code
    if mkt in (1, "1"):
        return "sh" + code
    if code.startswith(("6", "9", "5")):
        return "sh" + code
    if code.startswith(("4", "8")):
        return "bj" + code
    return "sz" + code


# ------------------------------------------------------------ 行情/数据源
def tx_snapshot(codes_mkt):
    """腾讯批量快照 -> {code: dict}。字段索引见本地 auction_agent.tx_snapshot。"""
    out = {}
    full = [tx_code(c, m) for c, m in codes_mkt]
    for i in range(0, len(full), 60):
        chunk = full[i:i + 60]
        raw = http_get("http://qt.gtimg.cn/q=" + ",".join(chunk), "http://gu.qq.com/",
                       "gbk", timeout=5, retries=1)
        for seg in raw.split(";"):
            seg = seg.strip()
            if "=" not in seg or '"' not in seg:
                continue
            try:
                body = seg.split('="', 1)[1].rstrip('"')
                f = body.split("~")
                if len(f) < 49:
                    continue
                code = f[2]
                out[code] = {
                    "code": code, "name": f[1], "price": float(f[3]), "prevclose": float(f[4]),
                    "open": float(f[5]), "vol": float(f[6] or 0), "ts": f[30], "high": float(f[33]),
                    "low": float(f[34]), "amount": float(f[37] or 0), "turnover": float(f[38] or 0),
                    "ltsz": float(f[44] or 0), "limit_up": float(f[47] or 0),
                }
            except Exception:
                continue
    return out


def tx_kline(txc, n=3):
    """腾讯日K。web.ifzq 已被 WAF 拦(501)，走 proxy.finance.qq.com 同源接口。
    行结构: [date, open, close, high, low, volume(手), {}, 换手率, 成交额(万), ...]"""
    urls = [
        "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get?param=%s,day,,,%d,qfq" % (txc, n),
        "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=%s,day,,,%d,qfq" % (txc, n),
    ]
    last = None
    for url in urls:
        try:
            d = json.loads(http_get(url, "https://gu.qq.com/", timeout=6))
            node = (d.get("data") or {}).get(txc) or {}
            rows = node.get("qfqday") or node.get("day") or []
            if rows:
                return rows
        except Exception as e:
            last = e
    if last:
        raise last
    return []


def trade_dates(n=12):
    def _load():
        rows = tx_kline("sh000001", n)
        return [r[0] for r in rows]
    return _cached(("trade_dates", n), 1800, _load)


def em_kline_amount(code):
    """东财日K: [(date, close, amount元), ...]"""
    secid = ("1." if code.startswith(("6", "9")) else "0.") + code
    path = ("/api/qt/stock/kline/get?secid=%s"
            "&fields1=f1&fields2=f51,f53,f57&klt=101&fqt=1&end=20500101&lmt=4" % secid)
    last = None
    for host in ("https://push2his.eastmoney.com", "https://push2.eastmoney.com"):
        try:
            d = json.loads(http_get(host + path, timeout=5, retries=1))
            rows = []
            for k in ((d.get("data") or {}).get("klines") or []):
                p = k.split(",")
                rows.append((p[0], float(p[1]), float(p[2])))
            if rows:
                return rows
        except Exception as e:
            last = e
    raise last or RuntimeError("no kline")


def em_pool(date8, kind="zt"):
    """东财涨停(zt)/炸板(zb)池, 按日期缓存 20 分钟"""
    def _load():
        out, pn = [], 0
        while True:
            url = ("https://push2ex.eastmoney.com/getTopic%sPool?ut=7eea3edcaed734bea9cbfc24409ed989"
                   "&dpt=wz.ztzt&Pageindex=%d&pagesize=100&sort=fbt%%3Aasc&date=%s"
                   % (kind.upper(), pn, date8))
            d = json.loads(http_get(url, "https://quote.eastmoney.com/ztb/detail", timeout=6))
            data = d.get("data") or {}
            pool = data.get("pool") or []
            out += pool
            if not pool or len(out) >= (data.get("tc") or 0):
                break
            pn += 1
        return out
    return _cached(("pool", date8, kind), 1200, _load)


def prev_amount(code, base):
    """取 code 在 base 日的(收盘价, 成交额万)：腾讯日K(带成交额万) -> 东财日K -> 量×四价均估算"""
    def _load():
        try:
            for row in reversed(tx_kline(tx_code(code), 5)):
                if row[0] == base:
                    c = float(row[2])
                    if len(row) > 8 and str(row[8]).strip():
                        try:
                            amt = float(row[8])
                            if amt > 0:
                                return c, amt
                        except Exception:
                            pass
                    o, h, l_, v = float(row[1]), float(row[3]), float(row[4]), float(row[5])
                    return c, v * 100 * ((o + h + l_ + c) / 4.0) / 1e4
        except Exception:
            pass
        try:
            for dt, close, amt in reversed(em_kline_amount(code)):
                if dt == base:
                    return close, amt / 1e4
        except Exception:
            pass
        return None, None
    return _cached(("prev", code, base), 1800, _load)


# ------------------------------------------------------------ 问财语句
def _n(v):
    return "%g" % float(v)


def hwencai_stmt(over=None):
    c = dict(CFG)
    if over:
        c.update(over)
    return ("近3日有涨停，流通市值大于%.0f亿小于%.0f亿，非ST，非北交所，今日集合竞价成交额大于%.0f万，"
            "集合竞价成交额/流通市值大于%s%%，集合竞价成交额/昨日成交额大于%s%%小于%s%%，"
            "今日开盘涨幅大于%s%%小于%s%%，今日开盘未涨停，昨日非一字涨停，昨日换手率大于1.5%%" % (
                c["ltsz_min"], c["ltsz_max"], c["min_amt"], _n(c["r_turn_min"]),
                _n(c["ratio_min"]), _n(c["ratio_max"]),
                _n(c["open_pct_min"]), _n(c["open_pct_max"])))


# ------------------------------------------------------------ Layer2 打分
def score_of(it, s, bk_active, bk_max_lbc):
    r_turn = s["amount"] / (s["ltsz"] * 100) if s["ltsz"] else 0
    ratio = s["amount"] / it["y_amt"] * 100 if it.get("y_amt") else 0
    open_pct = (s["open"] / s["prevclose"] - 1) * 100 if s["prevclose"] else 0
    if r_turn < 1.0:
        d1 = 5
    elif r_turn < 1.5:
        d1 = 15
    elif r_turn <= 2.5:
        d1 = 25
    else:
        d1 = 18
    if 10 <= ratio <= 20:
        d2 = 20
    elif 8 <= ratio <= 25:
        d2 = 14
    else:
        d2 = 4
    if 4 <= open_pct <= 7:
        d3 = 15
    elif 3 <= open_pct <= 8:
        d3 = 9
    elif open_pct > 8:
        d3 = 5
    else:
        d3 = 0
    if it["y_zt"]:
        lbc = it["lbc"]
        d4 = 20 if lbc == 1 else 14 if lbc == 2 else 8 if lbc == 3 else 4
        if it.get("fund_ratio", 0) >= 1.0:
            d4 = min(20, d4 + 5)
    else:
        d4 = 6
    n = bk_active.get(it["hybk"], 0)
    d5 = 15 if n >= 2 else (8 if n == 1 else 0)
    d6 = 5 if (it["lbc"] >= 2 and it["lbc"] == bk_max_lbc.get(it["hybk"], 0)) else 0
    dims = {"竞价换手": d1, "占比": d2, "开盘涨幅": d3, "昨日形态": d4, "题材联动": d5, "身位": d6}
    return round(d1 + d2 + d3 + d4 + d5 + d6, 1), dims


def calc_position(switch_on, picks, scored=None):
    per = {}
    if not picks or switch_on is None:
        if scored:
            txt = "今日 0 层仓（已打分 %d 只，无 ≥%d 分候选 → 空仓观察）" % (scored, CFG["min_score"])
        elif scored == 0:
            txt = "今日 0 层仓（尚未打分）"
        else:
            txt = "今日 0 层仓（尚未打分或暂无 ≥%d 分候选）" % CFG["min_score"]
        return {"layers": 0, "per_code": per, "unit": "10层制", "text": txt}
    if switch_on is False:
        per[picks[0]["code"]] = int(CFG["weak_layers"])
        total = int(CFG["weak_layers"])
        return {"layers": total, "per_code": per, "unit": "10层制",
                "text": "今日 %d 层仓（情绪走弱，仅最高分试仓）" % total}
    plan = CFG["layer_plan"]
    total = 0
    for i, x in enumerate(picks[:len(plan)]):
        per[x["code"]] = int(plan[i])
        total += int(plan[i])
    return {"layers": total, "per_code": per, "unit": "10层制",
            "text": "今日 %d 层仓（Top1/2/3 = %s 层，单票上限3层）" % (
                total, "/".join(str(v) for v in plan[:len(picks)]))}


_CODE_RE = r"(?<!\d)(?:60\d{4}|68\d{4}|00\d{4}|30\d{4})(?!\d)"
_NAME_CACHE = {}
MARKET_FILE = os.path.join(RUNTIME_DIR, "market_auction.json")


def _smartbox_decode(t):
    if "\\u" in t:
        try:
            return t.encode("ascii", "ignore").decode("unicode_escape")
        except Exception:
            return t
    return t


def smartbox_lookup(name):
    """股票名称 -> 6位代码(仅 A 股 60/68/00/30). 腾讯 smartbox 联想, 带内存缓存"""
    name = (name or "").strip()
    if len(name) < 2:
        return None
    if name in _NAME_CACHE:
        return _NAME_CACHE[name]
    hit = None
    try:
        raw = http_get("https://smartbox.gtimg.cn/s3/?q=%s&t=all&c=1" % urllib.parse.quote(name),
                       "https://gu.qq.com/", "utf-8", timeout=5, retries=1)
        cands = []
        for mkt, code, nm in re.findall(r"(sh|sz)~(\d{6})~([^~^]+)~", raw):
            if not code.startswith(("60", "68", "00", "30")):
                continue
            nm2 = _smartbox_decode(nm)
            cands.append((code, nm2))
            if nm2 == name:
                hit = code
                break
        if not hit and cands:
            hit = cands[0][0]
    except Exception:
        hit = None
    _NAME_CACHE[name] = hit
    return hit


def resolve_codes(text, name_map=None):
    """从任意文本识别股票: 6位代码 + 股票名称(名称走腾讯 smartbox) -> (codes, unresolved)"""
    text = text or ""
    codes, seen = [], set()

    def add(c):
        if c and c not in seen:
            seen.add(c)
            codes.append(c)

    for c in re.findall(_CODE_RE, text):
        add(c)
    tokens = []
    for seg in re.split(r"[\s,，、;；|/\t\r\n]+", text):
        seg = re.sub(_CODE_RE, " ", seg)
        for part in re.split(r"[\s,，、;；|/\t\r\n\(\)（）\[\]【】:：]+", seg):
            part = re.sub(r"^[\d\.\-\+#\*]+|[\d\.\-\+%#\*]+$", "", part).strip()
            if len(part) >= 2 and re.search(r"[\u4e00-\u9fff]", part):
                tokens.append(part)
    tokens = [t for t in tokens if t not in ("代码", "名称", "股票代码", "股票名称", "最新价", "现价", "涨幅", "涨跌幅", "序号", "行业", "板块", "竞价", "开盘", "市值", "流通市值")]
    name_map = name_map or {}
    unresolved = []
    for tok in tokens:
        hit = name_map.get(tok)
        if not hit and len(tok) >= 3:
            ms = [c for nm, c in name_map.items() if nm and len(nm) >= 3 and (nm in tok or tok in nm)]
            if len(set(ms)) == 1:
                hit = ms[0]
        if not hit:
            hit = smartbox_lookup(tok)
        if not hit and re.match(r"^\*?ST", tok):
            hit = smartbox_lookup(re.sub(r"^\*?ST", "", tok))
        if hit:
            add(hit)
        else:
            unresolved.append(tok)
    return codes, unresolved


def extract_codes(text):
    codes, _ = resolve_codes(text)
    return codes


def _market_archive():
    try:
        with open(MARKET_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
            if isinstance(d, dict):
                return d
    except Exception:
        pass
    return {}


def _layer0_conclusion(enabled, prem_ok, amt_ok):
    """把 Layer0 判定固化成一句结论（9:25 后不再变）"""
    if enabled is False:
        return "正常层数（3/2/1 层）· Layer0 条件已关闭"
    if prem_ok is False:
        return "今日仅最高分 1 层试仓 · ① 昨日涨停股竞价均涨幅不达标（情绪走弱）"
    if prem_ok is True and amt_ok is False:
        return "今日仅最高分 1 层试仓 · ② 全市场竞价额低于昨日同期"
    if prem_ok is True and amt_ok is None:
        return "正常层数（3/2/1 层）· ① 情绪达标；② 无昨日同期归档，按 ① 放行"
    if prem_ok is True and amt_ok is True:
        return "正常层数（3/2/1 层）· ①② 均达标"
    return "待 9:25 判定"


def _layer0_from_ctx(prem, prem_n, mk_now, mk_prev, mk_prev_date, mk_ratio, enabled=True):
    prem_ok = prem is not None and prem > 0
    amt_ok = None if mk_ratio is None else (mk_ratio >= float(CFG.get("market_ratio_min", 1.0)))
    switch_on = bool(prem_ok and (True if amt_ok is None else amt_ok)) if enabled else True
    return {
        "zt_premium": prem, "zt_n": prem_n, "prem_ok": prem_ok,
        "min_premium": 0.0, "market_amt": mk_now, "prev_amt": mk_prev,
        "prev_date": mk_prev_date, "ratio": mk_ratio,
        "ratio_min": float(CFG.get("market_ratio_min", 1.0)),
        "amt_ok": amt_ok, "ok": switch_on, "enabled": enabled,
        "conclusion": _layer0_conclusion(enabled, prem_ok, amt_ok),
    }


def market_auction_wan():
    """全市场集合竞价成交额(万): 腾讯指数快照 沪(sh000001)+深(sz399001) 成交额之和。仅 9:25-9:30 是竞价额。"""
    sn = tx_snapshot([("000001", 1), ("399001", 0)])
    tot = 0.0
    for c in ("000001", "399001"):
        x = sn.get(c)
        if x and x.get("amount"):
            tot += float(x["amount"])
    return round(tot, 0) if tot > 0 else None


def layer0_market(today=None):
    """今日全市场竞价额 vs 昨日同期归档 -> (today_wan, prev_wan, prev_date, ratio)"""
    now = datetime.now()
    today = today or now.strftime("%Y-%m-%d")
    hms = now.strftime("%H:%M:%S")
    arc = _market_archive()
    today_wan = arc.get(today)
    if "09:25:00" <= hms <= "09:30:00" and not today_wan:
        try:
            v = market_auction_wan()
            if v:
                today_wan = v
                arc[today] = v
                try:
                    os.makedirs(RUNTIME_DIR, exist_ok=True)
                    with open(MARKET_FILE, "w", encoding="utf-8") as f:
                        json.dump(arc, f, ensure_ascii=False, indent=1)
                except Exception:
                    pass
        except Exception:
            pass
    prev_days = [d for d in sorted(arc) if d < today]
    prev_date = prev_days[-1] if prev_days else None
    prev_wan = arc.get(prev_date) if prev_date else None
    ratio = round(today_wan / prev_wan, 3) if (today_wan and prev_wan) else None
    return today_wan, prev_wan, prev_date, ratio


def _pool_record_map(pool):
    m = {}
    for x in pool or []:
        c = str(x.get("c") or "").strip()
        if c:
            m[c] = x
    return m


def _item_from_pool(code, x):
    if not x:
        return {"code": code, "name": code, "mkt": 1 if code.startswith(("6", "9")) else 0,
                "hybk": "其他", "y_zt": False, "y_zb": False, "lbc": 0,
                "y_hs": None, "fbt": None, "fund_ratio": 0.0, "oneword": False}
    return {
        "code": code, "name": (x.get("n") or code).strip(),
        "mkt": x.get("m", 1 if code.startswith(("6", "9")) else 0),
        "hybk": (x.get("hybk") or "其他").strip() or "其他",
        "y_zt": True,
        "y_zb": False,
        "lbc": int(x.get("lbc") or 1),
        "y_hs": x.get("hs"),
        "fbt": x.get("fbt"),
        "fund_ratio": round((x.get("fund") or 0) / (x.get("ltsz") or 1) * 100, 2),
        "oneword": bool((x.get("fbt") or 0) <= 92510 or (x.get("hs") is not None and float(x.get("hs") or 99) < 1.5)),
    }


def _build_context(codes):
    now = datetime.now()
    today8 = now.strftime("%Y%m%d")
    dates = trade_dates(12)
    if not dates:
        raise RuntimeError("无法获取交易日历(腾讯指数K线)")
    prev_dates = [d for d in dates if d.replace("-", "") < today8]
    base = prev_dates[-1] if prev_dates else dates[-1]
    base8 = base.replace("-", "")
    idx = dates.index(base) if base in dates else len(dates) - 1
    window = dates[max(0, idx - int(CFG["max_pool_3d"]) + 1):idx + 1]

    # 并发拉近3日涨停池 + 昨日炸板池
    jobs = [(d.replace("-", ""), "zt") for d in window] + [(base8, "zb")]
    with ThreadPoolExecutor(max_workers=4) as ex:
        results = dict(zip(jobs, ex.map(lambda j: em_pool(j[0], j[1]), jobs)))
    zt_maps = {d8: _pool_record_map(results[(d8, "zt")]) for d8 in (d.replace("-", "") for d in window)}
    zb_map = _pool_record_map(results[(base8, "zb")])
    zt_base = zt_maps[base8]

    last_zt = {}
    for d8 in [d.replace("-", "") for d in window]:
        for c, x in zt_maps[d8].items():
            last_zt[c] = (d8, x)

    # 候选 + 昨日涨停池(算板块活跃度/昨日涨停溢价) 一起取快照
    universe = list(dict.fromkeys(list(codes) + list(zt_base.keys())))
    u_mkt = []
    for c in universe:
        if c in last_zt:
            x = last_zt[c][1]
            u_mkt.append((c, x.get("m", 1 if c.startswith(("6", "9")) else 0)))
        else:
            u_mkt.append((c, 1 if c.startswith(("6", "9")) else 0))
    snaps = tx_snapshot(u_mkt) if u_mkt else {}

    bk_active, bk_max_lbc = {}, {}
    for c in universe:
        s = snaps.get(c)
        if not s or s["open"] <= 0 or s["amount"] <= 0 or not s["prevclose"]:
            continue
        opct = (s["open"] / s["prevclose"] - 1) * 100
        if c in zt_base:
            x = zt_base[c]
            hybk = (x.get("hybk") or "其他").strip() or "其他"
            lbc = int(x.get("lbc") or 1)
        else:
            z = last_zt.get(c)
            hybk = ((z[1].get("hybk") or "其他").strip() if z else "其他") or "其他"
            lbc = 0
        if s["amount"] >= CFG["min_amt"] and opct >= 2.0 and hybk != "其他":
            bk_active[hybk] = bk_active.get(hybk, 0) + 1
        bk_max_lbc[hybk] = max(bk_max_lbc.get(hybk, 0), lbc)

    # 昨日涨停股今日竞价平均涨幅(情绪/仓位)
    vals = []
    for c in zt_base:
        s = snaps.get(c)
        if s and s["open"] > 0 and s["prevclose"] > 0:
            vals.append((s["open"] / s["prevclose"] - 1) * 100)
    prem = round(sum(vals) / len(vals), 2) if vals else None
    prem_n = len(vals)

    # 候选补齐昨日成交额
    cands = []
    missing_amt = []
    for c in codes:
        x = zt_base.get(c)
        it = _item_from_pool(c, x)
        if x:
            it["close"] = float(x.get("p") or 0) / 1000.0
            it["y_amt"] = float(x.get("amount") or 0) / 1e4 if x.get("amount") else None
        else:
            it["close"] = None
            it["y_amt"] = None
            z = last_zt.get(c)
            if z:
                zx = z[1]
                it["hybk"] = (zx.get("hybk") or "其他").strip() or "其他"
                it["y_zb"] = c in zb_map
                it["last_zt_date"] = "%s-%s-%s" % (z[0][:4], z[0][4:6], z[0][6:8])
                if it["y_zb"]:
                    it["name"] = (zx.get("n") or c).strip()
            else:
                it["y_zb"] = c in zb_map
        if not it["y_amt"]:
            missing_amt.append(c)
        cands.append((it, c))
    if missing_amt:
        with ThreadPoolExecutor(max_workers=6) as ex:
            res = list(ex.map(lambda c: prev_amount(c, base), missing_amt))
        amt_map = dict(zip(missing_amt, res))
        for it, c in cands:
            if not it["y_amt"] and c in amt_map:
                it["close"], it["y_amt"] = amt_map[c]

    return {"base": base, "snaps": snaps, "items": [it for it, _ in cands],
            "bk_active": bk_active, "bk_max_lbc": bk_max_lbc, "prem": prem,
            "zt_n": prem_n, "pool_zt_n": len(zt_base)}


# ------------------------------------------------------------ 状态存取
def _save_state_locked(st):
    try:
        os.makedirs(RUNTIME_DIR, exist_ok=True)
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False)
        os.replace(tmp, STATE_FILE)
    except Exception:
        pass


def _load_state_locked():
    global _STATE
    if _STATE is not None:
        return _STATE
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            _STATE = d
            return _STATE
    except Exception:
        pass
    _STATE = {"date": None, "mode": None, "cands": [], "picks": [], "watch": {}}
    return _STATE


def score_codes(codes):
    """问财清单 -> Layer2 打分 -> 仓位/候选/观察初始化 -> 存状态"""
    with _SCORE_LOCK:
        codes = list(dict.fromkeys(codes or []))
        ctx = _build_context(codes)
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        passed = []
        for it in ctx["items"]:
            c = it["code"]
            s = ctx["snaps"].get(c)
            if not s or not it.get("y_amt"):
                continue
            if s["ltsz"] <= 0 or s["prevclose"] <= 0:
                continue
            sc, dims = score_of(it, s, ctx["bk_active"], ctx["bk_max_lbc"])
            r_turn = s["amount"] / (s["ltsz"] * 100)
            ratio = s["amount"] / it["y_amt"] * 100
            opct = (s["open"] / s["prevclose"] - 1) * 100
            passed.append({
                "code": c, "name": s.get("name") or it.get("name") or c, "hybk": it["hybk"],
                "score": sc, "dims": dims,
                "open": s["open"], "prevclose": s["prevclose"], "limit_up": s["limit_up"],
                "open_pct": round(opct, 2), "amt": round(s["amount"], 0),
                "r_turn": round(r_turn, 2), "ratio": round(ratio, 2), "ltsz": s["ltsz"],
                "lbc": it["lbc"], "y_zt": bool(it["y_zt"]), "y_zb": bool(it["y_zb"]),
                "oneword": bool(it["oneword"]),
                "live_px": s["price"],
                "live_pct": round((s["price"] / s["prevclose"] - 1) * 100, 2) if s["prevclose"] > 0 else None,
                "pick": False,
            })
        passed.sort(key=lambda x: -x["score"])
        picks = [x for x in passed if x["score"] >= CFG["min_score"]][:int(CFG["top_n"])]
        for x in picks:
            x["pick"] = True
        mk_now, mk_prev, mk_prev_date, mk_ratio = layer0_market(today)
        layer0 = _layer0_from_ctx(ctx["prem"], ctx.get("zt_n"), mk_now, mk_prev, mk_prev_date, mk_ratio)
        switch_on = layer0["ok"]
        pos = calc_position(switch_on, picks, len(passed))
        tracked = picks if picks else passed[:int(CFG["top_n"])]   # 0层也照常跟踪打分前3(观察)
        watch = {}
        for x in tracked:
            watch[x["code"]] = {
                "name": x["name"], "op": x["open"], "limit_up": x["limit_up"],
                "max_high": x["open"], "pullback": False, "wave": False, "status": "等待",
            }
        st = {
            "date": today, "time": now.strftime("%H:%M:%S"), "mode": "list",
            "base_date": ctx["base"], "pool_n": ctx.get("pool_zt_n", ctx["zt_n"]),
            "switch_on": switch_on, "zt_premium": ctx["prem"], "layer0": layer0,
            "cands": passed, "picks": picks, "tracked": tracked, "watch": watch,
            "position": pos, "passed_n": len(passed),
        }
        globals()["_STATE"] = st
        _LAST_WATCH["ts"] = 0.0
        with _STATE_LOCK:
            _save_state_locked(st)
        return st


# ------------------------------------------------------------ Layer3 盘口确认
def _update_watch(st, now):
    """9:30-9:33 盘口状态机；由 /api/auction/state 轮询驱动，1.5s 节流。"""
    picks = st.get("tracked") or st.get("picks") or []
    watch = st.get("watch") or {}
    if not picks:
        return
    today = now.strftime("%Y-%m-%d")
    if st.get("date") != today:
        return
    hms = now.strftime("%H:%M:%S")
    if hms < CFG["watch_start"]:
        return
    waiting = [x for x in picks if (watch.get(x["code"]) or {}).get("status", "等待") == "等待"]
    if not waiting:
        return
    if hms > CFG["watch_end"]:
        for x in picks:
            w = watch.get(x["code"])
            if w and w.get("status") == "等待":
                w["status"] = "窗口结束"
        st["watch"] = watch
        with _STATE_LOCK:
            _save_state_locked(st)
        return
    if time.time() - _LAST_WATCH["ts"] < 1.5 and _LAST_WATCH["date"] == today:
        return
    _LAST_WATCH["ts"] = time.time()
    _LAST_WATCH["date"] = today
    pairs = [(x["code"], 1 if x["code"].startswith(("6", "9")) else 0) for x in waiting]
    try:
        snaps = tx_snapshot(pairs)
    except Exception:
        return
    changed = False
    for x in waiting:
        c = x["code"]
        w = watch.get(c) or {"name": x["name"], "op": x["open"], "limit_up": x["limit_up"],
                             "max_high": x["open"], "pullback": False, "wave": False, "status": "等待"}
        watch[c] = w
        s = snaps.get(c)
        if not s or s["price"] <= 0:
            continue
        px, op, hi, lo, lu = s["price"], w["op"], s["high"], s["low"], w["limit_up"]
        w["max_high"] = max(w.get("max_high", op), hi)
        if lo <= op * CFG["pullback_band"]:
            w["pullback"] = True
        if hi >= op * CFG["breakout_confirm"] and lo <= hi * 0.99:
            w["wave"] = True
        w["last_px"] = round(px, 2)
        if lu and px >= lu * 0.999:
            w["status"] = "封板"
            changed = True
            continue
        if px < op * CFG["abandon_line"]:
            w["status"] = "放弃"
            changed = True
            continue
        avg = (s["amount"] * 10000.0 / (s["vol"] * 100.0)) if s["vol"] > 0 else px
        avg = round(avg, 2)
        w["avg"] = avg
        trig, why = False, ""
        if w.get("pullback") and px >= op and px >= avg:
            trig, why = True, "回踩不破开盘价+站上均价"
        elif w.get("wave") and px >= w["max_high"] * 0.999:
            trig, why = True, "二次上冲创日内新高"
        if trig:
            w["status"] = "触发"
            w["trigger_px"] = px
            w["why"] = why
            w["trigger_at"] = now.strftime("%H:%M:%S")
            changed = True
    st["watch"] = watch
    if changed:
        with _STATE_LOCK:
            _save_state_locked(st)


def _attach_live(cands):
    """给打分清单挂实时涨幅: 现价/昨收-1, 2.5s 缓存"""
    if not cands:
        return
    key = ("live", tuple(c["code"] for c in cands))

    def _load():
        return tx_snapshot([(c["code"], 1 if c["code"].startswith(("6", "9")) else 0) for c in cands])

    snaps = _cached(key, 2.5, _load)
    for c in cands:
        x = snaps.get(c["code"])
        if x and x.get("price", 0) > 0 and x.get("prevclose", 0) > 0:
            c["live_px"] = x["price"]
            c["live_pct"] = round((x["price"] / x["prevclose"] - 1) * 100, 2)


_L0_TRY = {"ts": 0.0}


# ------------------------------------------------------------ Layer gemini-4-neon 大盘环境（红绿灯）
_ENV_DEF = {
    "green": {"label": "绿灯（强情绪）", "action": "开火：5~8成仓",
              "detail": "可分 2 只票买，大胆做；单票 ≤4成", "max_layers": "5~8成"},
    "yellow": {"label": "黄灯（分歧/震荡）", "action": "试错：2~3成仓",
               "detail": "只买选出来的最强 1 只，绝不摊大饼；单票 ≤4成", "max_layers": "2~3成"},
    "red": {"label": "红灯（退潮/冰点）", "action": "停手：0成仓（空仓）",
            "detail": "关掉软件，保住本金就是赢", "max_layers": "0成"},
}


_EM_LIST_FAIL = {"ts": 0.0}


def _quote_ttl():
    """9:24–9:30 竞价窗口 12s 刷新，其余时段开盘价已固定缓存 300s"""
    now = datetime.now()
    return 12 if (now.hour == 9 and 24 <= now.minute <= 30) else 300


_TX_CODES = None


def _all_codes():
    """全市场沪深 A 股代码表（tools/a_share_codes.json, 5224 只含科创板）"""
    global _TX_CODES
    if _TX_CODES is not None:
        return _TX_CODES
    try:
        with open(os.path.join(BASE_DIR, "tools", "a_share_codes.json"), "r", encoding="utf-8") as f:
            _TX_CODES = [str(c) for c in json.load(f)]
    except Exception:
        _TX_CODES = []
    return _TX_CODES


def _tx_all_quotes():
    """腾讯 qt.gtimg.cn 批量行情（首选）: 全市场 5224 只分 12 批并发，取 今开(f[5])/昨收(f[4])。"""
    def _load():
        codes = _all_codes()
        if not codes:
            return []
        chunks = [codes[i:i + 450] for i in range(0, len(codes), 450)]

        def fetch(chunk):
            try:
                raw = http_get("https://qt.gtimg.cn/q=" + ",".join(chunk), "https://gu.qq.com/",
                               "gbk", timeout=8, retries=1)
            except Exception:
                return []
            out = []
            for line in raw.split(";"):
                if '="' not in line:
                    continue
                try:
                    body = line.split('="', 1)[1].rstrip('"\r\n ')
                    f = body.split("~")
                    if len(f) < 6:
                        continue
                    code = f[2].strip()
                    if not code.startswith(("60", "68", "00", "30")):
                        continue
                    o = float(f[5]) if f[5] not in ("", "-") else 0.0
                    pc = float(f[4]) if f[4] not in ("", "-") else 0.0
                    if o <= 0 or pc <= 0:
                        continue
                    out.append({"f12": code, "f14": f[1].strip(), "f17": o, "f18": pc})
                except Exception:
                    continue
            return out
        out = []
        with ThreadPoolExecutor(max_workers=5) as ex:
            for part in ex.map(fetch, chunks):
                out.extend(part)
        return out
    return _cached(("tx_all_quotes",), _quote_ttl(), _load)


def _em_quotes():
    """东财全市场列表(首选): 56页并发, 120s 缓存。字段 f12代码 f14名称 f17今开 f18昨收"""
    def _load():
        base = ("https://push2.eastmoney.com/api/qt/clist/get?pn=%d&pz=100&po=1&np=1&fltt=2&invt=2"
                "&fid=f3&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23&fields=f12,f14,f17,f18")
        first = json.loads(http_get(base % 1, timeout=5, retries=0))
        data = first.get("data") or {}
        out = list(data.get("diff") or [])
        total = int(data.get("total") or 0)
        pages = (total + 99) // 100
        if pages > 1:
            def fetch(p):
                try:
                    d = json.loads(http_get(base % p, timeout=5, retries=1))
                    return (d.get("data") or {}).get("diff") or []
                except Exception:
                    return []
            with ThreadPoolExecutor(max_workers=6) as ex:
                for chunk in ex.map(fetch, range(2, pages + 1)):
                    out.extend(chunk)
        return out
    return _cached(("em_all_quotes",), _quote_ttl(), _load)


def _sina_quotes():
    """新浪全市场列表(备用): 同口径 今开/昨收, 120s 缓存"""
    def _load():
        cnt_raw = http_get("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
                           "Market_Center.getHQNodeStockCount?node=hs_a",
                           "https://finance.sina.com.cn/", timeout=6, retries=1).strip().strip('"')
        try:
            total = int(cnt_raw)
        except Exception:
            total = 5600
        pages = max(1, (total + 99) // 100)
        base = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
                "Market_Center.getHQNodeData?page=%d&num=100&sort=symbol&asc=1&node=hs_a&symbol=&_s_r_a=page")

        def fetch(p):
            for _ in range(2):
                try:
                    raw = http_get(base % p, "https://finance.sina.com.cn/", "gbk", timeout=7, retries=0)
                    d = json.loads(raw) or []
                    out = []
                    for x in d:
                        sym = str(x.get("symbol") or "")
                        if not sym.startswith(("sh", "sz")):
                            continue
                        out.append({"f12": str(x.get("code") or sym[2:]), "f14": x.get("name") or "",
                                    "f17": x.get("open"), "f18": x.get("settlement")})
                    return out
                except Exception:
                    time.sleep(0.2)
            return []
        out = []
        with ThreadPoolExecutor(max_workers=8) as ex:
            for chunk in ex.map(fetch, range(1, pages + 1)):
                out.extend(chunk)
        return out
    return _cached(("sina_all_quotes",), _quote_ttl(), _load)


def _em_all_quotes():
    """全市场快照：腾讯批量行情优先（~2s），不足时东财列表/新浪列表兜底。"""
    try:
        rows = _tx_all_quotes()
        if len(rows) > 3000:
            return rows
    except Exception:
        pass
    if time.time() - _EM_LIST_FAIL["ts"] >= 120:
        try:
            rows = _em_quotes()
            if rows and len(rows) > 3000:
                return rows
        except Exception:
            _EM_LIST_FAIL["ts"] = time.time()
    return _sina_quotes()


def _limit_pct(code, name):
    if code.startswith(("30", "68")):
        return 20.0
    if "ST" in (name or "").upper():
        return 5.0
    return 10.0


def _env_calc():
    """9:25 三个数据 -> 红绿灯定性。全用「今开 vs 昨收」，盘后/重启/换机重算结果不变。"""
    now = datetime.now()
    today8 = now.strftime("%Y%m%d")
    dates = trade_dates(12) or []
    prev_dates = [d for d in dates if d.replace("-", "") < today8]
    base = (prev_dates[-1] if prev_dates else (dates[-1] if dates else now.strftime("%Y-%m-%d")))
    if now.strftime("%H:%M:%S") < "09:25:00":
        return {"as_of": now.strftime("%Y-%m-%d %H:%M:%S"), "base_date": base,
                "light": "wait", "label": "等待 9:25 竞价数据", "action": "—",
                "detail": "9:25 集合竞价结束后按 红盘率 / 高标核按钮 / 全市场竞价跌停数 判定红绿灯",
                "green_hits": [], "red_hits": [], "green_n": 0, "red_n": 0}
    base8 = base.replace("-", "")

    # ① 昨日涨停股竞价红盘率 + ② 最高连板高标竞价（核按钮判定）
    zt_map = _pool_record_map(em_pool(base8, "zt"))
    pairs = [(c, x.get("m", 1 if c.startswith(("6", "9")) else 0)) for c, x in zt_map.items()]
    snaps = tx_snapshot(pairs) if pairs else {}
    zt_valid, zt_red = 0, 0
    max_lbc = 0
    for c, x in zt_map.items():
        try:
            max_lbc = max(max_lbc, int(x.get("lbc") or 1))
        except Exception:
            max_lbc = max(max_lbc, 1)
    leaders = []
    for c, x in zt_map.items():
        s = snaps.get(c)
        if not s or s.get("open", 0) <= 0 or not s.get("prevclose"):
            continue
        zt_valid += 1
        opct = (s["open"] / s["prevclose"] - 1) * 100
        if opct > 0:
            zt_red += 1
        try:
            lbc = int(x.get("lbc") or 1)
        except Exception:
            lbc = 1
        if lbc == max_lbc and lbc >= 2:
            leaders.append({"code": c, "name": (x.get("n") or s.get("name") or c).strip(),
                            "lbc": lbc, "open_pct": round(opct, 2)})
    red_rate = round(zt_red / zt_valid * 100, 1) if zt_valid else None

    if max_lbc < 2 or not leaders:
        leader_state = "无连板高标"
        leader_ok = True
        veto = False
        leader_detail = "昨日最高 %d 板，无连板高标可核" % max_lbc
    else:
        worst = min(leaders, key=lambda z: z["open_pct"])
        worst_pct = worst["open_pct"]
        # 跌停开盘或 -7% 以下开 = 核按钮（一票否决）
        if worst_pct <= -7.0:
            leader_state = "核按钮"
        elif worst_pct <= 0:
            leader_state = "分歧低开"
        else:
            leader_state = "高开/一字"
        leader_ok = leader_state == "高开/一字"
        veto = leader_state == "核按钮"
        w = worst
        leader_detail = "最高 %d 板 %s %s 开盘 %s%.2f%%（%d 只高标，最弱一只）" % (
            max_lbc, w["code"], w["name"], "+" if w["open_pct"] > 0 else "", w["open_pct"], len(leaders))

    # ③ 全市场竞价跌停数 / 红盘家数（今开 vs 昨收；跌停开盘按板块涨跌幅限制判断）
    rows = _em_all_quotes()
    mkt_valid, mkt_red, mkt_dt = 0, 0, 0
    for x in rows:
        code = str(x.get("f12") or "")
        name = str(x.get("f14") or "")
        try:
            o = float(x.get("f17"))
            pc = float(x.get("f18"))
        except Exception:
            continue
        if not code or o <= 0 or pc <= 0:
            continue
        mkt_valid += 1
        if o > pc:
            mkt_red += 1
        if name[:1] in ("N", "C"):
            continue
        lim = _limit_pct(code, name)
        limit_down = round(pc * (1 - lim / 100.0), 2)
        if o <= limit_down + 0.005:
            mkt_dt += 1

    # 绿灯/红灯各 3 条，满足 2 条即可定性；高标核按钮一票否决直接红灯
    g = [
        red_rate is not None and red_rate > 70.0,
        leader_ok and not veto,
        mkt_valid > 0 and mkt_dt <= 2 and mkt_red > 3000,
    ]
    r = [
        red_rate is not None and red_rate < 40.0,
        veto,
        mkt_valid > 0 and mkt_dt > 5 and mkt_red < 1500,
    ]
    if zt_valid == 0 and mkt_valid == 0:
        light = "wait"
    elif veto:
        light = "red"
    elif sum(r) >= 2:
        light = "red"
    elif sum(g) >= 2:
        light = "green"
    else:
        light = "yellow"
    info = _ENV_DEF.get(light, {"label": "等待 9:25 竞价数据", "action": "—", "detail": "", "max_layers": "—"})
    return {
        "as_of": now.strftime("%Y-%m-%d %H:%M:%S"), "base_date": base,
        "light": light, "label": info["label"], "action": info["action"],
        "detail": info["detail"], "max_layers": info["max_layers"],
        "red_rate": red_rate, "zt_red": zt_red, "zt_valid": zt_valid,
        "leader_max_lbc": max_lbc, "leader_state": leader_state,
        "leader_detail": leader_detail, "leaders": leaders, "veto": veto,
        "mkt_red": mkt_red, "mkt_dt": mkt_dt, "mkt_valid": mkt_valid,
        "green_hits": g, "red_hits": r, "green_n": sum(1 for v in g if v),
        "red_n": sum(1 for v in r if v),
        "thresholds": {
            "zt_red_rate": {"green": ">70%", "yellow": "40%~70%", "red": "<40%"},
            "mkt": {"green": "跌停≤2 且 红盘>3000", "red": "跌停>5 且 红盘<1500",
                    "yellow": "红盘 1500-3000"},
            "leader_veto": "-7%以下开 / 跌停开 → 一票否决红灯",
        },
    }


def market_env():
    now = datetime.now()
    ttl = 12 if (now.hour == 9 and 24 <= now.minute <= 30) else 300
    return _cached(("market_env",), ttl, _env_calc)


def _ensure_layer0(st, today):
    """Layer0 判定固化：9:25 后结论固定；状态被重启清掉也能用 ① 日线开盘口径重算并写回。"""
    try:
        layer0_market(today)   # 9:25–9:30 窗口内顺手归档全市场竞价额
    except Exception:
        pass
    if st.get("layer0"):
        l0 = st["layer0"]
        if not l0.get("conclusion"):
            l0["conclusion"] = _layer0_conclusion(l0.get("enabled", True), l0.get("prem_ok"), l0.get("amt_ok"))
            try:
                with _STATE_LOCK:
                    _save_state_locked(st)
            except Exception:
                pass
        return
    if time.time() - _L0_TRY["ts"] < 30:
        return
    _L0_TRY["ts"] = time.time()
    try:
        ctx = _build_context([])
    except Exception:
        return
    mk_now, mk_prev, mk_prev_date, mk_ratio = layer0_market(today)
    layer0 = _layer0_from_ctx(ctx.get("prem"), ctx.get("zt_n"), mk_now, mk_prev, mk_prev_date, mk_ratio)
    st["date"] = today
    st["layer0"] = layer0
    st["zt_premium"] = ctx.get("prem")
    st["switch_on"] = layer0["ok"]
    st["base_date"] = ctx.get("base")
    st["pool_n"] = ctx.get("pool_zt_n") or 0
    try:
        with _STATE_LOCK:
            _save_state_locked(st)
    except Exception:
        pass


def state_payload():
    now = datetime.now()
    today = now.strftime("%Y-%m-%d")
    with _STATE_LOCK:
        st = _load_state_locked()
    if st.get("date") != today:
        # 新的一天：清空昨日观察，但保留结构
        st = {"date": None, "mode": None, "cands": [], "picks": [], "watch": {}}
        globals()["_STATE"] = st
    else:
        try:
            _update_watch(st, now)
        except Exception:
            pass
    _ensure_layer0(st, today)
    cands = st.get("cands") or []
    picks = st.get("picks") or []
    try:
        _attach_live(cands)
    except Exception:
        pass
    pos = calc_position(st.get("switch_on"), picks, len(cands))
    try:
        env = market_env()
    except Exception:
        env = None
    sw = st.get("switch_on")
    return {
        "market_env": env,
        "date": st.get("date") or today,
        "server_time": now.strftime("%H:%M:%S"),
        "time": st.get("time"),
        "mode": st.get("mode"),
        "query": hwencai_stmt(),
        "base_date": st.get("base_date"),
        "pool_base": st.get("base_date"),
        "pool_n": st.get("pool_n") or 0,
        "switch_on": sw,
        "zt_premium": st.get("zt_premium"),
        "layer0": st.get("layer0") or None,
        "position": pos,
        "passed_n": len(cands),
        "cands": cands,
        "picks": picks,
        "tracked": st.get("tracked") or (picks if picks else cands[:int(CFG["top_n"])]),
        "watch": st.get("watch") or {},
        "stats": {},
        "non_auction": not (now.hour == 9 and 24 <= now.minute <= 36),
    }


def score_text(text):
    codes, unresolved = resolve_codes(text, None)
    if not codes:
        hint = ("识别到名称但没匹配到 A 股: %s" % "、".join(unresolved[:6])) if unresolved else "没解析到股票代码或名称（支持 6 位代码 / 股票名称）"
        return {"ok": False, "error": hint, "unresolved": unresolved}
    try:
        score_codes(codes)
    except Exception as e:
        return {"ok": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200])}
    return {"ok": True, "codes": codes, "unresolved": unresolved, "state": state_payload()}


# ============================================================
# 竞价分析系统（9:15–9:30 集合竞价数据选股，锁定后开盘不重选）
#   - 9:29:30 起在"竞价时段"用实时快照锁定（那一刻 f5/f6/f10 就是竞价量/额/量比）
#   - 9:30 后若当天还没锁过：用东财竞价字段回填（f615 竞价涨幅 / f616 竞价额 / f617 竞价量
#     / f620 竞价换手 / f17 开盘价），同样只吃竞价数据，不拿盘中累计成交额算分
#   - 结果写入 .runtime/analysis_lock.json，按日期固定：任何设备/刷新都返回同一份，不再重选
# ============================================================
ANALYSIS_FILE = os.path.join(RUNTIME_DIR, "analysis_lock.json")
_AN_LOCK = threading.Lock()
_AN_UT = "bd1d9ddb04089700cf9c27f6f7426281"
_AN_FIELDS = ("f2,f3,f5,f6,f10,f12,f14,f17,f18,f20,f21,f22,f100,f102,f103,"
              "f615,f616,f617,f620")
_AN_CLIST = ("https://push2dycalc.eastmoney.com/api/qt/clist/get?fs=m:1+t:2,m:0+t:6,m:0+t:80"
             "&fltt=2&invt=2&fields=%s&fid=f615&po=1&pn=1&pz=100&np=1&ut=%s" % (_AN_FIELDS, _AN_UT))
_AN_READY_FROM = 9 * 60 + 25 + 10 / 60.0   # 9:25:10 竞价撮合数据就绪
_AN_LOCK_AT = 9 * 60 + 29.5                # 9:29:30 自动锁定


def _an_hm(now):
    return now.hour * 60 + now.minute + now.second / 60.0 + now.microsecond / 60000000.0


def _an_phase(now):
    m = _an_hm(now)
    if m < 9 * 60 + 15:
        return "PRE"
    if m < _AN_READY_FROM:
        return "AUCTION"
    if m < 9 * 60 + 30:
        return "READY"
    return "OPEN"


def _an_num(v):
    try:
        if v is None or v == "" or v == "-":
            return None
        x = float(v)
        return x if math.isfinite(x) else None
    except Exception:
        return None


def _an_clamp01(x):
    return 0.0 if not math.isfinite(x) else max(0.0, min(1.0, x))


def _an_cap_score(fcap):
    if not fcap or fcap <= 0:
        return 0.3
    v = fcap / 1e8
    if v < 50:
        return 1.0
    if v < 100:
        return 0.8
    if v < 200:
        return 0.55
    return 0.3


def _an_amt_score(amount):
    if not amount or amount <= 0:
        return 0.0
    return _an_clamp01((math.log10(amount) - 6) / 3.0)


def _an_bid_tier(b):
    if b >= 7:
        return 1.0
    if b >= 5:
        return 0.85
    if b >= 3:
        return 0.65
    if b >= 1:
        return 0.45
    if b >= 0:
        return 0.25
    return 0.1


def _an_score(x, right=False):
    """与页面一致的 5 维评分: 竞价涨幅30 竞价换手25 量比15 竞价额15 流通市值15"""
    s_bid = _an_bid_tier(x["bidChg"]) if right else _an_clamp01(x["bidChg"] / 7.0)
    s_turn = _an_clamp01(x["turnover"] / 3.0)
    s_vr = _an_clamp01(x["vr"] / 10.0)
    s_amt = _an_amt_score(x["amount"])
    s_cap = _an_cap_score(x["fcap"])
    return 100.0 * (0.30 * s_bid + 0.25 * s_turn + 0.15 * s_vr + 0.15 * s_amt + 0.15 * s_cap)


def _an_is_trading_day(today_str):
    t8 = today_str.replace("-", "")
    try:
        if today_str in (trade_dates(15) or []):
            return True
    except Exception:
        pass
    # 9:25–9:30 指数当日 K 线可能还没生成：用指数快照的行情时间戳兜底
    try:
        raw = http_get("http://qt.gtimg.cn/q=sh000001", "http://gu.qq.com/", "gbk", timeout=5, retries=1)
        if '="' in raw:
            body = raw.split('="', 1)[1].rsplit('"', 1)[0]
            f = body.split("~")
            ts = f[30] if len(f) > 30 else ""
            if len(ts) >= 8 and ts[:8] == t8:
                return True
    except Exception:
        pass
    return False


def _an_yest_zt(today_str):
    """上一交易日涨停池代码集合（剔除昨日涨停）。回退最近 6 个工作日。"""
    base = datetime.strptime(today_str, "%Y-%m-%d")
    tried = 0
    i = 1
    while tried < 6 and i < 15:
        d = base - timedelta(days=i)
        i += 1
        if d.weekday() >= 5:
            continue
        tried += 1
        ds = d.strftime("%Y%m%d")
        try:
            pool = em_pool(ds, "zt") or []
        except Exception:
            pool = []
        if pool:
            codes = set()
            for it in pool:
                c = str(it.get("c") or it.get("code") or "")
                if c:
                    codes.add(c[-6:] if len(c) > 6 else c)
            if codes:
                return codes, ds
    return set(), ""


def _an_avg5_vol(code, today_str):
    """前 5 个交易日日均成交量（手），腾讯日K，不含今日。"""
    def _load():
        try:
            rows = tx_kline(tx_code(code), 12) or []
        except Exception:
            return None
        vols = []
        for r in rows:
            try:
                if len(r) > 5 and str(r[0]) < today_str:
                    v = float(r[5])
                    if v > 0:
                        vols.append(v)
            except Exception:
                continue
        vols = vols[-5:]
        return (sum(vols) / len(vols)) if vols else None
    return _cached(("an_avg5vol", code, today_str), 1800, _load)


def _an_fetch_rows():
    d = json.loads(http_get(_AN_CLIST, timeout=9, retries=3))
    rows = ((d.get("data") or {}).get("diff")) or []
    if not rows:
        raise RuntimeError("东财竞价快照为空")
    return rows


def _an_item(s, live, vr_map=None, today_str=""):
    """把一行东财数据转成打分子项。live=True: 9:25–9:30 快照(f5/f6/f10 即竞价值)；
    live=False: 盘后用竞价字段回填(f616/f617/f620/f17)，不碰盘中累计字段。"""
    code = str(s.get("f12") or "")
    name = str(s.get("f14") or "")
    bid = _an_num(s.get("f615"))
    if bid is None:
        bid = _an_num(s.get("f3"))
    real = _an_num(s.get("f3"))
    fcap_raw = _an_num(s.get("f21"))
    if live:
        price = _an_num(s.get("f2"))
        vol = _an_num(s.get("f5"))
        amount = _an_num(s.get("f6"))
        vr = _an_num(s.get("f10")) or 0.0
        fcap = fcap_raw
        turnover = _an_num(s.get("f620"))
        if turnover is None and vol and price and fcap and fcap > 0:
            turnover = vol * 100 * price / fcap * 100
    else:
        price = _an_num(s.get("f17"))
        if not price or price <= 0:
            price = _an_num(s.get("f2"))
        vol = _an_num(s.get("f617"))
        amount = _an_num(s.get("f616"))
        turnover = _an_num(s.get("f620"))
        px_now = _an_num(s.get("f2"))
        fcap = fcap_raw
        if fcap_raw and px_now and px_now > 0 and price and price > 0:
            fcap = fcap_raw * price / px_now   # 流通市值按开盘价折算（f21 是现价口径）
        if turnover is None and vol and price and fcap and fcap > 0:
            turnover = vol * 100 * price / fcap * 100
        a5 = (vr_map or {}).get(code)
        # 竞价量比 ≈ 竞价量 / (5日均量/240) = 竞价量折算成 1 分钟的倍数
        vr = (vol * 240.0 / a5) if (vol and a5 and a5 > 0) else 0.0
    if bid is None or price is None or vol is None or amount is None or turnover is None or fcap is None:
        return None
    return {
        "code": code, "name": name, "bidChg": bid, "real": real if real is not None else bid,
        "price": price, "vol": vol, "amount": amount, "fcap": fcap,
        "turnover": turnover, "vr": vr, "speed": _an_num(s.get("f22")) or 0.0,
        "industry": s.get("f100") or "-", "province": s.get("f102") or "-",
        "concept": s.get("f103") or "-",
    }


def _an_eligible(x, yest):
    if not x or not x["code"] or not x["name"]:
        return False
    if "ST" in x["name"]:
        return False
    if not (x["bidChg"] > 0):
        return False
    if not (x["vol"] > 0 and x["amount"] > 0):
        return False
    if x["code"] in yest:
        return False
    return True


def _an_build_record(today_str, now, live):
    rows = _an_fetch_rows()
    yest, yest_date = _an_yest_zt(today_str)
    vr_map = {}
    if not live:
        codes = [str(r.get("f12") or "") for r in rows]
        codes = [c for c in codes if c]
        try:
            with ThreadPoolExecutor(max_workers=8) as ex:
                for c, v in zip(codes, ex.map(lambda c: _an_avg5_vol(c, today_str), codes)):
                    vr_map[c] = v
        except Exception:
            vr_map = {}
    left_all, right_all = [], []
    for s in rows:
        x = _an_item(s, live, vr_map, today_str)
        if not _an_eligible(x, yest):
            continue
        if x["bidChg"] < 7.0:
            left = dict(x)
            left["score"] = round(_an_score(x, right=False), 2)
            left_all.append(left)
        if x["bidChg"] < 9.5:
            right = dict(x)
            right["score"] = round(_an_score(x, right=True), 2)
            right_all.append(right)
    left_all.sort(key=lambda a: (-a["score"], -a["amount"]))
    right_all.sort(key=lambda a: (-a["score"], -a["amount"]))
    # 左侧卡片用左侧模型分数，前 3
    left_list = [dict(x) for x in left_all[:3]]
    def _clean(a):
        return {k: a.get(k) for k in ("code", "name", "bidChg", "real", "price", "vol", "amount",
                                      "fcap", "turnover", "vr", "speed", "industry", "province",
                                      "concept", "score")}
    return {
        "date": today_str,
        "locked_at": now.strftime("%H:%M:%S"),
        "ts": time.time(),
        "source": "live_925" if live else "auction_fields",
        "basis": ("9:25–9:30 竞价快照（竞价量/额/量比）" if live
                  else "竞价字段回填（竞价涨幅/竞价额/竞价量/竞价换手/开盘价，量比按5日均量折算）"),
        "yest_zt_date": yest_date,
        "yest_zt_n": len(yest),
        "cand_count": len(rows),
        "left": {"list": [_clean(x) for x in left_list], "count": len(left_all)},
        "right": {"list": [_clean(x) for x in right_all], "count": len(right_all)},
    }


def _an_load():
    try:
        with open(ANALYSIS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _an_save(rec):
    try:
        os.makedirs(RUNTIME_DIR, exist_ok=True)
        tmp = ANALYSIS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(rec, f, ensure_ascii=False)
        os.replace(tmp, ANALYSIS_FILE)
    except Exception:
        pass


def _an_payload(rec, now, extra=None):
    ph = _an_phase(now)
    out = dict(rec)
    out.update({
        "locked": True,
        "phase": ph,
        "server_time": now.strftime("%H:%M:%S"),
        "can_relock": ph == "READY",
    })
    if extra:
        out.update(extra)
    return out


def analysis_state():
    """竞价分析系统状态：返回当天已锁定的竞价选股结果；未锁时按阶段处理。
    关键：已经锁定后，任何时段/刷新/换设备都只返回同一份记录，绝不重选、绝不用盘中数据重算。"""
    now = datetime.now()
    today = now.strftime("%Y-%m-%d")
    ph = _an_phase(now)
    rec = _an_load()
    if rec and rec.get("date") == today:
        return _an_payload(rec, now)
    if ph in ("PRE", "AUCTION"):
        return {"locked": False, "phase": ph, "date": today,
                "server_time": now.strftime("%H:%M:%S"),
                "reason": "9:25:10 集合竞价撮合完成后才有竞价量能数据"}
    if not _an_is_trading_day(today):
        return {"locked": False, "phase": ph, "date": today,
                "server_time": now.strftime("%H:%M:%S"), "error": "今日非交易日，无竞价数据"}
    with _AN_LOCK:
        rec = _an_load()
        if rec and rec.get("date") == today:
            return _an_payload(rec, now)
        if ph == "READY":
            if _an_hm(now) < _AN_LOCK_AT:
                return {"locked": False, "phase": ph, "date": today,
                        "server_time": now.strftime("%H:%M:%S"),
                        "reason": "竞价数据已就绪，将于 09:29:30 自动锁定"}
            try:
                rec = _an_build_record(today, now, live=True)
            except Exception as e:
                return {"locked": False, "phase": ph, "date": today,
                        "server_time": now.strftime("%H:%M:%S"),
                        "error": "锁定失败: %s: %s" % (type(e).__name__, str(e)[:120])}
            _an_save(rec)
            return _an_payload(rec, now)
        # OPEN 且当日未锁：用竞价字段回填（纯竞价口径，不用盘中累计量额）
        try:
            rec = _an_build_record(today, now, live=False)
        except Exception as e:
            return {"locked": False, "phase": ph, "date": today,
                    "server_time": now.strftime("%H:%M:%S"),
                    "error": "竞价数据回填失败: %s: %s" % (type(e).__name__, str(e)[:120])}
        _an_save(rec)
        return _an_payload(rec, now)


def analysis_lock():
    """手动重新锁定（仅 9:25:10–9:30 有效）。9:30 后固定返回已锁定结果，不再重选。"""
    now = datetime.now()
    today = now.strftime("%Y-%m-%d")
    ph = _an_phase(now)
    if ph not in ("READY",):
        out = analysis_state()
        if out.get("locked"):
            out["refused"] = True
            out["note"] = "9:30 已开盘，锁定结果固定，不再重新选股（仅刷新实时涨幅）"
        elif ph in ("PRE", "AUCTION"):
            out["error"] = "9:25:10 竞价撮合完成后才能锁定"
        return out
    if not _an_is_trading_day(today):
        return {"locked": False, "phase": ph, "date": today,
                "server_time": now.strftime("%H:%M:%S"), "error": "今日非交易日，无竞价数据"}
    with _AN_LOCK:
        try:
            rec = _an_build_record(today, now, live=True)
        except Exception as e:
            return {"locked": False, "phase": ph, "date": today,
                    "server_time": now.strftime("%H:%M:%S"),
                    "error": "锁定失败: %s: %s" % (type(e).__name__, str(e)[:120])}
        _an_save(rec)
        return _an_payload(rec, now, {"relocked": True})
