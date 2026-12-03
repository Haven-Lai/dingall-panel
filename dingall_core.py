#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
大V发言整合服务
- 代理 6 个 dingall 接口，解析发言（每个分组内含多位发言人的多条消息），合并成 JSON
- 提供 /api/feed（前端每 5 秒拉一次）与首页 /
- 纯标准库，无需联网安装依赖
"""
import http.server
import socketserver
import urllib.request
import json
import gzip
import re
import time
import datetime
import os
import threading
import concurrent.futures

# 忽略系统代理，直接连接上游（上游为公网 IP，无需代理；避免本机/他机代理设置干扰抓取）
urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))

HOST = "0.0.0.0"
PORT = 8899

# 6 个大V来源（直接使用原始接口地址）
# 顺序即前端色标 chip 的显示顺序（build_feed 按此顺序返回 sources）：
# 灯神 / 金牌竞价 排在龙头舵主之前，是用户的阅读优先级要求。
SOURCES = [
    {"name": "灯神",      "url": "http://121.41.9.82:4380/dingall?a=%E7%81%AF%E7%A5%9E%20&o=1&r=1"},
    {"name": "金牌竞价",  "url": "http://121.41.9.82:4380/dingall?a=%E9%87%91%E7%89%8C%E7%AB%9E%E4%BB%B7%20&o=1&r=1"},
    {"name": "龙头舵主", "url": "http://121.41.9.82:4380/dingall?a=%E9%BE%99%E5%A4%B4%E8%88%B5%E4%B8%BB%20&o=1&r=1"},
    {"name": "极致短线2", "url": "http://121.41.9.82:4380/dingall?a=%E6%9E%81%E8%87%B4%E7%9F%AD%E7%BA%BF2%20&o=1&r=1"},
    {"name": "极致短线",  "url": "http://121.41.9.82:4380/dingall?a=%E6%9E%81%E8%87%B4%E7%9F%AD%E7%BA%BF%20&o=1&r=1"},
    {"name": "樱花哥",    "url": "http://121.41.9.82:4380/dingall?a=%E6%A8%B1%E8%8A%B1%E5%93%A5%20&o=1&r=1"},
    {"name": "金甲",      "url": "http://121.41.9.82:4380/dingall?a=%E9%87%91%E7%94%B2%20&o=1&r=1"},
]

# 外层：一条记录的头（日期时间 + 分组名）
OUTER_RE = re.compile(
    r'(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s*【<b>(.*?)\s*<a[^>]*>.*?</b>】',
    re.S,
)
# 内层：发言人 + 时间戳（同一行，可能带正文）
# 三种写法都要吃下：
#   - 自定义/极致短线类：`发言人 MM-DD HH:MM:SS`（无年份，靠外层头补）
#   - 金牌竞价群：`哈尔滨恐龙380   2026-11-05 08:55:05`（带完整年份）
#   - 樱花哥群：`太阳的微笑 11-19 09:53`（只有分钟、没有秒）
# 秒必须做成可选：少了它，樱花哥那种分钟精度的来源会整源解析成无发言人。
HEADER_RE = re.compile(
    r'^(\S{1,24})\s+((?:\d{4}-)?\d{1,2}-\d{1,2} \d{1,2}:\d{2}(?::\d{2})?)\s*(.*)$'
)
# 内联发言人：【名字】正文（同一行，用于提取名字；允许行首空格）
INLINE_SPK_RE = re.compile(r'^\s*【\s*(.+?)\s*】\s*(.*)$')
# 角色发言行：短名字后跟冒号，单独成行（如「老师:」「群主:」）
ROLE_RE = re.compile(r'^\s*([\u4e00-\u9fffA-Za-z0-9_]{1,8})\s*[:：]\s*$')
# 内层时间戳：带 4 位年、月/日/时可能不带前导零（如 2026-8-21 12:14:46）
INNER_TS_RE = re.compile(r'^\s*(\d{4}-\d{1,2}-\d{1,2} \d{1,2}:\d{2}:\d{2})\s*$')
# 这些来源每条消息含两个时间戳：外层头（24 小时制，真实发帖时间）与
# 内层（12 小时制，缺 AM/PM 标记，会比真实时间早 12 小时）。用户明确要求
# 「按前面 24 小时制的时间来」，故这类来源一律采用外层（outer_time）。
OUTER_TIME_SOURCES = {"金牌竞价", "龙头舵主", "灯神", "樱花哥"}
# 仅剥离行首的【名字】前缀（不吞掉后续正文）
STRIP_SPK_RE = re.compile(r'^\s*【\s*[^】]*\s*】\s*')
# 纯发言人名（无标点、较短）
NAME_RE = re.compile(r'^[\u4e00-\u9fffA-Za-z0-9_]{1,10}$')
# 群标签最后一段若是这类词，说明是栏目/群名而非发言人（如「系统复盘」「闲聊群」）
NON_PERSON_RE = re.compile(r'(群|计划|复盘|机器人|公告|通知|助手)$')
PUNCT = set("。，、！？：；""''（）【】《》,.!?;: ")
IMG_RE = re.compile(r'https?://[^\s"\'<>]+\.(?:jpg|jpeg|png|gif)(?:\?[^\s"\'<>]*)?|https?://static\.dingtalk\.com/media/[^\s"\'<>]+', re.I)

_cache = {}
_CACHE_TTL = 4.0

# 每日定时源：只在指定时间窗内高频刷新，窗外「当天已拉到过」就冻结、不再请求上游。
# 金甲每天约 09:27 发一张图，9 点后当天不会再发——没必要整天每 5 秒拉它一次 190KB。
# 窗口留到 09:40 是容错，防止某天略有延迟导致漏抓；冻结后看板仍显示已抓到的那条。
DAILY_SOURCES = {
    "金甲": {"window": ("09:00", "09:40")},
}

# ================= 发言人白名单（屏蔽群里的其他人） =================
# 有些源本质是个「群」，几十号人在里面聊天，真正有价值的只有群主。
# 白名单里的源只保留指定发言人，其余帖子在解析后立刻丢弃——
# 不占快照、不进 SSE 增量、来源计数和前端 chip 也一并变干净（网页和小程序同时生效，
# 因为两边读的都是同一份 /api/feed）。
# 想恢复看全部发言：把这个源从字典里删掉即可，不需要动别的地方。
#
# ⚠️ 关于「用 ID 而不是昵称」：上游 dingall 接口只吐纯文本昵称，
#    整个响应里没有任何 userId / staffId / 头像 / 用户主页链接
#    （602 个 <a> 全是同一个「只看Ta」，指向的是整个来源而不是某个人），
#    所以这个接口上根本不存在可锚定的 ID。只能退而用「结构信号」锚定：
#      1) 别名表：改名前后的昵称都认，改回去也还认
#      2) 自动认领：昵称唯一确定地换了人时，自动把新昵称学进别名表并落盘，
#         不需要人工来改代码（详见 _wl_learn）
#      3) 认不出的时候临时显示全部，绝不把该源清空成 0 条
SPEAKER_WHITELIST = {
    # 2026-12-03 改名：嘉兴可爱范 -> 爆金。两个名字都留着，历史不断档，
    # 改回去也认得。自动锚定学到的名字会写进 data/speaker_whitelist.json，
    # 但 Render 免费实例部署会清空 data/ —— 所以这里也写一份，双保险。
    "金牌竞价": {"嘉兴可爱范", "爆金"},
}

WHITELIST_AUTOLOCK = True   # 关掉就只认配置里的死名字（旧行为）
WL_MIN_POSTS = 3            # 候选至少要有这么多条发言才算数，防止把路人误认成群主
WL_MIN_SHARE = 0.25         # 候选至少要占多少比例（防止把新进群的活跃群友误认成群主）
WL_DOMINANCE = 2.0          # 出现多个陌生名字时，第一名要领先第二名这么多倍
WL_DOMINANCE_SHARE = 0.20   # 并且要占到全部发言的 20% 以上
WL_GAP_SEC = 1800           # 白名单里的人超过这么久没说话（群里还在聊）→ 怀疑改名
WL_RECENT_SEC = 1800        # 只在最近这段时间有人说话的名字里找候选
WL_RECENT_MIN_POSTS = 5     # 最近这段时间发言太少就不做判断（深夜群很安静，容易误判）
WL_CONFIRM_SEC = 90         # 候选要连续存活这么久才真正切过去
WL_ALIAS_LIMIT = 3          # 每个源最多记 3 个历史昵称
WL_KNOWN_LIMIT = 300        # 见过的昵称上限，防止无限膨胀

WL_STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "data", "speaker_whitelist.json")

_wl_lock = threading.RLock()
_wl_alias = {}   # 源 -> [学到的历史昵称]，新的在前
_wl_known = {}   # 源 -> set(见过的所有昵称)，用来判断「谁是新冒出来的」
_wl_state = {}   # 源 -> {"active":当前锚定, "mode":"ok|auto|unresolved", "unresolved":bool}
_wl_pending = {} # 源 -> (候选昵称, 首次发现时间)，等确认用


def _wl_load():
    """读上次学到的别名表（丢了也不致命，会重新自动认领一次）。"""
    try:
        with open(WL_STATE_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        for k, v in (d.get("alias") or {}).items():
            _wl_alias[k] = [str(x) for x in v if x][:WL_ALIAS_LIMIT]
        for k, v in (d.get("known") or {}).items():
            _wl_known[k] = set(str(x) for x in v)
        if _wl_alias:
            print("[whitelist] 已载入别名表：%s" % _wl_alias, flush=True)
    except Exception:
        pass


def _wl_save():
    try:
        os.makedirs(os.path.dirname(WL_STATE_FILE), exist_ok=True)
        tmp = WL_STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"alias": _wl_alias,
                       "known": {k: sorted(v) for k, v in _wl_known.items()}},
                      f, ensure_ascii=False)
        os.replace(tmp, WL_STATE_FILE)
    except Exception:
        pass


def _wl_learn(name, posts):
    """用一次「完整的解析结果」校正锚点。只在 200 全量解析之后调用。

    核心判断：改名这件事在结构上是可识别的——白名单里的人一句都不说了，
    同时冒出一个此前从没出现过的昵称。正常有人加入群时，白名单里的人照样在说话，
    所以永远走不到这段分支，不会误伤。
    """
    cfg = SPEAKER_WHITELIST.get(name)
    if not cfg or not posts:
        return
    cnt = {}
    last_ts = {}
    first_ts = {}
    stamps = []
    newest = 0.0
    for p in posts:
        sp = (p.get("speaker") or "").strip()
        if not sp:
            continue
        cnt[sp] = cnt.get(sp, 0) + 1
        ts = p.get("ts") or 0.0
        if ts > last_ts.get(sp, 0.0):
            last_ts[sp] = ts
        if sp not in first_ts or ts < first_ts[sp]:
            first_ts[sp] = ts
        if ts > newest:
            newest = ts
        stamps.append((sp, ts))
    if not cnt:
        return
    # 最近这段时间里「各说了多少」——注意不能拿总条数当近期条数，
    # 闲聊大户的历史总量会把它算成一个假的高占比。
    recent_cut = newest - WL_RECENT_SEC
    recent_cnt = {}
    for sp, ts in stamps:
        if ts >= recent_cut:
            recent_cnt[sp] = recent_cnt.get(sp, 0) + 1

    with _wl_lock:
        before = set(_wl_known.get(name) or ())
        allowed = set(cfg) | set(_wl_alias.get(name) or [])
        matched = sorted(((v, k) for k, v in cnt.items() if k in allowed), reverse=True)

        if matched:
            best = matched[0][1]
            last_seen = max(last_ts.get(k, 0.0) for _, k in matched)
            gap = newest - last_seen if newest else 0.0

            # 情况 B：白名单里的人还在数据里，但已经很久没说话了，而群里还在聊。
            # 上游一次吐 42 小时左右的发言，光等旧昵称「彻底滚出数据」要等一天多，
            # 所以这里不看他「还在不在」，只看他「还说不说」。
            if gap > WL_GAP_SEC:
                cand = _wl_pick_recent(recent_cnt, cnt, first_ts, before, last_seen)
                if cand:
                    ok = _wl_confirm(name, cand)
                    if ok:
                        _wl_adopt(name, cand, cfg, before, set(cnt))
                        return
                    # 候选人还在确认中：先保持原样，但别把候选写进 known，
                    # 否则下一轮它就不再是「陌生名字」，永远认不回来
                    _wl_known[name] = (before | set(cnt)) - {cand}
                    _wl_trim(name)
                    _wl_state[name] = {"active": best, "mode": "ok" if best in cfg else "auto",
                                       "unresolved": False, "pending": cand}
                    return
                _wl_pending.pop(name, None)

            _wl_pending.pop(name, None)
            _wl_state[name] = {"active": best,
                               "mode": "ok" if best in cfg else "auto",
                               "unresolved": False}
            # ⚠️ 别把「白名单那位沉默之后才冒头的陌生名字」记进 known。
            # 改名最初几分钟他可能只有一两条发言，够不上 WL_RECENT_MIN_POSTS，
            # 这时 _wl_pick_recent 返回 None；一旦顺手把整个 set(cnt) 写进 known，
            # 下一轮他就不再是「陌生名字」，锚定永久瞎掉（2026-12-03「爆金」就是
            # 这么整轮整轮被筛成 0 条的）。留在外面让后续轮次继续观察。
            latecomers = {sp for sp in cnt
                          if sp not in before
                          and first_ts.get(sp, 0.0) >= last_seen - 60}
            _wl_known[name] = (before | set(cnt)) - latecomers
            _wl_trim(name)
            return

        # 情况 A：整份数据里都找不到白名单里的人（改名前两天没说话 / 停机很久）
        total = sum(cnt.values())
        fresh = sorted(((v, k) for k, v in cnt.items()
                        if k not in before and v >= WL_MIN_POSTS), reverse=True)
        cand = None
        if len(fresh) == 1 and fresh[0][0] >= total * WL_MIN_SHARE:
            cand = fresh[0][1]                       # 只有一个陌生名字，且占比不低
        elif len(fresh) >= 2:
            top, second = fresh[0], fresh[1]
            if top[0] >= WL_DOMINANCE * second[0] and top[0] >= total * WL_DOMINANCE_SHARE:
                cand = top[1]                        # 一堆新名字里有个压倒性多的

        if cand and WHITELIST_AUTOLOCK:
            _wl_pending.pop(name, None)
            _wl_adopt(name, cand, cfg, before, set(cnt))
            return

        # 认不出来（可能他真的没说话）：临时不过滤，宁可多看也不给个空面板。
        # 此时不能把候选写进 known，否则下次就不再是「新名字」，永远认不回来了。
        keep_out = {cand} if cand else set()
        _wl_known[name] = (before | set(cnt)) - keep_out
        _wl_trim(name)
        _wl_state[name] = {"active": "", "mode": "unresolved", "unresolved": True}


def _wl_pick_recent(recent_cnt, cnt, first_ts, before, last_seen):
    """在「最近还在说话」的人里找改名的候选人。

    要同时满足：此前从没出现过、是最近这段时间的主角、而且第一次开口
    正好在白名单里那位销声之后——改名在时间轴上就是这个形状。
    """
    total_r = sum(recent_cnt.values())
    if total_r < WL_RECENT_MIN_POSTS:
        return None
    fresh = [(c, sp) for sp, c in recent_cnt.items()
             if sp not in before and c >= WL_MIN_POSTS
             and first_ts.get(sp, 0.0) >= last_seen - 60]
    if not fresh:
        return None
    fresh.sort(reverse=True)
    top = fresh[0]
    if top[0] < WL_MIN_SHARE * total_r:
        return None
    if len(fresh) >= 2 and top[0] < WL_DOMINANCE * fresh[1][0]:
        return None
    if not before:
        # 完全没有历史（容器刚重启、磁盘别名表也丢了）时，「陌生名字」等于「所有人」，
        # 光看最近一段时间可能把此刻话最多的人误当成群主——要求他在整份数据里也压倒性最多。
        ranked = sorted(cnt.values(), reverse=True)
        if cnt.get(top[1], 0) < ranked[0]:
            return None
        if len(ranked) >= 2 and ranked[0] < WL_DOMINANCE * ranked[1]:
            return None
    return top[1]


def _wl_confirm(name, cand):
    """候选要连续存活一段时间才真正切过去，防止把偶尔冒头的新群友误认成群主。"""
    now = time.time()
    prev = _wl_pending.get(name)
    if prev and prev[0] == cand and now - prev[1] >= WL_CONFIRM_SEC:
        _wl_pending.pop(name, None)
        return True
    if not prev or prev[0] != cand:
        _wl_pending[name] = (cand, now)
        print("[whitelist] %s 出现改名迹象，候选「%s」待确认" % (name, cand), flush=True)
    return False


def _wl_adopt(name, cand, cfg, before, cur):
    aliases = _wl_alias.setdefault(name, [])
    if cand in aliases:
        aliases.remove(cand)
    aliases.insert(0, cand)
    del aliases[WL_ALIAS_LIMIT:]
    _wl_state[name] = {"active": cand, "mode": "auto", "unresolved": False}
    _wl_known[name] = before | cur
    _wl_trim(name)
    _wl_save()
    print("[whitelist] %s 已确认改名：%s -> %s（自动锚定，无需人工干预）"
          % (name, "、".join(sorted(cfg)), cand), flush=True)


def _wl_trim(name):
    s = _wl_known.get(name)
    if s and len(s) > WL_KNOWN_LIMIT:
        _wl_known[name] = set(sorted(s)[-WL_KNOWN_LIMIT:])


def _filter_speakers(name, posts):
    """按白名单过滤某个源的帖子；没配置白名单的源原样返回。"""
    allow = SPEAKER_WHITELIST.get(name)
    if not allow:
        return posts
    with _wl_lock:
        allowed = set(allow) | set(_wl_alias.get(name) or [])
        st = _wl_state.get(name) or {}
        unresolved = bool(st.get("unresolved"))
    if unresolved:
        # 认不出谁是群主时先全放行：空白面板比多几条闲聊更让人慌
        return posts
    return [p for p in posts if (p.get("speaker") or "").strip() in allowed]


def _wl_summary():
    out = {}
    with _wl_lock:
        for name, cfg in SPEAKER_WHITELIST.items():
            st = _wl_state.get(name) or {}
            out[name] = {"configured": sorted(cfg),
                         "aliases": list(_wl_alias.get(name) or []),
                         "active": st.get("active") or "",
                         "mode": st.get("mode") or "init",
                         "pending": (_wl_pending.get(name) or ("",))[0],
                         "unresolved": bool(st.get("unresolved"))}
    return out


_wl_load()


def _need_refresh(name, cached):
    """每日定时源是否需要真正去请求上游。返回 False 表示直接复用缓存。"""
    spec = DAILY_SOURCES.get(name)
    if not spec:
        return True
    now = datetime.datetime.now()
    hm = now.strftime("%H:%M")
    lo, hi = spec["window"]
    if lo <= hm <= hi:
        # 发布窗口内：保持高频刷新，确保当天那张图一发出就被抓到
        return True
    if cached:
        d = cached.get("data") or {}
        # 窗外 + 当天已成功拉到过 -> 冻结，避免整天重复请求
        if d.get("ok") and d.get("count") and cached.get("date") == now.strftime("%Y-%m-%d"):
            return False
    # 当天还没拉到过（如服务刚重启）仍需拉一次，否则看板会一整天没有金甲的图
    return True


def parse_ts(s):
    try:
        return datetime.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").timestamp()
    except Exception:
        return 0.0


def clean_text(raw):
    if not raw:
        return ""
    s = raw.replace("<br>", "\n").replace("<br/>", "\n").replace("<BR>", "\n")
    s = re.sub(r"!\[\]\(\s*", "", s)            # 去掉 markdown 图片语法 ![](
    s = re.sub(r"\]\(\s*", "", s)               # 去掉 markdown 链接残留 ](（金甲纯图帖只发图，正文会剩这一截）
    s = re.sub(r"<[^>]+>", "", s)               # 去标签
    s = re.sub(r'https?://static\.dingtalk\.com/media/[^\s"\'<>]+', '', s)  # 去钉钉媒体裸链接（已单独作图片提取）
    s = s.replace("【", "").replace("】", "")
    s = s.replace("详情", "").replace("\xa0", " ").replace("\r", "")
    s = re.sub(r"-{3,}", "", s)                 # 去掉 ------- 分隔
    s = re.sub(r"\n{3,}", "\n\n", s)            # 折叠连续空行（上游常多余空行）
    lines = [ln.rstrip() for ln in s.split("\n")]
    while lines and not lines[0].strip():
        lines.pop(0)
    while lines and not lines[-1].strip():
        lines.pop()
    return "\n".join(lines).strip()


def parse_ts_flex(s):
    """解析可能不带前导零的日期时间，如 2026-8-21 12:14:46；秒可省略（樱花哥：09:53）。"""
    try:
        m = re.match(r'(\d{4})-(\d{1,2})-(\d{1,2}) (\d{1,2}):(\d{2})(?::(\d{2}))?', s)
        if not m:
            return 0.0
        y, mo, d, h, mi = (int(m.group(k)) for k in range(1, 6))
        se = int(m.group(6) or 0)
        return datetime.datetime(y, mo, d, h, mi, se).timestamp()
    except Exception:
        return 0.0


def parse_block(content, outer_time, source_name):
    """把一个外层块的内容拆成多条内层消息。
    不同来源格式不同：
      - 自定义类：每条含 `发言人 MM-DD HH:MM:SS 正文`，多条之间用 ------- 分隔
      - 极致短线类：发言人单独一行（无内时间戳），正文随后，每条是一个外层块
    """
    year = outer_time[:4] if outer_time else str(datetime.datetime.now().year)
    outer_ts = parse_ts(outer_time) if outer_time else 0.0
    msgs = []
    for seg in re.split(r'-{3,}', content):
        seg = seg.strip("\n")
        if not seg.strip():
            continue
        lines = seg.split("\n")
        # 首个非空行的下标（发言人/正文可能不在第 0 行，前面有空行/空格）
        idx = next((k for k, ln in enumerate(lines) if ln.strip()), None)
        if idx is None:
            continue
        first = lines[idx].strip()

        # 内层时间戳（带年、月份/日/时可能无前导零）：龙头舵主类
        inner = outer_time
        inner_ts = 0.0
        for ln in lines:
            m = INNER_TS_RE.match(ln.strip())
            if m:
                inner = m.group(1)
                inner_ts = parse_ts_flex(inner)
                if inner_ts:
                    break

        # 发言人 + 正文
        speaker = ""
        body = ""
        # 有些群（金牌竞价）块内首行是内层时间戳，真正的「发言人 + 时间戳」行在它下面，
        # 所以首行是时间戳时把表头行往下挪一格再匹配。
        hidx = idx
        if INNER_TS_RE.match(first):
            nxt = next((k for k in range(idx + 1, len(lines)) if lines[k].strip()), None)
            if nxt is not None:
                hidx = nxt
        header_match = HEADER_RE.match(lines[hidx].strip())   # 群聊类：发言人 + MM-DD HH:MM:SS / YYYY-MM-DD HH:MM:SS
        if header_match:
            speaker = header_match.group(1)
            stamp = header_match.group(2)
            # 自带年份就直接用，否则（MM-DD HH:MM:SS）用外层头的年份补全
            inner = stamp if re.match(r'^\d{4}-', stamp) else "%s-%s" % (year, stamp)
            inner_ts = parse_ts_flex(inner)
            rest = ([header_match.group(3)] if header_match.group(3) else []) + lines[hidx + 1:]
            body = "\n".join(rest)
        else:
            # 找发言行：【名字】（内联）或 名字:（角色行，如 老师:）
            spk_line = None
            spk_type = None
            for li, ln in enumerate(lines):
                ms = INLINE_SPK_RE.search(ln)
                if ms:
                    speaker = ms.group(1).strip()
                    spk_line, spk_type = li, "inline"
                    break
                mr = ROLE_RE.match(ln.strip())
                if mr:
                    speaker = mr.group(1).strip()
                    spk_line, spk_type = li, "role"
            # 拼接正文：跳过内层时间戳行与发言行
            body_lines = []
            for li, ln in enumerate(lines):
                s = ln.strip()
                if INNER_TS_RE.match(s):
                    continue
                if spk_line is not None and li == spk_line:
                    if spk_type == "inline":
                        after = STRIP_SPK_RE.sub("", ln, count=1).strip()
                        if after:
                            body_lines.append(after)
                    continue
                body_lines.append(ln)
            body = "\n".join(body_lines)
            if not speaker and NAME_RE.match(first) and not any(p in first for p in PUNCT):
                # 首行纯名字（极致短线类），正文取其后的行
                speaker = first
                bl = []
                for li, ln in enumerate(lines):
                    if li == idx:
                        continue
                    if INNER_TS_RE.match(ln.strip()):
                        continue
                    bl.append(ln)
                body = "\n".join(bl)

        speaker = speaker.strip().strip("【】").strip()
        # 樱花哥群偶发把原消息连同括号一起转发（「（太阳的微笑 11-16 11:27」），
        # 开头的括号是正文残留；不剥掉就会多出一个「（太阳的微笑」这样的假发言人。
        speaker = re.sub(r'^[（(]+', '', speaker).strip()
        # 群标签类（灯神）：内联标签里塞的是「群名 · MM-DD HH:MM · 发言人」或「群名 · 发言人」，
        # 只认最后一段（那才是发言人的位置）。最后一段不是人名（如「∴」「10-21 09:58」）就留空，
        # 绝不回退去取前面的群名——否则「闲聊群」「系统复盘」会变成发言人，
        # 用户点它以为能看某个人，实际捞出来一堆互不相干的群发言。
        if "·" in speaker:
            tail = [x.strip() for x in speaker.split("·")][-1]
            if NAME_RE.match(tail) and not tail.isdigit() and not NON_PERSON_RE.search(tail):
                speaker = tail
            else:
                speaker = ""
        # 龙头舵主：发言人恒为「老师」，且「老师:」/「老师 」常顶在正文开头，统一强制并剥离，避免正文短句被误当发言人
        if source_name == "龙头舵主":
            speaker = "老师"
            body = re.sub(r'^\s*老师\s*[:：]?\s*', '', body)
        # 樱花哥：单人大V频道，发言账号昵称恒为「太阳的微笑」。602 条里 560+ 条带
        # 《太阳的微笑 MM-DD HH:MM》发言头，其余是纯图/网盘帖（压根没有发言头），
        # 而「链接:」这类正文标签还会被 ROLE_RE 误认成一个人。统一强制成一个名字：
        # 图片帖也能跟着人一起被筛出来，不会在「点名字只看某人」时莫名消失。
        if source_name == "樱花哥":
            speaker = "太阳的微笑"
        imgs = IMG_RE.findall(body)
        txt = clean_text(body)
        # 时间选取：
        #  - OUTER_TIME_SOURCES（金牌竞价、龙头舵主等）：外层头是 24 小时制的真实发帖时间，
        #    内层是 12 小时制（缺 AM/PM，早 12h），一律取外层（用户明确要求按前面 24h 时间）。
        #  - 其他来源：内嵌时间戳若比外层早 >6h 也判定为残留，改用外层；
        #    否则取内嵌时间（含发言人 MM-DD HH:MM:SS 的自定义类格式由 inner 提供）。
        if source_name in OUTER_TIME_SOURCES and outer_time:
            t = outer_time
            ts = outer_ts
        elif outer_time and inner_ts and (outer_ts - inner_ts > 6 * 3600):
            t = outer_time
            ts = outer_ts
        else:
            t = inner if inner_ts else outer_time
            ts = inner_ts if inner_ts else outer_ts
        if txt or imgs:
            msgs.append({
                "time": t,
                "ts": ts,
                "source": source_name,
                "speaker": speaker,
                "text": txt,
                "images": imgs[:3],
            })
    return msgs


def parse_posts(html, source_name):
    posts = []
    parts = OUTER_RE.split(html)
    i = 1
    while i + 2 < len(parts):
        outer_time = parts[i]
        content = parts[i + 2]
        posts.extend(parse_block(content, outer_time, source_name))
        i += 3
    return posts


def _candidate_urls(src):
    """生成候选地址：原始地址 + 去掉 a 参数尾随空格/%20 的版本，用于回退。"""
    u = src["url"]
    urls = [u]
    no_tail = re.sub(r'(%20|\+|\s)+$', '', u)
    if no_tail and no_tail != u:
        urls.append(no_tail)
    seen, out = set(), []
    for x in urls:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out


def fetch_source(src, force=False):
    now = time.time()
    cached = _cache.get(src["url"])
    if not force and cached and now - cached["t"] < _CACHE_TTL:
        return cached["data"]
    # 每日定时源：在非发布时段且当天已拉到过，就不再打上游，直接复用上次结果
    if not _need_refresh(src["name"], cached):
        return cached["data"]
    best = None
    tried = 0
    for u in _candidate_urls(src):
        tried += 1
        try:
            req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=8) as resp:
                raw = resp.read().decode("utf-8", "ignore")
            posts = parse_posts(raw, src["name"])
            data = {"ok": True, "count": len(posts), "posts": posts,
                    "error": "", "fetched": datetime.datetime.now().strftime("%H:%M:%S")}
        except Exception as e:
            data = {"ok": False, "count": 0, "posts": [],
                    "error": str(e)[:120], "fetched": datetime.datetime.now().strftime("%H:%M:%S")}
        if best is None or data["count"] > best["count"]:
            best = data
        if data["count"] > 0:
            break
    if tried > 1:
        best = dict(best)
        best["note"] = "已自动回退尝试 %d 个候选地址，采用返回最多的" % tried
    _cache[src["url"]] = {"t": now, "data": best,
                          "date": datetime.datetime.now().strftime("%Y-%m-%d")}
    return best


def _collect_all(force=False):
    """并发抓所有源，合并去重排序，返回 (来源状态, 时间倒序的帖子)。"""
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(SOURCES))) as ex:
        results = list(ex.map(lambda s: fetch_source(s, force=force), SOURCES))
    sources_status = []
    all_posts = []
    for src, d in zip(SOURCES, results):
        sources_status.append({
            "name": src["name"], "ok": d["ok"], "count": d["count"],
            "error": d["error"], "fetched": d["fetched"],
        })
        all_posts.extend(d["posts"])
    # 去重（上游偶发重复同一条消息）
    seen = set()
    uniq = []
    for p in all_posts:
        key = (p["source"], p["speaker"], p["time"], p["text"])
        if key in seen:
            continue
        seen.add(key)
        uniq.append(p)
    uniq.sort(key=lambda p: p["ts"], reverse=True)
    return sources_status, uniq

# ================= 快照与「每源独立轮询」 =================
# 上游 121.41.9.82:4380 每次请求都要现抓一遍钉钉（实测 0.7~1.1 秒、每源约 200KB），
# 但它支持 Etag 条件请求：内容没变时回 304、0 字节。所以真正该压的不是「少抓」，
# 而是「用 304 高频轻量地问」——实测 6 源 × 1.5 秒并发跑 76 秒零失败。
#
# 于是不再有「每 5 秒全量重抓一轮」这种东西：每个源一条独立轮询线程，各自条件请求；
# 哪个源变了就立刻重建快照、版本号 +1，由 /api/stream（SSE）推给浏览器。
# 内容感知延迟从「最长 5 秒（后台）+ 最长 5 秒（前端轮询）」压到 1.5 秒内。
import urllib.error

SOURCE_POLL_INTERVAL = float(os.environ.get("DINGALL_POLL_SEC", "1.5"))
FROZEN_POLL_INTERVAL = 30.0     # 每日定时源在冻结时段的轮询间隔
DISK_SAVE_MIN_GAP = 20.0        # 快照落盘最小间隔（120KB，不必每轮都写）
HTTP_TIMEOUT = 8

SNAPSHOT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "data", "feed_snapshot.json.gz")

_src_posts = {}       # 源名 -> 该源最新解析结果
_src_status = {}      # 源名 -> {ok,count,error,fetched}
_src_etag = {}        # 源名 -> 上次响应头里的 Etag
_src_date = {}        # 源名 -> 上次成功抓取的日期（供每日定时源判断冻结）
_src_lock = threading.RLock()
_ver_lock = threading.Condition()
_ver = 0
_last_disk_save = 0.0
_disk_dirty = False
_prev_keys = None      # 上一版快照的帖子键集合（算增量用）
_new_added = []        # 相对上一版新增的帖子，SSE 直接推给前端省一次跨境拉取
_is_full = False       # True = 增量太多/没有基线，让前端老实拉一次全量

_snap = {"t": 0.0, "posts": [], "sources": [], "updated": ""}


def _now_hm():
    return datetime.datetime.now().strftime("%H:%M:%S")


def _today():
    return datetime.datetime.now().strftime("%Y-%m-%d")


def _load_snapshot_from_disk():
    """读上次落盘的快照（只用于冷启动顶一下，失败就当没有）。"""
    try:
        with gzip.open(SNAPSHOT_FILE, "rt", encoding="utf-8") as f:
            d = json.load(f)
        posts = d.get("posts") or []
        if not posts:
            return None
        # 按源拆开回填：某个源首轮请求失败时，它也不会从看板上凭空消失。
        # 磁盘上的帖子本来就写过一遍过滤结果，这里再筛一次是防止「改造前的旧快照」漏出别人的发言。
        # 但注意：如果筛完一个源变空了，说明锚点对不上（群主改过昵称），此时保留原样——
        # 宁可先显示上一次的结果，也不要冷启动就给个空白面板。
        grp = {}
        for p in posts:
            grp.setdefault(p.get("source") or "", []).append(p)
        for src_name, items in grp.items():
            kept = _filter_speakers(src_name, items) or items
            _src_posts.setdefault(src_name, []).extend(kept)
        print("[info] 已加载磁盘快照：%s（%d 条）" % (d.get("updated", "?"), len(posts)), flush=True)
        return {"t": 0.0, "posts": posts, "sources": d.get("sources") or [],
                "updated": d.get("updated") or "", "from_disk": True}
    except Exception:
        return None


def _save_snapshot_to_disk(snap):
    try:
        os.makedirs(os.path.dirname(SNAPSHOT_FILE), exist_ok=True)
        tmp = SNAPSHOT_FILE + ".tmp"
        with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=1) as f:
            json.dump({"updated": snap["updated"], "sources": snap["sources"],
                       "posts": snap["posts"]}, f, ensure_ascii=False)
        os.replace(tmp, SNAPSHOT_FILE)
    except Exception:
        pass


def _is_frozen(name):
    """每日定时源是否处于「当天已拿到、且不在发布窗口」的冻结状态。"""
    pseudo = {"date": _src_date.get(name), "data": _src_status.get(name) or {}}
    return not _need_refresh(name, pseudo)


def _publish():
    """把所有源的当前结果合并成一份快照，并叫醒所有 SSE 订阅者。"""
    global _snap, _ver, _disk_dirty, _prev_keys, _new_added, _is_full
    all_posts = []
    for src in SOURCES:
        all_posts.extend(_src_posts.get(src["name"]) or [])
    keys = set()
    uniq = []
    for p in all_posts:
        key = (p["source"], p["speaker"], p["time"], p["text"])
        if key in keys:
            continue
        keys.add(key)
        uniq.append(p)
    uniq.sort(key=lambda p: p["ts"], reverse=True)
    # 相对上一版新增的帖子：前端可以直接插到列表里，不必再拉一次全量
    if _prev_keys is None:
        added, full = [], True
    else:
        added = [p for p in uniq
                 if (p["source"], p["speaker"], p["time"], p["text"]) not in _prev_keys]
        full = len(added) > 12          # 一次新增太多就别推增量了，让前端拉全量更省事
        if full:
            added = []
    status = []
    for src in SOURCES:
        m = _src_status.get(src["name"]) or {}
        item = {"name": src["name"], "ok": bool(m.get("ok")),
                "count": m.get("count", 0), "error": m.get("error") or "",
                "fetched": m.get("fetched") or ""}
        if src["name"] in SPEAKER_WHITELIST:
            st = _wl_state.get(src["name"]) or {}
            # 前端据此提示：认不出群主时是「临时显示全部」，别让人以为白名单失效了
            item["wl_unresolved"] = bool(st.get("unresolved"))
            item["wl_active"] = st.get("active") or ""
            item["wl_mode"] = st.get("mode") or "init"
        status.append(item)
    snap = {"t": time.time(), "posts": uniq, "sources": status,
            "updated": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
    with _ver_lock:
        _snap = snap
        _prev_keys = keys
        _new_added = added
        _is_full = full
        _ver += 1
        _ver_lock.notify_all()
    # 只打脏标记，真正落盘交给 _disk_writer 低频去做：
    # 若在这里按时间节流直接写，会出现「只写进第一个抓完的源、后面的完整数据写不进去」。
    _disk_dirty = True
    return _ver


def _disk_writer():
    """低频落盘线程：有变化才写，且保证最终会写下完整的一份。"""
    global _disk_dirty
    while True:
        time.sleep(DISK_SAVE_MIN_GAP)
        if _disk_dirty:
            _disk_dirty = False
            _save_snapshot_to_disk(_snap)


def current_version():
    return _ver


def wait_version(last, timeout=20.0):
    """SSE 用：等版本号变化；超时返回当前版本（上层据此发心跳）。"""
    with _ver_lock:
        if _ver == last:
            _ver_lock.wait(timeout)
        return _ver


def snapshot_meta():
    """SSE 推的载荷：源一变就把「新增的那几条」直接给前端，
    省掉一次跨境 /api/feed 往返；增量太多或没有基线时让前端自己拉全量。"""
    with _ver_lock:
        return {"ver": _ver, "total": len(_snap["posts"]), "updated": _snap["updated"],
                "added": _new_added, "full": _is_full, "sources": _snap["sources"]}


def poll_health():
    """每个源最近一次轮询的状态（排查「为啥不更新」时直接看这个）。"""
    out = {}
    with _src_lock:
        for src in SOURCES:
            n = src["name"]
            m = _src_status.get(n) or {}
            out[n] = {"ok": m.get("ok"), "fetched": m.get("fetched"),
                      "count": m.get("count", 0), "etag": bool(_src_etag.get(n)),
                      "interval": FROZEN_POLL_INTERVAL if _is_frozen(n) else SOURCE_POLL_INTERVAL}
        return {"version": _ver, "posts": len(_snap["posts"]), "sources": out,
                "whitelist": _wl_summary()}


def _poll_source_once(src):
    """对单个源做一次条件请求。返回 True 表示状态或内容有变化，需要重建快照。"""
    name = src["name"]
    etag = _src_etag.get(name)
    last_err = ""
    for u in _candidate_urls(src):
        headers = {"User-Agent": "Mozilla/5.0"}
        if etag:
            headers["If-None-Match"] = etag
        try:
            req = urllib.request.Request(u, headers=headers)
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
                raw = resp.read()
                new_etag = (resp.headers.get("Etag") or "").strip()
        except urllib.error.HTTPError as e:
            if e.code == 304:
                # 绝大多数轮询都走这里：0 字节、不解析、不改快照
                with _src_lock:
                    cur = dict(_src_status.get(name) or {})
                    cur.update({"ok": True, "error": "", "fetched": _now_hm()})
                    _src_status[name] = cur
                    if not _src_posts.get(name):
                        # 内存里没数据却回 304，说明 etag 没意义了，下轮强制全量
                        _src_etag.pop(name, None)
                return False
            last_err = "HTTP %s" % e.code
            continue
        except Exception as e:
            last_err = str(e)[:120]
            continue

        # 200：内容确实变了，解析后替换该源
        txt = raw.decode("utf-8", "ignore")
        raw_posts = parse_posts(txt, name)
        # 顺序不能反：先拿「完整解析结果」校正白名单锚点，再过滤。
        # 反过来的话，群主刚改完昵称的那一轮会被旧昵称滤成 0 条，要等下一轮才恢复。
        _wl_learn(name, raw_posts)
        posts = _filter_speakers(name, raw_posts)
        with _src_lock:
            old = _src_posts.get(name)
            changed = True
            if old and posts and len(old) == len(posts):
                # 长度和最新一条都没变（上游忽略 If-None-Match 时会出现），不必惊动快照
                changed = (old[0].get("time") != posts[0].get("time")
                           or old[0].get("text") != posts[0].get("text")
                           or (old[0].get("images") or []) != (posts[0].get("images") or []))
            _src_posts[name] = posts
            if new_etag:
                _src_etag[name] = new_etag
            _src_status[name] = {"ok": True, "count": len(posts), "error": "",
                                 "fetched": _now_hm()}
            _src_date[name] = _today()
        return changed

    # 所有候选地址都失败：保留已有数据，只把状态标红
    with _src_lock:
        prev_ok = (_src_status.get(name) or {}).get("ok")
        _src_etag.pop(name, None)          # etag 可能已失效，下轮强制全量
        cur = dict(_src_status.get(name) or {})
        cur.update({"ok": False, "error": last_err, "fetched": _now_hm(),
                    "count": len(_src_posts.get(name) or [])})
        _src_status[name] = cur
    # 已经在报错就别每 1.5 秒推一次「还是错的」，只在状态翻转时通知前端
    return prev_ok is not False


def _poll_all_once():
    """并发抓一轮所有源（只在冷启动、快照为空时用）。"""
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(SOURCES))) as ex:
        list(ex.map(_poll_source_once, SOURCES))
    return _publish()


def _source_loop(src):
    name = src["name"]
    while True:
        t0 = time.time()
        interval = SOURCE_POLL_INTERVAL
        changed = False
        try:
            if _is_frozen(name):
                interval = FROZEN_POLL_INTERVAL
            else:
                changed = _poll_source_once(src)
        except Exception as e:
            print("[warn] %s 轮询异常：%r" % (name, e), flush=True)
        if changed:
            try:
                _publish()
            except Exception as e:
                print("[warn] 快照重建失败：%r" % (e,), flush=True)
        time.sleep(max(0.2, interval - (time.time() - t0)))


def start_background_refresher():
    """启动每个源的独立轮询线程（幂等）。app.py 启动时调用一次。"""
    if getattr(start_background_refresher, "_started", False):
        return
    start_background_refresher._started = True

    # 磁盘快照已经顶住了内容，先发布一版让 SSE 有个基线版本号
    if _snap["posts"]:
        _publish()

    for src in SOURCES:
        threading.Thread(target=_source_loop, args=(src,), daemon=True,
                         name="poll-" + src["name"]).start()
    threading.Thread(target=_disk_writer, daemon=True, name="snap-disk").start()


def build_feed(hours):
    snap = _snap
    if not snap["posts"]:
        # 冷启动兜底：各源线程正在抓首轮，这里只「等」不「抢」——
        # 再发一轮只会让 12 个请求一起压上游，反而更慢。
        deadline = time.time() + 12
        while time.time() < deadline and not _snap["posts"]:
            time.sleep(0.05)
        snap = _snap
    posts = snap["posts"]
    if hours:
        cutoff = time.time() - hours * 3600
        posts = [p for p in posts if p["ts"] >= cutoff]
    return {
        "updated": snap["updated"],
        "total": len(posts),
        "hours": hours,
        "sources": snap["sources"],
        "posts": posts,
        "version": _ver,
        "snapshot_age": round(time.time() - snap["t"], 1),
    }


# 模块加载时先顶一份上次落盘的数据（进程重启后首屏不用干等）
_loaded = _load_snapshot_from_disk()
if _loaded:
    _snap = _loaded
