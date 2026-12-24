#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
盘中作战看板（云端统一版）
把本机两套服务合并为一个进程，完整复刻 http://localhost:8899 的功能：
  /              完整面板（大V发言 + 情绪看板 双 tab）
  /api/feed      大V发言 JSON（服务端代理上游 dingall 接口）
  /api/data      情绪量化数据 JSON
  /sentiment     情绪看板前端（供面板 iframe 同源嵌入）
纯标准库，无第三方依赖。端口由环境变量 PORT 指定（Render 要求），默认 10000。
"""
import os
import sys
import json
import time
import gzip
import threading
import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

# 云容器默认 UTC，会把交易时段/日期算错（东八区）→ 统一按北京时间。
# 只在 Linux 上改：Windows 的 CRT 解析不了 "Asia/Shanghai" 这种 TZ 值，
# 设了反而会把本地时间拨成 UTC（差 8 小时），本机调试时很坑。
if os.name != "nt":
    os.environ.setdefault("TZ", "Asia/Shanghai")
    try:
        time.tzset()
    except Exception:
        pass

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
sys.path.insert(0, BASE_DIR)

import dingall_core
import sentiment_core
import auction_core
import screener
from sentiment_core import STATE, LOCK, build_kline

MIME = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".ico": "image/x-icon",
}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        zipped = False
        # 文本类响应体积不小（/api/feed 约 87KB），gzip 后约 15KB，弱网下差别明显
        if (len(body) >= 1024
                and ctype.startswith(("application/json", "text/", "application/javascript"))
                and "gzip" in (self.headers.get("Accept-Encoding") or "").lower()):
            body = gzip.compress(body, 5)
            zipped = True
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        if zipped:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    # 同时在线的最多 SSE 连接数：每个连接占一个线程，
    # 别让人开十几个标签页把线程吃光（超了就退回轮询兜底）。
    _sse_count = 0
    _sse_lock = threading.Lock()

    def _sse(self):
        """SSE：源一变就推信号，前端收到立刻拉 /api/feed（比 5 秒轮询快得多）。"""
        with Handler._sse_lock:
            if Handler._sse_count >= 8:
                return self._send(503, json.dumps({"error": "too many streams"},
                                                  ensure_ascii=False))
            Handler._sse_count += 1
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.send_header("X-Accel-Buffering", "no")   # 防反代缓冲把流憋住
            self.end_headers()
            self.close_connection = True
            last = -1
            deadline = time.time() + 600   # 10 分钟主动断开让浏览器重连，避免长连接泄漏
            while time.time() < deadline:
                ver = dingall_core.wait_version(last, timeout=20)
                if ver != last:
                    last = ver
                    meta = dingall_core.snapshot_meta()
                    self.wfile.write(("event: tick\ndata: %s\n\n"
                                      % json.dumps(meta, ensure_ascii=False)).encode("utf-8"))
                else:
                    self.wfile.write(b": ping\n\n")   # 心跳，顺便探活
                self.wfile.flush()
        except Exception:
            pass
        finally:
            with Handler._sse_lock:
                Handler._sse_count -= 1

    def _serve_file(self, name):
        fp = os.path.join(STATIC_DIR, name)
        ext = os.path.splitext(name)[1].lower()
        try:
            with open(fp, "rb") as f:
                return self._send(200, f.read(), MIME.get(ext, "application/octet-stream"))
        except Exception:
            return self._send(404, "not found: %s" % name, "text/plain; charset=utf-8")

    def do_POST(self):
        u = urlparse(self.path)
        path = u.path.rstrip("/") or "/"
        if path in ("/api/screener/favorites", "/api/screener_favorites"):
            try:
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n).decode("utf-8", "ignore") if n > 0 else "{}"
                try:
                    payload = json.loads(raw) if raw.strip() else {}
                except Exception:
                    payload = {}
                res = screener.favorites_put(payload)
            except Exception as e:
                res = {"ok": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200]), "updated": 0, "items": []}
            return self._send(200, json.dumps(res, ensure_ascii=False))
        if path in ("/api/screener/query", "/api/screener_query"):
            try:
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n).decode("utf-8", "ignore") if n > 0 else "{}"
                try:
                    payload = json.loads(raw) if raw.strip() else {}
                except Exception:
                    payload = {"q": raw}
                if not isinstance(payload, dict):
                    payload = {}
                q = payload.get("q") or payload.get("text") or payload.get("query") or ""
                sort = payload.get("sort") or None
                desc = payload.get("desc")
                if desc is not None:
                    desc = bool(desc)
                limit = payload.get("limit")
                try:
                    limit = int(limit) if limit else None
                except Exception:
                    limit = None
                res = screener.query(q, sort=sort, desc=desc, limit=limit)
            except Exception as e:
                res = {"ok": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200])}
            return self._send(200, json.dumps(res, ensure_ascii=False))
        if path in ("/api/auction/score", "/api/auction_score"):
            try:
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n).decode("utf-8", "ignore") if n > 0 else "{}"
                try:
                    payload = json.loads(raw) if raw.strip() else {}
                except Exception:
                    payload = {"text": raw}
                text = payload.get("text") if isinstance(payload, dict) else ""
                res = auction_core.score_text(text or "")
            except Exception as e:
                res = {"ok": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200])}
            return self._send(200, json.dumps(res, ensure_ascii=False))
        if path in ("/api/auction/analysis/lock", "/api/auction_analysis_lock"):
            try:
                data = auction_core.analysis_lock()
            except Exception as e:
                data = {"locked": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200])}
            return self._send(200, json.dumps(data, ensure_ascii=False))
        return self._send(404, json.dumps({"ok": False, "error": "not found"}, ensure_ascii=False))

    def do_GET(self):
        u = urlparse(self.path)
        path = u.path.rstrip("/") or "/"

        if path in ("/", "/index.html", "/panel.html"):
            return self._serve_file("panel.html")

        if path in ("/sentiment", "/sentiment.html"):
            return self._serve_file("sentiment.html")

        if path in ("/lianban", "/lianban.html"):
            return self._serve_file("lianban.html")

        if path in ("/auction", "/auction.html"):
            return self._serve_file("auction.html")

        if path in ("/auction-analysis", "/auction-analysis.html", "/auction_analysis"):
            return self._serve_file("auction-analysis.html")

        if path in ("/screener", "/screener.html", "/wencai", "/wencai.html"):
            return self._serve_file("screener.html")

        if path in ("/api/screener/meta", "/api/screener_meta"):
            try:
                data = screener.meta()
            except Exception as e:
                data = {"examples": [], "fields": [], "error": "%s: %s" % (type(e).__name__, str(e)[:200])}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path in ("/api/screener/favorites", "/api/screener_favorites"):
            try:
                data = screener.favorites_get()
            except Exception as e:
                data = {"ok": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200]), "updated": 0, "items": []}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path in ("/api/auction/analysis/state", "/api/auction_analysis_state"):
            try:
                data = auction_core.analysis_state()
            except Exception as e:
                data = {"locked": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200])}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path in ("/api/auction/state", "/api/auction_state"):
            try:
                data = auction_core.state_payload()
            except Exception as e:
                data = {"error": str(e)[:200], "cands": [], "picks": []}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path == "/echarts.min.js":
            return self._serve_file("echarts.min.js")

        if path == "/api/stream":
            return self._sse()

        if path == "/api/feed":
            try:
                hours = int(parse_qs(u.query).get("hours", ["24"])[0])
            except Exception:
                hours = 24
            if hours < 0:
                hours = 0
            try:
                data = dingall_core.build_feed(hours)
            except Exception as e:
                data = {"updated": "", "total": 0, "hours": hours,
                        "sources": [], "posts": [], "error": str(e)[:200]}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path == "/api/data":
            with LOCK:
                snap = STATE["snapshot"]
                if not snap:
                    return self._send(200, json.dumps({
                        "ready": False,
                        "error": STATE.get("last_error") or "正在初始化数据…",
                    }, ensure_ascii=False))
                today_str = snap["date"]
                cur_hist = STATE["history"].get(today_str) or {}
                today_ohlc = None
                if all(k in cur_hist for k in ("o", "c", "l", "h")):
                    today_ohlc = (cur_hist["o"], cur_hist["c"], cur_hist["l"], cur_hist["h"])
                payload = {
                    "ready": True,
                    "current": {k: v for k, v in snap.items() if k != "zt_codes"},
                    "intraday": STATE["intraday"][-240:],
                    "kline": build_kline(STATE["history"], today_str, today_ohlc),
                    "server_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "refresh_count": STATE["refresh_count"],
                    "stale": (time.time() - STATE["last_ok"]) > 180,
                }
            return self._send(200, json.dumps(payload, ensure_ascii=False))

        if path in ("/api/zt-kline", "/api/ztkline"):
            # 情绪看板的涨跌停家数走势图：数据走东财涨停池/跌停池（与页面卡片同口径），
            # 由服务端抓 + 缓存，前端只发这一个请求 —— 否则浏览器要发 90 个跨域
            # JSONP 才能凑出 30 天，既占满并发又容易被东财限流。
            try:
                limit = int(parse_qs(u.query).get("limit", ["30"])[0])
            except Exception:
                limit = 30
            limit = max(5, min(60, limit))
            try:
                data = sentiment_core.zt_kline_payload(limit=limit)
            except Exception as e:
                data = {"ready": False, "error": str(e)[:200], "series": []}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path in ("/api/zt-diag", "/api/ztdiag"):
            # 排查用：串行逐日问东财，看线上哪几天拿不到、各花多久。
            # 线上出过「图只有 7 天且日期是散的」—— 那是限流不是历史深度，
            # 光看 /api/zt-kline 分不出来，得看每一行的 tc 和耗时。
            try:
                n = int(parse_qs(u.query).get("days", ["18"])[0])
            except Exception:
                n = 18
            try:
                data = sentiment_core.zt_hist_diag(days=max(5, min(30, n)))
            except Exception as e:
                data = {"error": str(e)[:200], "rows": []}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path in ("/api/zt-stocks", "/api/ztstocks"):
            # 涨停个股（按连板分组，每只附题材与板块）。
            # 需要两个上游：东财涨停池给连板/板块/封单，同花顺给涨停原因（题材），
            # 服务端合并 + 缓存 25 秒，前端一个请求拿完。
            try:
                data = sentiment_core.zt_stocks_payload()
            except Exception as e:
                data = {"ok": False, "error": str(e)[:200], "groups": []}
            if data is None:
                data = {"ok": False, "error": "涨停池暂无数据（上游未响应）", "groups": []}
            return self._send(200, json.dumps(data, ensure_ascii=False))

        if path in ("/api/health", "/healthz"):
            with LOCK:
                return self._send(200, json.dumps({
                    "ok": bool(STATE["snapshot"]),
                    "last_ok": STATE["last_ok"],
                    "error": STATE["last_error"],
                    "refreshes": STATE["refresh_count"],
                    "feed": dingall_core.poll_health(),
                }, ensure_ascii=False))

        return self._send(404, json.dumps({"error": "not found"}, ensure_ascii=False))


def worker():
    """后台：启动先回补历史（较慢，放后台避免阻塞端口绑定），然后进入刷新循环。"""
    try:
        sentiment_core.bootstrap()
    except Exception as e:
        print("[error] bootstrap 失败：%r" % (e,), flush=True)
    try:
        sentiment_core.refresh_worker()
    except Exception as e:
        print("[error] refresh_worker 退出：%r" % (e,), flush=True)


def main():
    port = int(os.environ.get("PORT", "10000"))
    # 先把端口开起来，再让后台线程慢慢抓上游：
    # /api/feed 只读内存快照，首次请求若快照还没建好才同步抓一次。
    threading.Thread(target=worker, daemon=True).start()
    dingall_core.start_background_refresher()
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print("盘中作战看板已启动: 0.0.0.0:%d" % port, flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        srv.shutdown()


if __name__ == "__main__":
    main()
