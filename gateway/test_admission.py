#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""上游「准入被拒」（cache-only admission rejected…）该怎么处理。

上游路由器用 429 回一句：

    cache-only admission rejected a cold, unavailable, or overloaded request

意思是「这个副本现在不收」—— 前缀缓存不在它上面（cold）、副本下线、或者它正忙。
它**不是**限流，更不是这把 key 有问题。

以前这条路跟真 429 共用：撞一次就把 key 冷却 RATE_COOLDOWN(90s)，然后换下一把。
线上看到的就是「每个 key 的 cooldown_count 六十多次 / rate_limited 记了两万多 /
下游一条错都没有」—— 重试是成功的，但白白把好 key 摘出轮转 90 秒，还把统计口径
搅成「上游在限流」。

现在钉住：

  1. 被拒一次 → 不冷却、不记 rate_limited，立刻换 attempt，最后成功返回 200；
  2. 一把 key 的冷却计数必须还是 0（没写进 state.json）；
  3. 同一个请求被连拒到 ADMISSION_TRY_LIMIT → 429 原样给下游，日志 kind=admission，
     而不是 rate_limit；
  4. /admin/diag 里能看到 admission 这个数（以前它藏在 offenders 的 last_error 里）。
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
UP_PORT = 8792
GW_PORT = 8887
TMP = os.path.join(HERE, "_test_admission")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
PROXY = os.path.join(TMP, "proxy.json")
GW_TOK = "sk-tr-adm-test"
ADMIN = GW_TOK
ADM_MSG = ("cache-only admission rejected a cold, unavailable, or overloaded "
           "request (request id: 20261208193543148859138Yqz5fR7S)")
TRY_LIMIT = 3           # 跟下面的 ADMISSION_TRY_LIMIT 对齐

PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
fails = []
flaky = {"hits": 0}      # mock-admit-once：全局第一次被拒，之后放行


def check(name, ok, detail=""):
    print(f"    {'OK  ' if ok else 'FAIL'} {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        fails.append(name + ((" — " + detail) if detail else ""))


OK_CHAT = json.dumps({
    "id": "chatcmpl-mock", "object": "chat.completion", "created": 1796779000,
    "model": "mock-model",
    "choices": [{"index": 0, "message": {"role": "assistant", "content": "pong"},
                 "finish_reason": "stop"}],
    "usage": {"prompt_tokens": 5, "completion_tokens": 1, "total_tokens": 6},
})


class Up(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body):
        raw = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path.split("?")[0].endswith("/models"):
            self._send(200, json.dumps({"object": "list", "data": [
                {"id": "mock-model", "object": "model", "owned_by": "mock"}]}))
        else:
            self._send(404, "{}")

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b"{}"
        try:
            model = json.loads(raw.decode("utf-8", "replace")).get("model") or ""
        except Exception:
            model = ""
        if model == "mock-rate":
            # 真·限流：这条必须还走冷却那条路
            self._send(429, json.dumps({"error": {
                "message": "Rate limit reached for requests",
                "type": "rate_limit_error", "code": "rate_limit_exceeded"}}))
            return
        if model == "mock-busy":
            self._send(429, json.dumps({"error": {
                "message": ADM_MSG, "type": "rate_limit_error", "code": "429"}}))
            return
        # mock-admit-once：整个测试里只拒一次，用来验证「换 attempt 就过了」。
        # 不按 key 计时 —— 网关换 attempt 可能换 key，按 key 计数会一开始就把
        # 所有 key 都用掉，测出来的是「循环次数」（max_try=len(keys)）而不是准入重试。
        if flaky["hits"] == 0:
            flaky["hits"] = 1
            self._send(429, json.dumps({"error": {
                "message": ADM_MSG, "type": "rate_limit_error", "code": "429"}}))
            return
        self._send(200, OK_CHAT)


def start_upstream():
    srv = ThreadingHTTPServer(("127.0.0.1", UP_PORT), Up)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    p = subprocess.Popen([PY] + args, env=e, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL)
    PROCS.append(p)
    return p


def wait(url, timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        try:
            OPENER.open(url, timeout=2).read()
            return True
        except Exception:
            time.sleep(0.3)
    return False


def call(path, body=None, token=GW_TOK, timeout=60):
    url = f"http://127.0.0.1:{GW_PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Content-Type": "application/json"}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET",
                                 headers=hdrs)
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace"), r.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace"), e.headers


def json_get(path, token=ADMIN):
    st, body, _ = call(path, token=token)
    try:
        return st, json.loads(body)
    except Exception:
        return st, {"_raw": body}


def pool():
    st, j = json_get("/admin/pool")
    return j


def rows():
    out = []
    try:
        with open(REQ, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        out.append(json.loads(line))
                    except Exception:
                        pass
    except FileNotFoundError:
        pass
    return out


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": f"sk-adm-{i}"} for i in range(1, 6)]}, f)
    for p in (STATE, TOKENS, REQ, PROXY):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"]}, f)

    start_upstream()
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], {
        "PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{UP_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ, "PROXY_FILE": PROXY,
        "KEY_LIMIT": "4", "COOLDOWN": "86400", "RATE_COOLDOWN": "90",
        "RATE_TRY_LIMIT": "2",          # 真 429 那条路只走两次，别把测试拖成分钟级
        "ADMISSION_TRY_LIMIT": str(TRY_LIMIT),
        "NONSTREAM_VIA_STREAM": "0",
    })
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "网关未就绪"
    st, j = json_get("/health")
    if not (st == 200 and "keys_in_file" in j):
        print(f"[!] {GW_PORT} 上跑的不是我们的网关")
        return 1
    print("[1] 网关就绪")

    # ---------------- 被拒一次 → 换 attempt → 成功，不冷却
    print("[2] 被拒一次：自动换 attempt，下游仍拿 200，key 不进冷却")
    st, body, hdrs = call("/v1/chat/completions", {
        "model": "mock-admit-once", "messages": [{"role": "user", "content": "hi"}]})
    check("下游拿到 200", st == 200, str(st))
    check("正文是上游正常回答", "pong" in body, body[:80])
    p = pool()
    check("admission 计数恰好 +1（被拒一次就过了）",
          int(p.get("admission") or 0) == 1, str(p.get("admission")))
    check("没有记成 rate_limited", int(p.get("rate_limited") or 0) == 0,
          str(p.get("rate_limited")))
    check("没有 key 被冷却", int(p.get("cooling") or 0) == 0, str(p.get("cooling")))
    cooled = [k for k in (p.get("pool") or []) if k.get("cooldown_count")]
    check("冷却计数全是 0", not cooled, json.dumps(
        [k.get("key") for k in cooled], ensure_ascii=False))

    # ---------------- 一直被拒 → 429 原样给下游
    print(f"[3] 连续被拒到 {TRY_LIMIT} 次：429 原样给下游，kind=admission")
    before = int(pool().get("admission") or 0)
    st, body, hdrs = call("/v1/chat/completions", {
        "model": "mock-busy", "messages": [{"role": "user", "content": "hi"}]})
    rid = hdrs.get("X-Request-Id")
    check("下游拿到 429", st == 429, str(st))
    check("下游拿到的是上游那句原文", "admission rejected" in body, body[:100])
    check("下游拿到 X-Request-Id", bool(rid), str(rid))
    p2 = pool()
    delta = int(p2.get("admission") or 0) - before
    check(f"本次撞满 {TRY_LIMIT} 次才放弃", delta == TRY_LIMIT, str(delta))
    check("仍然没有 key 被冷却", int(p2.get("cooling") or 0) == 0, str(p2.get("cooling")))

    time.sleep(2.0)
    row = {}
    for r in rows():
        if r.get("rid") == rid:
            row = r
            break
    check("日志 err 记的是上游原文", "admission rejected" in (row.get("err") or ""),
          repr((row.get("err") or "")[:70]))
    st2, e = json_get(f"/admin/diag/errors?window=5m&rid={rid}")
    kinds = [x.get("kind") for x in (e.get("rows") or []) if x.get("rid") == rid]
    check("kind=admission（不再混进 rate_limit）", kinds == ["admission"], str(kinds))

    st3, e3 = json_get("/admin/diag/errors?window=5m&kind=admission")
    check("/admin/diag/errors?kind=admission 能查到", (e3.get("matched") or 0) >= 1,
          str(e3.get("matched")))

    # ---------------- /admin/diag 里能看到这个数
    print("[4] /admin/diag 要能看到 admission，而不是只能翻 offenders")
    st4, d = json_get("/admin/diag")
    check("pool.admission 有值", "admission" in (d.get("pool") or {}),
          str((d.get("pool") or {}).get("admission")))
    codes = [p.get("code") for p in (d.get("problems") or [])]
    check("problems 里有 admission 一条", "admission" in codes, str(codes))
    hint = [p.get("hint") for p in (d.get("problems") or [])
            if p.get("code") == "admission"]
    check("hint 说清是副本拒收、跟 key 无关",
          bool(hint) and "key" in hint[0], str(hint)[:120])

    # ---------------- 冷却是真 429 的活，不能被顺手停掉
    print("[5] 真限流（普通 429）仍然要冷却")
    st, body, _ = call("/v1/chat/completions", {
        "model": "mock-rate", "messages": [{"role": "user", "content": "hi"}]})
    p3 = pool()
    check("普通 429 记在 rate_limited 上", int(p3.get("rate_limited") or 0) >= 1,
          str(p3.get("rate_limited")))
    check("普通 429 会冷却 key", int(p3.get("cooling") or 0) >= 1,
          str(p3.get("cooling")))

    print(f"\nRESULT: {len(fails)} 项失败" if fails else "\n全部通过")
    for f in fails:
        print("  -", f)
    return 1 if fails else 0


if __name__ == "__main__":
    try:
        code = main()
    finally:
        for p in PROCS:
            try:
                p.terminate()
            except Exception:
                pass
    print(f"EXIT={code}")
    sys.exit(code)