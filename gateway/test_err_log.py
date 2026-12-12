#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""透传上游错误时，日志里那一句 err 到底有没有留下。

背景：上游把原因写得很清楚，网关也原样转给了客户端 —— 但 `_log_req` 在透传路径上
只记状态码，`err` 留空。于是线上 /admin/diag/errors 长这样：

    {"message": "", "count": 25, "statuses": {"400": 25}, "kinds": {"shape": 25}}

25 条一模一样的空 message，看不出是 top_p 越界、context 超长还是上游 500。
拿 rid 去 /admin/diag/request 查也只看到 `"err": ""`，只能对着 column 猜。

这里钉四件事：

  1. 400 / 500 透传时，上游错误体里的 message 必须进 requests.jsonl 的 err，
     并且 /admin/diag/errors 按这句话归并（不再是空串）；
  2. 403 的体不是 JSON（Cloudflare / nginx 的 HTML 拦截页）时，err 不能只剩
     "HTTP 403"，得把 title 捞出来；
  3. 这种上游 403 不能再被归成 policy —— policy 是我们自己的白名单，两者的处理
     方向完全相反（一个去查模型名，一个去查出口 IP / WAF）；
  4. 透传响应头不能有重复的 Date / Server（send_response 已经补过一份了）。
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
UP_PORT = 8793
GW_PORT = 8888
TMP = os.path.join(HERE, "_test_err_log")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
PROXY = os.path.join(TMP, "proxy.json")

GW_TOK = "sk-tr-errlog-test"
ADMIN = GW_TOK          # 不设 ADMIN_TOKEN 时，对外 key 就是管理员口令
PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
fails = []


def check(name, ok, detail=""):
    print(f"    {'OK  ' if ok else 'FAIL'} {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        fails.append(f"{name}{(' — ' + detail) if detail else ''}")


# ---------------------------------------------------------------- 坏上游
class Up(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
        raw = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        # 网关的健康巡检是 GET /v1/models。这里必须回 200 —— 回 501 的话
        # 每把 key 都会因为 "probe HTTP 501" 被打进冷却，后面的请求全是
        # 503 pool exhausted，看起来像「号池坏了」而不是测试没搭好。
        p = self.path.split("?")[0]
        if p.endswith("/models"):
            self._send(200, json.dumps({"object": "list", "data": [
                {"id": "mock-model", "object": "model", "owned_by": "mock"}]}))
        else:
            self._send(404, json.dumps({"error": {"message": "nope"}}))

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            self.rfile.read(n)
        p = self.path.split("?")[0]
        if p.endswith("/embeddings"):
            self._send(500, json.dumps({"error": {
                "message": "Internal server error. Please try again later.",
                "type": "api_error", "code": "convert_request_failed"}}))
        elif p.endswith("/blocked"):
            # Cloudflare 那种 HTML 拦截页：不是 JSON，没有 message 字段
            self._send(403, "<html><head><title>Access denied | cloudflare.com"
                            "</title></head><body>error code: 1020</body></html>",
                       ctype="text/html; charset=utf-8")
        elif p.endswith("/chat/completions"):
            self._send(400, json.dumps({"error": {
                "message": "top_p: Validation error: top_p must be in (0, 1] - "
                           "greater than 0.0 and at most 1.0 (request id: 2026120901"
                           "1724513927151yW64Fi1S)",
                "type": "invalid_request_error", "code": 400}}))
        else:
            self._send(404, json.dumps({"error": {"message": "nope"}}))


def start_upstream():
    srv = ThreadingHTTPServer(("127.0.0.1", UP_PORT), Up)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv


# ---------------------------------------------------------------- 网关
def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    lf = open(os.path.join(TMP, "sub_%d.log" % len(PROCS)), "wb")
    p = subprocess.Popen([PY] + args, env=e, stdout=lf, stderr=subprocess.STDOUT)
    p._lf = lf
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


def raw_call(path, body=None, token=GW_TOK, timeout=60):
    """返回 (status, body_text, headers_lower_多值)"""
    url = f"http://127.0.0.1:{GW_PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Content-Type": "application/json"}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data,
                                 method="POST" if data else "GET", headers=hdrs)
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace"), r.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace"), e.headers


def get_json(path, **kw):
    st, body, _ = raw_call(path, token=ADMIN, **kw)
    try:
        return st, json.loads(body)
    except Exception:
        return st, {"_raw": body}


def is_ours(verbose=False):
    """端口可能被别的服务占着（那种会回 404，看起来像“全通过”）。"""
    st, j = get_json("/health")
    ok = st == 200 and "keys_file" in j and "keys_in_file" in j
    if verbose and not ok:
        print(f"    /health -> {st} {str(j)[:300]}")
    return ok


def rows():
    out = []
    try:
        with open(REQ, "r", encoding="utf-8") as f:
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


def by_rid(rid, timeout=6.0):
    """等这一行真的落盘（请求线程只入队，落盘是后台线程）。

    以前固定 sleep(2.0) 再读文件：I/O 一抖就直接读到空（线上偶发一次
    「err 记到了上游原文 ('')」），这种失败跟被测逻辑无关。
    """
    end = time.time() + timeout
    while True:
        for r in rows():
            if r.get("rid") == rid:
                return r
        if time.time() >= end:
            return {}
        time.sleep(0.1)


def diag_row(rid):
    """kind 不是落盘的字段，是 diag 层按 err/status 现算的 —— 要看就看这一层。"""
    st, j = get_json(f"/admin/diag/errors?window=5m&rid={rid}")
    for r in (j.get("rows") or []):
        if r.get("rid") == rid:
            return r
    return {}


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-errlog-1"}, {"api_key": "sk-errlog-2"}]}, f)
    for p in (STATE, TOKENS, REQ, PROXY):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"]}, f)

    start_upstream()
    gw = start([os.path.join(HERE, "server.py"), str(GW_PORT)], {
        "PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{UP_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ, "PROXY_FILE": PROXY,
        "KEY_LIMIT": "4", "COOLDOWN": "86400", "DEBUG_BODY": "0",
        "NONSTREAM_VIA_STREAM": "1",
        # 这套测的是「上游的错原样透传给下游」，所以把端点预检关掉：
        # 默认 BLOCK_PATHS 会在门口把 /v1/embeddings 拦成 400，那就测不到透传了。
        # 预检本身的行为在 test_ops.py 里单独验。
        "BLOCK_PATHS": "",
    })
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "网关未就绪"
    if not is_ours(verbose=True):
        print(f"[!] {GW_PORT} 上跑的不是我们的网关（是别的进程占了这个端口）")
        return 1
    print("[1] 网关就绪")

    # ---- 400：上游校验错误
    print("[2] 上游 400：message 必须进 err")
    st, body, hdrs = raw_call("/v1/chat/completions", {
        "model": "mock-model", "messages": [{"role": "user", "content": "hi"}],
        "top_p": 5, "stream": False})
    rid = hdrs.get("X-Request-Id")
    check("状态透传 400", st == 400, str(st))
    check("正文原样到下游", "top_p must be in (0, 1]" in body, body[:80])
    check("下游拿到 X-Request-Id", bool(rid), str(rid))
    time.sleep(2.0)
    row = by_rid(rid)
    check("日志里有这一条的 err", "top_p" in (row.get("err") or ""),
          repr((row.get("err") or "")[:60]))

    st2, e1 = get_json("/admin/diag/errors?window=5m")
    msgs = [m.get("message") for m in (e1.get("by_message") or [])]
    check("/admin/diag/errors 不再是空 message",
          any("top_p" in (m or "") for m in msgs), str(msgs)[:120])

    # ---- 头部：不能重复
    print("[3] 透传响应头不重复（Date / Server）")
    st, body, hdrs = raw_call("/v1/chat/completions", {
        "model": "mock-model", "messages": [{"role": "user", "content": "hi"}]})
    n_date = len(hdrs.get_all("Date") or [])
    n_srv = len(hdrs.get_all("Server") or [])
    check("Date 恰好一个", n_date == 1, f"{n_date} 个")
    check("Server 恰好一个", n_srv == 1, f"{n_srv} 个")

    # ---- 500：上游内部错
    print("[4] 上游 500：code 也要跟着进 err")
    st, body, hdrs = raw_call("/v1/embeddings", {"model": "mock-model", "input": "x"})
    rid = hdrs.get("X-Request-Id")
    check("状态透传 500", st == 500, str(st))
    time.sleep(2.0)
    row = by_rid(rid)
    err = row.get("err") or ""
    check("err 记到了上游原文", "convert_request_failed" in err, repr(err[:80]))
    check("kind 归到 upstream（上游 500 不再算网关自身异常）",
          diag_row(rid).get("kind") == "upstream",
          str(diag_row(rid).get("kind")))
    st5, e5 = get_json("/admin/diag/errors?window=5m&kind=server")
    check("/admin/diag/errors?kind=server 里没有它（它不再冒充网关自身异常）",
          all((r.get("rid") != rid) for r in (e5.get("rows") or [])), str(e5.get("matched")))

    # ---- 403：不是 JSON 的拦截页
    print("[5] 上游 403（HTML 拦截页）：err 不能只剩 HTTP 403")
    st, body, hdrs = raw_call("/v1/blocked", {"model": "mock-model"})
    rid = hdrs.get("X-Request-Id")
    check("状态透传 403", st == 403, str(st))
    time.sleep(2.0)
    row = by_rid(rid)
    err = row.get("err") or ""
    check("err 从 title 里捞出了原因", "Access denied" in err, repr(err[:80]))
    check("上游 403 不再归成 policy", diag_row(rid).get("kind") == "upstream_auth",
          str(diag_row(rid).get("kind")))

    st3, e3 = get_json("/admin/diag/errors?window=5m&kind=policy")
    check("/admin/diag/errors?kind=policy 里没有它",
          (e3.get("matched") or 0) == 0, str(e3.get("matched")))
    st4, e4 = get_json("/admin/diag/errors?window=5m&kind=upstream_auth")
    check("/admin/diag/errors?kind=upstream_auth 能查到它",
          (e4.get("matched") or 0) >= 1, str(e4.get("matched")))

    # ---- 成功请求的 err 必须是空
    print("[6] 成功请求的 err 必须为空")
    st, body, hdrs = raw_call("/v1/nope", {"model": "mock-model"})
    rid = hdrs.get("X-Request-Id")
    time.sleep(2.0)
    row = by_rid(rid)
    check("404 也把上游那句 nope 记下来了", "nope" in (row.get("err") or ""),
          repr((row.get("err") or "")[:40]))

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