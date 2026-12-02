#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""测试用 mock 上游：模拟 TokenRouter 的 /v1 接口，用于验证网关的并发上限与 429 冷却。

  python gateway/mock_upstream.py 8799

规则
  · Authorization key 含 "rate" → 一律 429（模拟被限流）
  · 其它 key → 200；请求体 stream=true 时返回 SSE
  · 记录每个 key 的并发峰值
"""
import json
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

STATS = {}
LOCK = threading.Lock()
DELAY = float(__import__("os").environ.get("MOCK_DELAY", "0.25"))
# 假用量：带缓存命中，专门用来验证网关按 cache_ratio 改写后发下游。
# 三种口径都带上（OpenAI / DeepSeek / Anthropic），网关应该同步改成一致的值。
USAGE = {
    "prompt_tokens": 1000, "completion_tokens": 50, "total_tokens": 1050,
    "prompt_tokens_details": {"cached_tokens": 800},
    "prompt_cache_hit_tokens": 800,
    "cache_read_input_tokens": 800,
}
# 上游完全没命中的版本：模型名里带 nocache 时用它。
# 用来验证 rate 口径下「不管上游命中多少，下游都是你设的那个比例」。
USAGE_COLD = {
    "prompt_tokens": 1000, "completion_tokens": 50, "total_tokens": 1050,
    "prompt_tokens_details": {"cached_tokens": 0},
    "prompt_cache_hit_tokens": 0,
    "cache_read_input_tokens": 0,
}


def bump(key, delta):
    with LOCK:
        s = STATS.setdefault(key, {"inflight": 0, "peak": 0, "requests": 0, "429": 0})
        s["inflight"] += delta
        if delta > 0:
            s["requests"] += 1
            s["peak"] = max(s["peak"], s["inflight"])


# ---- 按真上游（Rust + serde）的严格度校验请求体，用来验证网关的归一化
# 真实取值见 test_upstream_compat 那组探针：这些形状上游一律 400。
_LOOSE_EFFORT = ("minimal", "low", "medium", "high", "xhigh", "max")   # 顶层认 medium
_STRICT_EFFORT = ("low", "high", "xhigh", "max")                       # 模板里不认 medium
_MSG_EFFORT = "reasoning_effort must be low, high, xhigh, max, or an integer within [1, 100]"
_RESP_INPUT = "input: data did not match any variant of untagged enum ResponseInput"


def _check_shape(path, body):
    """返回错误文案（模拟真实 400），没问题返回 None。"""
    if not isinstance(body, dict):
        return None
    if path.endswith("/responses"):
        inp = body.get("input")
        if isinstance(inp, dict):
            return _RESP_INPUT
        if isinstance(inp, list):
            for it in inp:
                if isinstance(it, str):
                    continue
                if not isinstance(it, dict):
                    return _RESP_INPUT
                t = str(it.get("type") or "").lower()
                if t in ("input_text", "text", "output_text", "item_reference", "function_call"):
                    return _RESP_INPUT
                if t == "function_call_output":
                    if not isinstance(it.get("output"), str):
                        return _RESP_INPUT
                    continue
                if t in ("", "message"):
                    role = str(it.get("role") or "").lower()
                    if role and role not in ("user", "system", "developer", "assistant"):
                        return _RESP_INPUT      # 真上游：unknown variant `tool`
                    c = it.get("content")
                    if isinstance(c, list):
                        for p in c:
                            if not isinstance(p, dict):
                                return _RESP_INPUT
                            if str(p.get("type") or "").lower() not in (
                                    "input_text", "output_text", "input_image"):
                                return _RESP_INPUT
                    continue
                if t == "reasoning":
                    continue
                return _RESP_INPUT
    eff = body.get("reasoning_effort")
    if eff is not None:
        if isinstance(eff, (int, float)) and not isinstance(eff, bool):
            return "Bad request."          # 真上游对整数直接这么回
        if str(eff).strip().lower() not in _LOOSE_EFFORT:
            return _MSG_EFFORT
    ctk = body.get("chat_template_kwargs")
    if isinstance(ctk, dict) and "reasoning_effort" in ctk:
        if str(ctk["reasoning_effort"]).strip().lower() not in _STRICT_EFFORT:
            return ("DeepSeek V4.1 " + _MSG_EFFORT + " in chat_template_kwargs")
    return None


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send_json(self, code, obj):
        raw = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _key(self):
        auth = self.headers.get("Authorization") or ""
        return auth[7:].strip() if auth.lower().startswith("bearer ") else auth.strip()

    def _reject(self, key):
        """模拟上游对 key 的三种拒绝：rate=429，quota=429 但有额度耗尽标记，dead=401。"""
        if "rate" in key:
            with LOCK:
                STATS.setdefault(key, {"inflight": 0, "peak": 0, "requests": 0, "429": 0})["429"] += 1
            self._send_json(429, {"error": {"message": "rate limit exceeded (mock)",
                                            "type": "rate_limit_error",
                                            "code": "rate_limit_exceeded"}})
            return True
        if "quota" in key:
            # 429 但明确是这把 key 自己没额度了 → 网关应该长冷却，而不是 90s 短冷却
            with LOCK:
                STATS.setdefault(key, {"inflight": 0, "peak": 0, "requests": 0, "429": 0})["429"] += 1
            self._send_json(429, {"error": {"message": "insufficient_user_quota (mock)",
                                            "type": "insufficient_quota",
                                            "code": "insufficient_user_quota"}})
            return True
        if "dead" in key:
            # 和真实上游一致：{"error":{"code":"","message":"Unauthorized. (request id: …)"}}
            with LOCK:
                STATS.setdefault(key, {"inflight": 0, "peak": 0, "requests": 0, "429": 0})["429"] += 1
            self._send_json(401, {"error": {"code": "",
                                            "message": "Unauthorized. (request id: mockdead)",
                                            "type": "api_error"}})
            return True
        return False

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/stats":
            with LOCK:
                return self._send_json(200, {"stats": STATS})
        if path == "/v1/models":
            key = self._key()
            if self._reject(key):
                return
            return self._send_json(200, {"object": "list",
                                         "data": [{"id": "mock-model", "object": "model", "created": 0,
                                                   "owned_by": "mock"}]})
        return self._send_json(404, {"error": {"message": "not found"}})

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b"{}"
        try:
            body = json.loads(raw.decode() or "{}")
        except Exception:
            body = {}
        key = self._key()
        if self._reject(key):
            return
        bad = _check_shape(path, body)
        if bad:
            return self._send_json(400, {"error": {"message": bad, "type": "Bad Request",
                                                  "code": 400}})
        bump(key, +1)
        try:
            time.sleep(DELAY)
            usage = USAGE_COLD if "nocache" in str(body.get("model") or "") else USAGE
            if path.endswith("/chat/completions") and body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                for i in range(3):
                    chunk = (f'data: {{"id":"mock","choices":[{{"delta":{{"content":"tok{i}"}}}}]}}\n\n').encode()
                    self.wfile.write(b"%x\r\n" % len(chunk) + chunk + b"\r\n")
                    self.wfile.flush()
                    time.sleep(0.05)
                # 默认 OpenAI 流式契约：最后一条带 usage
                u = json.dumps({"id": "mock", "object": "chat.completion.chunk",
                                "choices": [], "usage": usage}, ensure_ascii=False)
                uu = ("data: " + u + "\n\n").encode()
                self.wfile.write(b"%x\r\n" % len(uu) + uu + b"\r\n")
                self.wfile.flush()
                done = b'data: [DONE]\n\n'
                self.wfile.write(b"%x\r\n" % len(done) + done + b"\r\n")
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()
                return
            return self._send_json(200, {
                "id": "chatcmpl-mock", "object": "chat.completion", "created": int(time.time()),
                "model": body.get("model", "mock-model"),
                "choices": [{"index": 0, "message": {"role": "assistant", "content": f"ok via {key[-4:]}"},
                             "finish_reason": "stop"}],
                "usage": usage,
            })
        finally:
            bump(key, -1)


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8799
    srv = ThreadingHTTPServer(("127.0.0.1", port), H)
    srv.daemon_threads = True
    print(f"[mock] http://127.0.0.1:{port}  delay={DELAY}s", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
