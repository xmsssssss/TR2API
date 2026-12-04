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
LAST = {}          # path → 收到的最后一个请求体，测试用来断言网关到底改成了什么
LOCK = threading.Lock()
DELAY = float(__import__("os").environ.get("MOCK_DELAY", "0.25"))
# 模型名里带 "stall" 时：收了请求，一个字节都不吐，直到 STALL 秒过去。
# 专门用来验证网关的读超时 / 总预算 / 504 —— 真上游卡死就是这样。
STALL = float(__import__("os").environ.get("MOCK_STALL", "30"))
# 模型名里带 "slow" 时：总耗时超过网关的读超时，但每片之间只隔 SLOW 秒。
# 用来对比「流式能活、非流式必被砍」。
SLOW = float(__import__("os").environ.get("MOCK_SLOW", "1.2"))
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
# 这里是逐条对着 2026-12 的真实探测结果抄的，不是照 OpenAI 文档写的：
_TOP_EFFORT = ("minimal", "low", "medium", "high", "xhigh", "max")   # 顶层认六档
_TEMPLATE_EFFORT = ("low", "high", "xhigh", "max")                   # chat 模板里不认 minimal/medium
_RESP_EFFORT = ("minimal", "low", "medium", "high")                  # responses 的 reasoning.effort serde
_MSG_EFFORT = "reasoning_effort must be low, high, xhigh, max, or an integer within [1, 100]"
_RESP_INPUT = "input: data did not match any variant of untagged enum ResponseInput"
_RESP_CONTENT = "input[0]: data did not match any variant of untagged enum ResponseMessageContent"
_CHAT_CONTENT = "messages[0]: data did not match any variant of untagged enum MessageContent"
_TEXT_PART_TYPES = ("text", "input_text", "output_text")
_RESP_ROLES = ("user", "system", "developer", "assistant")


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _check_chat(body):
    msgs = body.get("messages")
    if not isinstance(msgs, list) or not msgs:
        return "Bad request."
    for m in msgs:
        if not isinstance(m, dict):
            return _CHAT_CONTENT
        role = str(m.get("role") or "").lower()
        if role not in ("system", "user", "assistant", "tool", "function", "developer"):
            return f"messages[0].role: unknown variant `{role}`, expected one of `system`, `user`, `assistant`, `tool`, `function`, `developer`"
        if role == "tool" and not m.get("tool_call_id"):
            return "messages[0]: missing field `tool_call_id`"
        if role == "function" and not m.get("name"):
            return "messages[0]: missing field `name`"
        tcs = m.get("tool_calls")
        if tcs is not None:
            if not isinstance(tcs, list):
                return _CHAT_CONTENT
            for tc in tcs:
                if not isinstance(tc, dict):
                    return _CHAT_CONTENT
                if not isinstance(tc.get("id"), str):
                    if "id" not in tc:
                        return "messages[0]: missing field `id`"
                    return ("messages[0]: invalid type: integer, expected a string "
                            "at line 1 column 1")
                if "type" not in tc:
                    return "messages[0]: missing field `type`"
                if str(tc.get("type") or "").lower() != "function":
                    return "Only function tool calls are supported."
                fn = tc.get("function")
                if not isinstance(fn, dict):
                    return ("messages[0]: invalid type: null, expected struct "
                            "FunctionCallResponse at line 1 column 1")
                if not isinstance(fn.get("name"), str):
                    return "messages[0]: missing field `name`"
                if "arguments" in fn and not isinstance(fn["arguments"], str):
                    return "messages[0]: invalid type, expected a string at line 1 column 1"
        c = m.get("content")
        if c is None:
            if role == "assistant" and m.get("tool_calls"):
                continue
            return _CHAT_CONTENT
        if isinstance(c, str):
            if c == "":
                return "messages: Validation error: message content cannot be empty"
            continue
        if not isinstance(c, list):
            return _CHAT_CONTENT
        if not c:
            return "messages: Validation error: message content parts cannot be empty"
        for p in c:
            if not isinstance(p, dict):
                return _CHAT_CONTENT                 # 真上游不认裸字符串块
            t = str(p.get("type") or "").lower()
            if t == "text":
                if not isinstance(p.get("text"), str):
                    return _CHAT_CONTENT
            elif t == "image_url":
                u = p.get("image_url")
                if not (isinstance(u, dict) and isinstance(u.get("url"), str)):
                    return _CHAT_CONTENT
            else:
                return _CHAT_CONTENT                 # input_text / input_image / 自定义 type 全 400
    eff = body.get("reasoning_effort")
    if eff is not None:
        if _num(eff):
            return "Bad request."                    # 顶层整数直接拒
        if str(eff).strip().lower() not in _TOP_EFFORT:
            return "DeepSeek V4.1 " + _MSG_EFFORT
    tools = body.get("tools")
    if tools is not None:
        if not isinstance(tools, list):
            return "Bad request."
        for t in tools:
            if not isinstance(t, dict):
                return "Only function tools are supported."
            if t.get("type") != "function":       # 大小写敏感：FUNCTION 也是 400
                return "Only function tools are supported."
            fn = t.get("function")
            if not isinstance(fn, dict):
                return "tools[0].function: missing field `parameters` at line 1 column 1"
            if not isinstance(fn.get("parameters"), dict):
                return "tools[0].function: missing field `parameters` at line 1 column 1"
    tc = body.get("tool_choice")
    if isinstance(tc, dict):
        fn = tc.get("function")
        if not (isinstance(fn, dict) and isinstance(fn.get("name"), str)):
            return ("Invalid JSON data: Failed to deserialize the JSON body into the "
                    "target type: tool_choice: data did not match any variant of "
                    "untagged enum ToolChoice at line 1 column 1")
    ctk = body.get("chat_template_kwargs")
    if isinstance(ctk, dict) and "reasoning_effort" in ctk:
        v = ctk["reasoning_effort"]
        if _num(v):
            if not (1 <= float(v) <= 100):
                return "DeepSeek V4.1 " + _MSG_EFFORT + " in chat_template_kwargs"
        elif str(v).strip().lower() not in _TEMPLATE_EFFORT:
            return "DeepSeek V4.1 " + _MSG_EFFORT + " in chat_template_kwargs"
    return None


def _check_responses(body):
    inp = body.get("input")
    if isinstance(inp, dict):
        return _RESP_INPUT
    if not isinstance(inp, (list, str)):
        # 数字 / 布尔 / null：整条 ResponseInput 一个 variant 都匹配不上
        return "input: data did not match any variant of untagged enum ResponseInput at line 1 column 20"
    if isinstance(inp, list):
        has_msg = False
        for it in inp:
            if isinstance(it, str):
                return _RESP_INPUT               # 裸字符串当条目 400
            if not isinstance(it, dict):
                return _RESP_INPUT
            t = str(it.get("type") or "").lower()
            if t in ("input_text", "text", "output_text", "item_reference",
                     "function_call", "reasoning"):
                return _RESP_INPUT               # 这些只能是 content 块，不能当条目
            if t == "function_call_output":
                if isinstance(it.get("output"), (list, dict)):
                    return _RESP_INPUT
                continue
            if t not in ("", "message"):
                return _RESP_INPUT
            role = str(it.get("role") or "").lower()
            if not role:
                return _RESP_INPUT
            if role not in _RESP_ROLES:
                return _RESP_INPUT               # 真上游：unknown variant `tool`
            c = it.get("content")
            if c is None:
                return _RESP_INPUT
            if isinstance(c, str):
                if c == "":
                    return "input: Message content cannot be empty"
                has_msg = True
                continue
            if not isinstance(c, list):
                return _RESP_INPUT
            if not c:
                return "input: Message content parts cannot be empty"
            for p in c:
                if isinstance(p, str):
                    continue
                if not isinstance(p, dict):
                    return _RESP_INPUT
                pt = str(p.get("type") or "").lower()
                if pt not in _TEXT_PART_TYPES:
                    return _RESP_CONTENT         # 图片/文件/音频块一律不匹配
                if not isinstance(p.get("text"), str):
                    return _RESP_INPUT
            has_msg = True
        if not has_msg:
            return "__all__: Input items must contain at least one message"
    elif isinstance(inp, str):
        pass
    # reasoning.effort：serde 认 minimal..high，随后模板层只认 low/high
    r = body.get("reasoning")
    if isinstance(r, dict):
        if "effort" in r:
            v = r["effort"]
            if _num(v):
                return "Bad request."
            s = str(v).strip().lower()
            if s not in _RESP_EFFORT:
                return (f"Invalid JSON data: Failed to deserialize the JSON body into the "
                        f"target type: reasoning.effort: unknown variant `{v}`, expected "
                        f"one of `minimal`, `low`, `medium`, `high` at line 1 column 1")
            if s not in _TEMPLATE_EFFORT:
                return "DeepSeek V4.1 " + _MSG_EFFORT + " in chat_template_kwargs"
        else:
            return "DeepSeek V4.1 " + _MSG_EFFORT + " in chat_template_kwargs"
    eff = body.get("reasoning_effort")
    if eff is not None and isinstance(eff, str):
        s = eff.strip().lower()
        if s not in _TOP_EFFORT and s != "none":
            return "DeepSeek V4.1 " + _MSG_EFFORT + " in chat_template_kwargs"
    tools = body.get("tools")
    if tools is not None:
        if not isinstance(tools, list):
            return _RESP_INPUT
        for t in tools:
            if not isinstance(t, dict):
                return _RESP_INPUT
            typ = t.get("type")                 # 大小写敏感
            if typ == "function":
                if not (isinstance(t.get("name"), str) and t["name"].strip()
                        and isinstance(t.get("parameters"), dict)):
                    return "tools: Function tool must have a function definition"
                continue
            if typ == "namespace":
                inner = t.get("tools")
                ok = (isinstance(t.get("name"), str) and t["name"].strip()
                      and isinstance(inner, list) and inner
                      and all(isinstance(x, dict)
                              and str(x.get("type") or "").lower() == "function"
                              and isinstance(x.get("parameters"), dict) for x in inner))
                if not ok:
                    return "tools: namespace tool must have a tools list"
                continue
            return ("Invalid JSON data: Failed to deserialize the JSON body into the "
                    f"target type: tools[0]: unknown variant `{typ}`, expected one of "
                    "`function`, `web_search_preview`, `code_interpreter`, `mcp`, "
                    "`namespace` at line 1 column 1")
    tc = body.get("tool_choice")
    if tc is not None and not isinstance(tc, str):
        return ("Invalid JSON data: Failed to deserialize the JSON body into the "
                "target type: tool_choice: data did not match any variant of untagged "
                "enum ToolChoice at line 1 column 1")
    return None


def _check_shape(path, body):
    """返回错误文案（模拟真实 400），没问题返回 None。"""
    if not isinstance(body, dict):
        return None
    if path.endswith("/responses"):
        return _check_responses(body)
    return _check_chat(body)


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    # 真实上游（tokenrouter / OpenAI）都会带自己的 request id。网关必须把它丢掉、
    # 换成自己的 X-Request-Id，否则下游会拿到重复头，取第一个就把网关的 rid 弄丢了 ——
    # 而「拿 rid 回来查」正是 /admin/diag 的入口。这里故意带一个，用来验这条规则。
    UPSTREAM_RID = "upstream-rid-must-be-stripped"

    def send_response(self, code, message=None):
        super().send_response(code, message)
        self.send_header("X-Request-Id", self.UPSTREAM_RID)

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

    def _sse(self, obj):
        chunk = ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode()
        self.wfile.write(b"%x\r\n" % len(chunk) + chunk + b"\r\n")
        self.wfile.flush()

    def _stream_responses(self, body, usage):
        """/v1/responses 的流式：照真上游的样子发，
        最后一个 response.completed 事件里带完整成品（网关就是靠它拼回非流式的）。"""
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        rid = "resp_mock"
        self._sse({"type": "response.created", "sequence_number": 0,
                   "response": {"id": rid, "object": "response", "status": "in_progress"}})
        for i in range(3):
            self._sse({"type": "response.output_text.delta", "sequence_number": i + 1,
                       "item_id": "msg_mock", "output_index": 0, "content_index": 0,
                       "delta": f"tok{i}"})
        final = {
            "id": rid, "object": "response", "created_at": int(time.time()),
            "model": body.get("model", "mock-model"), "status": "completed",
            "output": [{"type": "message", "id": "msg_mock", "role": "assistant",
                        "status": "completed",
                        "content": [{"type": "output_text", "text": "tok0tok1tok2",
                                     "annotations": []}]}],
            "usage": {"input_tokens": usage["prompt_tokens"],
                      "output_tokens": usage["completion_tokens"],
                      "total_tokens": usage["total_tokens"],
                      "input_tokens_details": {
                          "cached_tokens": usage["prompt_tokens_details"]["cached_tokens"]}},
        }
        self._sse({"type": "response.completed", "sequence_number": 9, "response": final})
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/stats":
            with LOCK:
                return self._send_json(200, {"stats": STATS})
        if path == "/last":
            with LOCK:
                return self._send_json(200, {"last": LAST})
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
        with LOCK:
            LAST[path] = body       # 校验之前先记下来：被拒的体也要能看到
        if self._reject(key):
            return
        bad = _check_shape(path, body)
        if bad:
            return self._send_json(400, {"error": {"message": bad, "type": "Bad Request",
                                                  "code": 400}})
        bump(key, +1)
        try:
            time.sleep(DELAY)
            model = str(body.get("model") or "")
            usage = USAGE_COLD if "nocache" in model else USAGE
            if "stall" in model:
                # 上游卡死：连响应头都不发，让网关的 socket 读超时生效
                try:
                    time.sleep(STALL)
                except Exception:
                    pass
                self.close_connection = True
                return
            # slow 模型：总耗时 > 网关的读超时，但每片之间只隔 SLOW 秒。
            # 流式能活下来（一直在吐字），非流式必被砍（全程静默）。
            slow = "slow" in model
            # multi 模型：n=2 的两个 choice，用来验证网关按 choice.index 分别聚合。
            multi = "multi" in model
            if path.endswith("/responses") and body.get("stream"):
                return self._stream_responses(body, usage)
            if path.endswith("/chat/completions") and body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                if multi:
                    for i in range(3):
                        chs = [{"index": c, "delta": {"content": f"c{c}tok{i}"}}
                               for c in (0, 1)]
                        chunk = (json.dumps({"id": "mock", "object": "chat.completion.chunk",
                                             "choices": chs}, ensure_ascii=False)
                                 + "\n\n")
                        chunk = ("data: " + chunk).encode()
                        self.wfile.write(b"%x\r\n" % len(chunk) + chunk + b"\r\n")
                        self.wfile.flush()
                        time.sleep(0.02)
                    fin = json.dumps({"id": "mock", "object": "chat.completion.chunk",
                                      "choices": [{"index": 0, "delta": {},
                                                   "finish_reason": "stop"},
                                                  {"index": 1, "delta": {},
                                                   "finish_reason": "length"}]},
                                     ensure_ascii=False)
                    fb = ("data: " + fin + "\n\n").encode()
                    self.wfile.write(b"%x\r\n" % len(fb) + fb + b"\r\n")
                    self.wfile.flush()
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
                n, gap = (5, SLOW) if slow else (3, 0.05)
                for i in range(n):
                    chunk = (f'data: {{"id":"mock","choices":[{{"delta":{{"content":"tok{i}"}}}}]}}\n\n').encode()
                    self.wfile.write(b"%x\r\n" % len(chunk) + chunk + b"\r\n")
                    self.wfile.flush()
                    time.sleep(gap)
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
            if slow:
                # 非流式：真上游就是憋完整个回答才吐第一个字节，这里照做
                time.sleep(SLOW * 5)
            if multi:
                return self._send_json(200, {
                    "id": "chatcmpl-mock", "object": "chat.completion",
                    "created": int(time.time()), "model": body.get("model", "mock-model"),
                    "choices": [
                        {"index": 0, "message": {"role": "assistant",
                                                 "content": f"m0 {key[-4:]}"},
                         "finish_reason": "stop"},
                        {"index": 1, "message": {"role": "assistant",
                                                 "content": f"m1 {key[-4:]}"},
                         "finish_reason": "length"},
                    ],
                    "usage": usage,
                })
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
