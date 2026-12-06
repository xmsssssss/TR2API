#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""流式收尾兜底测试：上游不发 finish_reason / 中途断气时，下游还能不能正常收流。

下游报的那条
    Stream ended without finish_reason
不是 http 层报错，是严格客户端（pi / opencode 的 openai-completions 那类，
supportsFinishReason 默认 true）在「流已经结束，但整条流里没有一条
finish_reason 非 null 的 chunk」时自己抛的，整次请求直接判失败 ——
哪怕内容其实已经收全了。

而部分聚合上游 / vLLM 派生渠道就是不发这一条（最后一帧是
"finish_reason":null，然后直接 data: [DONE]）。gateway 纯透传的话，
下游就只能自己炸。这里测的是我们替它兜住：

  1. 上游正常带 finish_reason      → 原样透传，一个字节都不多补
  2. 上游不发 finish_reason 但发 [DONE] → 补 stop，且必须排在 [DONE] **前面**
  3. 上游连 [DONE] 都没发（分块正常结束）→ 补 stop + [DONE]
  4. 上游中途断 TCP（chunked 没收尾）  → 补 length + [DONE]，chunked 也要正常收
  5. 半截 tool_calls 被打断          → 补 length（不能装成 stop，否则下游会拿
                                        半截参数去执行）
  6. 上游 200 但一条 data 都没有      → 补 stop + [DONE]，流是合法结束的
  7. [DONE] 之后上游又吐了一条       → [DONE] 被挪到最后，补帧不丢
  8. /v1/responses 事件流            → 不塞 chat.completion.chunk（形状不对），
                                        只保证 chunked 正常收
  9. STREAM_FINISH_FIX=0             → 回到纯透传（留个开关，出问题能退）
 10. 落盘：requests.jsonl 的 finish 字段 + /admin/diag/stats 的 stream_padded
"""
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
UP_PORT = 8799
GW_PORT = 8871
GW2_PORT = 8872          # STREAM_FINISH_FIX=0 的那个
TMP = os.path.join(HERE, "_test_stream_finish")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
BAD = os.path.join(TMP, "bad_bodies.jsonl")
ADMIN = "finish-test-token"

PROCS = []
SRVRS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
fails = []


def chunk(payload):
    return 'data: ' + payload


# 三种上游骨架：正常带 finish / 不带 finish / 事件流
D1 = ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
      '"model":"up-model","choices":[{"index":0,"delta":{"role":"assistant",'
      '"content":""},"finish_reason":null}]}')
D2 = ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
      '"model":"up-model","choices":[{"index":0,"delta":{"content":"hello "},'
      '"finish_reason":null}]}')
D3 = ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
      '"model":"up-model","choices":[{"index":0,"delta":{"content":"world"},'
      '"finish_reason":null}]}')
FIN = ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
       '"model":"up-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}')
USE = ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
       '"model":"up-model","choices":[],"usage":{"prompt_tokens":30,'
       '"completion_tokens":12,"total_tokens":42}}')
TOOL_HEAD = json.dumps({
    "id": "up-1", "object": "chat.completion.chunk", "created": 1700000000,
    "model": "up-model",
    "choices": [{"index": 0,
                 "delta": {"tool_calls": [{
                     "index": 0, "id": "call_x", "type": "function",
                     "function": {"name": "write_file",
                                  "arguments": '{"path":"a.txt","content":"AAAA'}}]},
                 "finish_reason": None}]})
TOOL_COMPLETE = json.dumps({
    "id": "up-1", "object": "chat.completion.chunk", "created": 1700000000,
    "model": "up-model",
    "choices": [{"index": 0,
                 "delta": {"tool_calls": [{
                     "index": 0, "id": "call_x", "type": "function",
                     "function": {"name": "read_file",
                                  "arguments": '{"path":"a.txt"}'}}]},
                 "finish_reason": None}]})
USE_MAXED = ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
             '"model":"up-model","choices":[],"usage":{"prompt_tokens":5,'
             '"completion_tokens":32,"total_tokens":37}}')


def CH(idx, delta_json):
    return ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
            f'"model":"up-model","choices":[{{"index":{idx},"delta":{delta_json},'
            '"finish_reason":null}]}')


# 故意的坏帧：content 里是真实换行（没转成 \\n），一条 data 行被切成三行，
# 中间那句恰好是 [DONE] —— 这就是「正文里出现终止符」的真实成因。
BAD_MULTI = ('{"id":"up-1","object":"chat.completion.chunk","created":1700000000,'
             '"model":"up-model","choices":[{"index":0,"delta":{"content":"第一行'
             '\n[DONE]\n第三行"},"finish_reason":null}]}')
T1 = 'response.output_text.delta'
RESP_START = ('{"type":"response.created","response":{"id":"resp_1","object":'
              '"response","status":"in_progress","output":[]}}')
RESP_DELTA = ('{"type":"response.output_text.delta","item_id":"it_1","delta":"hi",'
              '"output_index":0,"content_index":0,"sequence_number":1}')
RESP_DONE = ('{"type":"response.completed","response":{"id":"resp_1","object":'
             '"response","status":"completed","output":[],"usage":'
             '{"input_tokens":5,"output_tokens":2,"total_tokens":7}}}')


class UpSrv(threading.Thread):
    """坏上游：按请求体里的 model 字段决定怎么吐。"""
    daemon = True

    def __init__(self, port):
        super().__init__()
        self.srv = socket.socket()
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("127.0.0.1", port))
        self.srv.listen(32)
        self.seen = []

    def run(self):
        while True:
            try:
                c, _ = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self.handle, args=(c,), daemon=True).start()

    def handle(self, c):
        try:
            buf = b""
            while b"\r\n\r\n" not in buf:
                d = c.recv(65536)
                if not d:
                    return
                buf += d
            head, _, rest = buf.partition(b"\r\n\r\n")
            clen = 0
            for ln in head.split(b"\r\n"):
                if ln.lower().startswith(b"content-length:"):
                    clen = int(ln.split(b":")[1])
            while len(rest) < clen:
                d = c.recv(65536)
                if not d:
                    break
                rest += d
            try:
                model = str(json.loads(rest.decode("utf-8", "replace")).get("model") or "")
            except Exception:
                model = ""
            self.seen.append(model)
            path = head.split(b"\r\n")[0].decode("utf-8", "replace")
            c.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                      b"Transfer-Encoding: chunked\r\nCache-Control: no-cache\r\n\r\n")

            def emit(s):
                b = (s + "\n\n").encode()
                c.sendall(b"%x\r\n" % len(b) + b + b"\r\n")

            def close_ok():
                c.sendall(b"0\r\n\r\n")

            if model == "m-good":
                for d in (D1, D2, D3, FIN):
                    emit(chunk(d))
                emit(chunk(USE))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-nofin":
                for d in (D1, D2, D3):
                    emit(chunk(d))
                emit(chunk(USE))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-eof":
                for d in (D1, D2, D3):
                    emit(chunk(d))
                emit(chunk(USE))
                close_ok()                     # 分块正常结束，就是没 [DONE]
            elif model == "m-cut":
                for d in (D1, D2, D3):
                    emit(chunk(d))
                time.sleep(0.08)               # 让数据真的落到网络上，再断
                c.close()                      # chunked 没收尾就断：IncompleteRead
                return
            elif model == "m-cut-tool":
                emit(chunk(TOOL_HEAD))
                time.sleep(0.08)
                c.close()
                return
            elif model == "m-empty":
                close_ok()                     # 200 + 空流
            elif model == "m-n2":
                # n=2：两个 choice 各吐一条，都不给 finish_reason
                emit(chunk(CH(0, '{"content":"A"}')))
                emit(chunk(CH(1, '{"content":"B"}')))
                emit(chunk(USE))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-tool-ok":
                # 工具调用参数是完整 JSON，只是上游没给 finish_reason
                emit(chunk(TOOL_COMPLETE))
                emit(chunk(USE))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-tool-bad":
                # 流是正常结束的，但工具参数拼不成完整 JSON（上游自己吐崩了）
                emit(chunk(TOOL_HEAD))
                emit(chunk(USE))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-max":
                # completion_tokens 正好顶到请求里的 max_tokens，上游却不说是 length
                emit(chunk(CH(0, '{"content":"x"}')))
                emit(chunk(USE_MAXED))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-done-then-more":
                for d in (D1, D2):
                    emit(chunk(d))
                emit("data: [DONE]")
                emit(chunk(USE))               # [DONE] 之后还在吐
                close_ok()
            elif model == "m-content-done":
                # 正文里恰好就是 "[DONE]"（正常 JSON，转义正确），不是终止符
                emit(chunk(CH(0, '{"content":"[DONE]"}')))
                emit(chunk(CH(0, '{"content":"after"}')))
                emit(chunk(USE))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-bare-done":
                # 上游发了未转义的换行，把一条 data 行切成三行，中间那句恰好是 [DONE]。
                # 我们那边如果原样透传，下游用宽松判定就会当流结束（正文腰斩）。
                emit("data: " + BAD_MULTI)
                emit(chunk(D3))
                emit("data: [DONE]")
                close_ok()
            elif model == "m-responses":
                for e in (RESP_START, RESP_DELTA, RESP_DONE):
                    emit(chunk(e))
                emit("event: response.completed")
                close_ok()
            else:
                close_ok()
            c.close()
        except Exception:
            try:
                c.close()
            except Exception:
                pass


# ------------------------------------------------------------------ 客户端
def sse_events(raw):
    """按 SSE 事件切（空行分隔），只取 data: 载荷。"""
    out = []
    for blk in raw.split(b"\n\n"):
        blk = blk.strip()
        if not blk:
            continue
        datas, evname = [], ""
        for ln in blk.split(b"\n"):
            s = ln.strip()
            if s.startswith(b"event:"):
                evname = s[6:].strip().decode("utf-8", "replace")
            elif s.startswith(b"data:"):
                datas.append(s[5:].strip())
        if datas:
            out.append((evname, b"".join(datas)))
    return out


def strict_client(raw):
    """模拟 pi / opencode 那种严格客户端：看到 [DONE] 就收工。

    返回 (finish_reason 或 None, done_index 或 None, 事件列表)。
    finish_reason 只在 [DONE] 之前扫 —— 补帧排在 [DONE] 后面就等于没补。
    """
    ev = sse_events(raw)
    done_at, fr = None, None
    for i, (_evname, d) in enumerate(ev):
        if d == b"[DONE]":
            done_at = i
            break                       # 严格客户端到此为止
        try:
            j = json.loads(d.decode("utf-8", "replace"))
        except Exception:
            continue
        for ch in (j.get("choices") or []):
            if isinstance(ch, dict) and ch.get("finish_reason"):
                fr = ch["finish_reason"]
    return fr, done_at, ev


def chat(port, model, what="stream", timeout=40, extra=None):
    body = {"model": model, "stream": True,
            "messages": [{"role": "user", "content": "hi"}]}
    if what == "responses":
        body = {"model": model, "stream": True, "input": "hi"}
    if extra:
        body.update(extra)
    path = "/v1/responses" if what == "responses" else "/v1/chat/completions"
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json",
                 "Authorization": "Bearer " + ADMIN})
    raw, err = b"", ""
    try:
        r = OPENER.open(req, timeout=timeout)
        while True:
            d = r.read(4096)
            if not d:
                break
            raw += d
    except urllib.error.HTTPError as e:
        err = f"HTTP {e.code}"
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
    return raw, err


def wait(url, timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        try:
            OPENER.open(url, timeout=2).read()
            return True
        except urllib.error.HTTPError:
            return True
        except Exception:
            time.sleep(0.3)
    return False


def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    e["no_proxy"] = "127.0.0.1,localhost"
    for k in ("http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"):
        e.pop(k, None)
    p = subprocess.Popen([PY] + args, env=e, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL)
    PROCS.append(p)
    return p


def gw_env(port, fix="1"):
    return {"PORT": str(port), "UPSTREAM": f"http://127.0.0.1:{UP_PORT}",
            "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
            "TOKENS_FILE": TOKENS, "REQ_FILE": REQ, "BAD_BODY_FILE": BAD,
            "ADMIN_TOKEN": ADMIN, "KEY_LIMIT": "10", "COOLDOWN": "86400",
            "HEALTH_WARMUP": "999", "PROXY": "", "PROXY_FILE": os.path.join(TMP, "proxy.json"),
            "STREAM_FINISH_FIX": fix, "STREAM_FINISH_ON_CUT": "length",
            "UPSTREAM_KEEPALIVE": "0"}


def check(tag, cond, detail):
    print(f"  {tag} {detail} -> {'OK' if cond else 'FAIL'}")
    if not cond:
        fails.append(f"{tag} {detail}")


def is_ours(port):
    """确认这个端口上跑的是我们的 gateway —— 光看 /health 返回 200 不够，
    8898 上就坐着别的服务（对什么路径都回 404），撞端口会一路假失败。"""
    try:
        r = OPENER.open(f"http://127.0.0.1:{port}/health", timeout=5)
        j = json.loads(r.read().decode("utf-8", "replace"))
        return "keys_file" in j or "pool" in j
    except Exception:
        return False


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-finish-1"}, {"api_key": "sk-finish-2"}]}, f)
    for p in (STATE, POLICY, TOKENS, REQ, BAD):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0,
                   "cache_mode": "pass"}, f)
    with open(TOKENS, "w", encoding="utf-8") as f:
        json.dump({"tokens": [ADMIN]}, f)

    up = UpSrv(UP_PORT)
    up.start()
    SRVRS.append(up)
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], gw_env(GW_PORT, "1"))
    start([os.path.join(HERE, "server.py"), str(GW2_PORT)], gw_env(GW2_PORT, "0"))
    if not (wait(f"http://127.0.0.1:{GW_PORT}/health") and is_ours(GW_PORT)
            and wait(f"http://127.0.0.1:{GW2_PORT}/health") and is_ours(GW2_PORT)):
        print(f"!! gateway 没起来（{GW_PORT}/{GW2_PORT} 被别的进程占了？"
              f"对 /health 回 200 但不是我们的服务）")
        return 1
    print("[0] ready（兜底开 / 兜底关 两个实例）")

    # ---- 1. 上游自己给了 finish_reason：一个字节都不该多 ----
    raw, err = chat(GW_PORT, "m-good")
    fr, done_at, ev = strict_client(raw)
    body_msgs = b"".join(d for _e, d in ev)
    ok = (not err and fr == "stop" and done_at is not None
          and b"chatcmpl-gw" not in body_msgs)     # 没我们造的帧
    check("[1]", ok, f"上游自带 finish=stop 时零改动: fr={fr} done_at={done_at} "
                     f"err={err or '-'} events={len(ev)}")

    # ---- 2. 上游不发 finish_reason，但发 [DONE]（vllm-mlx 那种）----
    raw, err = chat(GW_PORT, "m-nofin")
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr == "stop" and done_at is not None
    check("[2]", ok, f"无 finish_reason 补 stop 且排在 [DONE] 前: fr={fr} "
                     f"done_at={done_at} events={len(ev)} err={err or '-'}")

    # ---- 3. 上游连 [DONE] 都没发（分块正常结束）----
    raw, err = chat(GW_PORT, "m-eof")
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr == "stop" and done_at is not None
    check("[3]", ok, f"缺 [DONE] 也补: fr={fr} done_at={done_at} err={err or '-'}")

    # ---- 4. 上游中途断 TCP：chunked 没收到 0 长度块 ----
    raw, err = chat(GW_PORT, "m-cut")
    fr, done_at, ev = strict_client(raw)
    # 断流不能报 length 之外的 reason，也不能让下游读到 IncompleteRead
    ok = (not err and fr == "length" and done_at is not None
          and b"IncompleteRead" not in raw)
    check("[4]", ok, f"断流补 length 且 chunked 正常收: fr={fr} done_at={done_at} "
                     f"err={err or '-'} bytes={len(raw)}")

    # ---- 5. 半截 tool_calls 被打断：必须 length，不能骗下游说 stop ----
    raw, err = chat(GW_PORT, "m-cut-tool")
    fr, done_at, ev = strict_client(raw)
    args = ""
    for _e, d in ev:
        if d == b"[DONE]":
            break
        try:
            j = json.loads(d.decode("utf-8", "replace"))
        except Exception:
            continue
        for ch in (j.get("choices") or []):
            for tc in ((ch.get("delta") or {}).get("tool_calls") or []):
                args += (tc.get("function") or {}).get("arguments") or ""
    ok = not err and fr == "length"
    check("[5]", ok, f"半截 tool_calls 用 length 不用 stop: fr={fr} "
                     f"args={args[:24]!r}")

    # ---- 5a. n>1：每个 choice 都得有自己的 finish_reason，只补 index 0 = 另一个残缺 ----
    raw, err = chat(GW_PORT, "m-n2")
    per_idx = {}
    for _e, d in sse_events(raw):
        if d == b"[DONE]":
            break
        try:
            j = json.loads(d.decode("utf-8", "replace"))
        except Exception:
            continue
        for ch in (j.get("choices") or []):
            if ch.get("finish_reason"):
                per_idx[ch.get("index")] = ch["finish_reason"]
    ok = not err and sorted(per_idx) == [0, 1] and set(per_idx.values()) == {"stop"}
    check("[5a]", ok, f"n=2 每个 choice 都补到: {per_idx}")

    # ---- 5b. 工具调用参数完整、只是上游没给 reason：补 tool_calls，补 stop 会让
    #          按 finish_reason 分流的 client 把这次工具调用整个跳过 ----
    raw, err = chat(GW_PORT, "m-tool-ok")
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr == "tool_calls"
    check("[5b]", ok, f"tool_calls 完整 → 补 tool_calls 不补 stop: fr={fr}")

    # ---- 5c. completion_tokens 顶到请求里的 max_tokens：这是在长度上限被砍断的，
    #          补 stop 会让下游把半截回答当完整结论 ----
    raw, err = chat(GW_PORT, "m-max", extra={"max_tokens": 32})
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr == "length"
    check("[5c]", ok, f"顶到 max_tokens → 补 length 不补 stop: fr={fr}")

    # ---- 5d. 流正常结束、但工具参数是半截 JSON：补 length，不能补 tool_calls，
    #          否则下游拿 '{"path":"a.txt","content":"AAAA' 去写文件 ----
    raw, err = chat(GW_PORT, "m-tool-bad")
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr == "length"
    check("[5d]", ok, f"参数半截 → 补 length 不补 tool_calls: fr={fr}")

    # ---- 6. 上游 200 但空流 ----
    raw, err = chat(GW_PORT, "m-empty")
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr == "stop" and done_at is not None
    check("[6]", ok, f"空流也收成合法结束: fr={fr} done_at={done_at} err={err or '-'}")

    # ---- 7. [DONE] 之后上游又吐了一条：补帧不能丢 ----
    raw, err = chat(GW_PORT, "m-done-then-more")
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr == "stop" and done_at == len(ev) - 1
    check("[7]", ok, f"[DONE] 挪到最后: fr={fr} done_at={done_at}/{len(ev)} "
                     f"err={err or '-'}")

    # ---- 8. /v1/responses 事件流：不能塞 chat.completion.chunk ----
    raw, err = chat(GW_PORT, "m-responses", "responses")
    ok = (not err and b"chat.completion.chunk" not in raw
          and b"response.completed" in raw)
    check("[8]", ok, f"responses 流不被塞 chat 帧: bytes={len(raw)} "
                     f"has_completed={b'response.completed' in raw} err={err or '-'}")

    # ---- 8a. 正文里恰好就是 "[DONE]"（正常 JSON）：它只是内容，不能当终止符 ----
    raw, err = chat(GW_PORT, "m-content-done")
    fr, done_at, ev = strict_client(raw)
    texts = []
    for _e, d in ev:
        if d == b"[DONE]":
            break
        try:
            j = json.loads(d.decode("utf-8", "replace"))
        except Exception:
            continue
        for ch in (j.get("choices") or []):
            c = (ch.get("delta") or {}).get("content")
            if c:
                texts.append(c)
    ok = not err and texts == ["[DONE]", "after"] and fr == "stop"
    check("[8a]", ok, f"正文里的 [DONE] 原样到达、流没提前断: {texts} fr={fr}")

    # ---- 8b. 上游发裸 [DONE]（真实换行把一条 data 行切碎）：不能透传给下游。
    #          下游若用宽松判定（去掉 data: 前缀再比 "[DONE]"），这一行会让正文腰斩 ----
    raw, err = chat(GW_PORT, "m-bare-done")
    fr, done_at, ev = strict_client(raw)
    bare = [ln for ln in raw.split(b"\n") if ln.strip() == b"[DONE]"]
    ok = not err and not bare and fr == "stop" and done_at is not None
    check("[8b]", ok, f"裸 [DONE] 行不透传: bare={len(bare)} fr={fr} "
                     f"events={len(ev)} err={err or '-'}")

    # ---- 9. 开关关掉：回到纯透传 ----
    raw, err = chat(GW2_PORT, "m-nofin")
    fr, done_at, ev = strict_client(raw)
    ok = not err and fr is None and b"chatcmpl-gw" not in raw
    check("[9]", ok, f"STREAM_FINISH_FIX=0 纯透传: fr={fr} "
                     f"padded={b'chatcmpl-gw' in raw} err={err or '-'}")

    # ---- 10. 落盘：finish 字段 + diag 的 stream_padded ----
    recs = []
    if os.path.exists(REQ):
        with open(REQ, encoding="utf-8") as f:
            for ln in f:
                ln = ln.strip()
                if ln:
                    try:
                        recs.append(json.loads(ln))
                    except Exception:
                        pass
    row = next((r for r in recs if r.get("model") == "m-nofin"
                and r.get("finish")), None)
    padded_rows = [r for r in recs if r.get("finish")]
    cut_row = next((r for r in recs if r.get("model") == "m-cut"), None)
    ok = (row is not None and "finish=stop" in row["finish"]
          and cut_row is not None and "cut" in str(cut_row.get("finish"))
          and len(padded_rows) >= 4)
    check("[10]", ok, f"requests.jsonl: m-nofin.finish={row and row.get('finish')!r} "
                      f"m-cut.finish={cut_row and cut_row.get('finish')!r} "
                      f"padded={len(padded_rows)}")

    st, j = get_json(GW_PORT, "/admin/diag/stats?window=1h&scope=all")
    sp = (j.get("totals") or {}).get("stream_padded")
    ok = st == 200 and isinstance(sp, int) and sp >= 4
    check("[11]", ok, f"diag stats stream_padded={sp}（下游本来会炸的那批）")

    print()
    if fails:
        print("==== failures ====")
        for f in fails:
            print("  -", f)
    print("\n==== verdict:", "PASS" if not fails else f"{len(fails)} FAILED", "====")
    return 0 if not fails else 1


def get_json(port, path, timeout=30):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                 headers={"Authorization": "Bearer " + ADMIN})
    try:
        r = OPENER.open(req, timeout=timeout)
        return r.status, json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode("utf-8"))
        except Exception:
            return e.code, {}
    except Exception as e:
        return 0, {"err": str(e)}


if __name__ == "__main__":
    try:
        rc = main()
    finally:
        for p in PROCS:
            try:
                p.kill()
            except Exception:
                pass
        for p in PROCS:
            try:
                p.wait(timeout=5)
            except Exception:
                pass
    sys.exit(rc)