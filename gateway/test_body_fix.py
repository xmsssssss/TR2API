#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""验证「请求体归一化」：下游带上来的脏形状不能变成上游 400。

  python gateway/test_body_fix.py

mock 上游按真上游（Rust + serde）的严格度校验，取值全部来自 2026-12 的实测：

  chat  reasoning_effort ............ minimal low medium high xhigh max（整数直接 400）
  chat  chat_template_kwargs.……  .... low high xhigh max（minimal/medium/"50" 400，整数可以）
  chat  reasoning.effort ............ 不校验
  resp  reasoning_effort ............ 同上，宽松（整数、none 都可以）
  resp  reasoning.effort ............ 只有 low high；带 reasoning 却没 effort 也 400
  chat  content 块 .................. 只有 {type:text} / {type:image_url,{url}}
  chat  tool_calls[] ................ id / type 都必填（缺 id 报的正是 messages[i]）
  chat  tools[] ..................... 只有 function；function.parameters 必填
  resp  content 块 .................. 只有文本类，图片/文件一律 ResponseMessageContent 失败
  resp  input 条目 .................. message / function_call_output / 字符串 input
  resp  tools[] ..................... function / namespace；平铺写法，tool_choice 只认字符串

本测试同时断言「网关到底改成了什么」（mock 的 /last 回显最后一个请求体），
所以不是只看状态码。
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
MOCK_PORT = 8801
GW_PORT = 8901              # 三道闸全开
GW_PORT_RETRY = 8905        # 只开兜底重试（形状归一化关掉），验证兜底真能救
GW_PORT_NOFIX = 8903        # 全关：原样透传，脏值照样 400
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys_body.json")
POLICY = os.path.join(TMP, "policy_body.json")
TOKENS = os.path.join(TMP, "tokens_body.json")
REQ = os.path.join(TMP, "requests_body.jsonl")
BAD = os.path.join(TMP, "bad_bodies.jsonl")

PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
MODEL = "mock-model"

IMG = {"url": "https://example.invalid/x.png"}


def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    p = subprocess.Popen([PY] + args, env=e, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL, text=True)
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


def post(port, path, body, timeout=60):
    data = json.dumps(body).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, method="POST",
                                 headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def last(path):
    with OPENER.open(f"http://127.0.0.1:{MOCK_PORT}/last", timeout=5) as r:
        return json.loads(r.read().decode())["last"].get(path) or {}


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-body1111"}]}, f)
    for p in (POLICY, TOKENS, REQ, BAD):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"]}, f)

    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0"})
    base_env = {
        "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}", "KEYS_FILE": KEYS,
        "STATE_FILE": os.path.join(TMP, "state_body.json"), "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ, "KEY_LIMIT": "10",
    }
    start([os.path.join(HERE, "server.py"), str(GW_PORT)],
          {**base_env, "PORT": str(GW_PORT), "DEBUG_BODY": "1",
           "BAD_BODY_FILE": BAD})
    start([os.path.join(HERE, "server.py"), str(GW_PORT_RETRY)],
          {**base_env, "PORT": str(GW_PORT_RETRY), "EFFORT_FIX": "0", "SHAPE_FIX": "0",
           "REQ_FILE": os.path.join(TMP, "requests_body_retry.jsonl"),
           "STATE_FILE": os.path.join(TMP, "state_body_retry.json")})
    start([os.path.join(HERE, "server.py"), str(GW_PORT_NOFIX)],
          {**base_env, "PORT": str(GW_PORT_NOFIX), "EFFORT_FIX": "0", "SHAPE_FIX": "0",
           "SAFE_RETRY": "0",
           "REQ_FILE": os.path.join(TMP, "requests_body_nofix.jsonl"),
           "STATE_FILE": os.path.join(TMP, "state_body_nofix.json")})
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock 未就绪"
    for port in (GW_PORT, GW_PORT_RETRY, GW_PORT_NOFIX):
        assert wait(f"http://127.0.0.1:{port}/health"), f"gateway {port} 未就绪"
    print("[1] 服务就绪")

    fails = []

    def chat(extra=None):
        body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}]}
        body.update(extra or {})
        return body

    def resp(extra=None):
        body = {"model": MODEL, "input": [{"role": "user", "content": "hi"}]}
        body.update(extra or {})
        return body

    # ---------------- chat：reasoning_effort 三个字段
    print("[2] chat reasoning_effort 脏值")
    dirty = ["none", "off", "disabled", "3", "abc", "auto", 50, 200, 0, 1.5, "MAX", "medium"]
    for v in dirty:
        body = chat({"reasoning_effort": v})
        ctrl, _ = post(MOCK_PORT, "/v1/chat/completions", body)
        st, txt = post(GW_PORT, "/v1/chat/completions", body)
        sent = last("/v1/chat/completions").get("reasoning_effort", "<缺>")
        print(f"    reasoning_effort={str(v)!r:<10} 直连={ctrl} 走网关={st} 实发={sent!r}"
              f" {'OK' if st == 200 else 'FAIL ' + txt[:70]}")
        if st != 200:
            fails.append(f"reasoning_effort={v!r} 仍被拒: {st} {txt[:60]}")

    print("[3] chat reasoning_effort 合法值不该被改坏")
    for v in ["low", "high", "xhigh", "max", "medium", "minimal"]:
        st, _ = post(GW_PORT, "/v1/chat/completions", chat({"reasoning_effort": v}))
        sent = last("/v1/chat/completions").get("reasoning_effort")
        ok = st == 200 and sent == v
        print(f"    {v:<9} → {st} 实发={sent!r} {'OK' if ok else 'FAIL'}")
        if not ok:
            fails.append(f"合法值 {v} 被改坏: {st} 实发={sent!r}")

    print("[4] chat chat_template_kwargs.reasoning_effort（只认 low/high/xhigh/max）")
    for v, want in [("medium", "high"), ("minimal", "low"), ("xhigh", "xhigh"),
                    ("max", "max"), (50, "high"), ("high", "high")]:
        body = chat({"chat_template_kwargs": {"reasoning_effort": v}})
        ctrl, _ = post(MOCK_PORT, "/v1/chat/completions", body)
        st, txt = post(GW_PORT, "/v1/chat/completions", body)
        sent = (last("/v1/chat/completions").get("chat_template_kwargs") or {}).get("reasoning_effort")
        good = st == 200 and (want is None or sent == want)
        print(f"    ctk.reasoning_effort={str(v)!r:<9} 直连={ctrl} 网关={st} 实发={sent!r}"
              f" {'OK' if good else 'FAIL ' + txt[:60]}")
        if not good:
            fails.append(f"ctk {v!r}: 网关={st} 实发={sent!r} 期望={want!r}")

    print("[5] chat reasoning.effort 这条路径不校验：原样放过")
    body = chat({"reasoning": {"effort": "max", "summary": "auto"}})
    st, _ = post(GW_PORT, "/v1/chat/completions", body)
    sent = last("/v1/chat/completions").get("reasoning") or {}
    ok = st == 200 and sent.get("effort") == "max" and sent.get("summary") == "auto"
    print(f"    走网关={st} 实发={sent} {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"chat reasoning.effort 被动了: {sent}")

    # ---------------- responses：reasoning.effort 只认 low/high
    print("[6] resp reasoning.effort（只有 low/high 能过：serde 认四档，模板层又只认 low/high）")
    for v, want in [("max", "high"), ("xhigh", "high"), ("medium", "high"),
                    ("minimal", "low"), ("low", "low"), ("high", "high"), (50, "high")]:
        body = resp({"reasoning": {"effort": v}})
        ctrl, _ = post(MOCK_PORT, "/v1/responses", body)
        st, txt = post(GW_PORT, "/v1/responses", body)
        sent = (last("/v1/responses").get("reasoning") or {}).get("effort", "<缺>")
        good = st == 200 and sent == want
        print(f"    reasoning.effort={str(v)!r:<9} 直连={ctrl} 网关={st} 实发={sent!r}"
              f" {'OK' if good else 'FAIL ' + txt[:60]}")
        if not good:
            fails.append(f"resp reasoning.effort {v!r}: 网关={st} 实发={sent!r} 期望={want!r}")

    print("[7] resp reasoning 没给 effort（含空对象 / 只有 summary）：整块删掉才能过")
    for r in ({}, {"summary": "auto"}, {"effort": "none"}):
        body = resp({"reasoning": r})
        ctrl, _ = post(MOCK_PORT, "/v1/responses", body)
        st, txt = post(GW_PORT, "/v1/responses", body)
        sent = last("/v1/responses")
        good = st == 200 and "reasoning" not in sent
        print(f"    reasoning={str(r):<22} 直连={ctrl} 网关={st} "
              f"实发 reasoning={'在' if 'reasoning' in sent else '已删'} "
              f"{'OK' if good else 'FAIL ' + txt[:60]}")
        if not good:
            fails.append(f"resp reasoning={r}: 网关={st} 未删干净")

    print("[8] resp reasoning_effort 宽松：整数 / none 都该原样通过")
    for v in (50, "none", "max", "minimal"):
        body = resp({"reasoning_effort": v})
        st, txt = post(GW_PORT, "/v1/responses", body)
        sent = last("/v1/responses").get("reasoning_effort", "<缺>")
        print(f"    reasoning_effort={str(v)!r:<8} 走网关={st} 实发={sent!r}"
              f" {'OK' if st == 200 else 'FAIL ' + txt[:60]}")
        if st != 200:
            fails.append(f"resp reasoning_effort={v!r}: {st}")

    # ---------------- chat content 块
    print("[9] chat messages[].content 脏形状（上游 MessageContent 只认 text / image_url）")
    chat_cases = {
        "content type=input_text": [{"role": "user", "content": [{"type": "input_text", "text": "hi"}]}],
        "content type=input_image": [{"role": "user", "content": [
            {"type": "input_text", "text": "看图"}, {"type": "input_image", "image_url": "https://e/x.png"}]}],
        "content 裸字符串块": [{"role": "user", "content": ["hi"]}],
        "content 无 type 的块": [{"role": "user", "content": [{"text": "hi"}]}],
        "content 对象": [{"role": "user", "content": {"type": "text", "text": "hi"}}],
        "content 空字符串": [{"role": "user", "content": ""}],
        "content 空数组": [{"role": "user", "content": []}],
        "content null": [{"role": "user", "content": None}],
        "content text 是数字": [{"role": "user", "content": [{"type": "text", "text": 5}]}],
        "role 不认识": [{"role": "boss", "content": "hi"}],
        "role tool 缺 tool_call_id": [{"role": "tool", "content": "结果"}],
        "role function 缺 name": [{"role": "function", "content": "结果"}],
        "content type=input_file": [{"role": "user", "content": [
            {"type": "text", "text": "附件"}, {"type": "input_file", "file_id": "f1"}]}],
    }
    for name, msgs in chat_cases.items():
        body = {"model": MODEL, "messages": msgs}
        ctrl, _ = post(MOCK_PORT, "/v1/chat/completions", body)
        st, txt = post(GW_PORT, "/v1/chat/completions", body)
        print(f"    {name:<32} 直连={ctrl} 走网关={st} {'OK' if st == 200 else 'FAIL ' + txt[:70]}")
        if st != 200:
            fails.append(f"chat {name}: {st} {txt[:60]}")

    print("[10] chat content 里的图片块转成 image_url 保留，而不是整条丢")
    body = {"model": MODEL, "messages": [{"role": "user", "content": [
        {"type": "input_text", "text": "看图"}, {"type": "input_image", "image_url": "https://e/x.png"}]}]}
    post(GW_PORT, "/v1/chat/completions", body)
    sent = (last("/v1/chat/completions").get("messages") or [{}])[0].get("content")
    kinds = [p.get("type") for p in sent or []]
    ok = kinds == ["text", "image_url"]
    print(f"    实发块类型={kinds} {'OK' if ok else 'FAIL 期望 text,image_url'}")
    if not ok:
        fails.append(f"chat 图片块没保住: {kinds}")

    # ---------------- responses input / content
    print("[11] /v1/responses input 脏形状")
    resp_cases = {
        # 就是用户贴的那两个报错
        "content 里带 input_image": {"model": MODEL, "input": [
            {"role": "user", "content": [{"type": "text", "text": "看图"},
                                         {"type": "input_image", "image_url": "https://e/x.png"}]}]},
        "content type=input_file": {"model": MODEL, "input": [
            {"role": "user", "content": [{"type": "input_text", "text": "附件"},
                                         {"type": "input_file", "file_id": "f1"}]}]},
        "reasoning.effort=max": {"model": MODEL, "input": [{"role": "user", "content": "hi"}],
                                 "reasoning": {"effort": "max"}},
        "input 对象": {"model": MODEL, "input": {"role": "user", "content": "hi"}},
        "裸 input_text 条目": {"model": MODEL, "input": [{"type": "input_text", "text": "hi"}]},
        "裸字符串条目": {"model": MODEL, "input": ["hi"]},
        "content 空字符串": {"model": MODEL, "input": [{"role": "user", "content": ""}]},
        "content 空数组": {"model": MODEL, "input": [{"role": "user", "content": []}]},
        "content 缺失": {"model": MODEL, "input": [{"role": "user"}]},
        "content 对象": {"model": MODEL, "input": [
            {"role": "user", "content": {"type": "input_text", "text": "hi"}}]},
        "content text 是数字": {"model": MODEL, "input": [
            {"role": "user", "content": [{"type": "input_text", "text": 5}]}]},
        "item_reference": {"model": MODEL, "input": [
            {"role": "user", "content": "hi"}, {"type": "item_reference", "id": "msg_1"}]},
        "function_call 条目": {"model": MODEL, "input": [
            {"role": "user", "content": "1+1"},
            {"type": "function_call", "call_id": "c1", "name": "add", "arguments": "{}"},
            {"type": "function_call_output", "call_id": "c1", "output": "2"}]},
        "reasoning 条目": {"model": MODEL, "input": [
            {"role": "user", "content": "hi"},
            {"type": "reasoning", "id": "rs_1", "summary": []},
            {"role": "assistant", "content": "yo"}]},
        "function_call_output 数组 output": {"model": MODEL, "input": [
            {"role": "user", "content": "1+1"},
            {"type": "function_call_output", "call_id": "c1",
             "output": [{"type": "input_text", "text": "2"}]}]},
        "role 不认识": {"model": MODEL, "input": [{"type": "message", "role": "tool",
                                                   "content": "hi"}]},
        "message 缺 role": {"model": MODEL, "input": [{"type": "message", "content": "hi"}]},
        "整条没有 message": {"model": MODEL, "input": [
            {"type": "function_call_output", "call_id": "c1", "output": "2"}]},
    }
    for name, body in resp_cases.items():
        ctrl, ctxt = post(MOCK_PORT, "/v1/responses", body)
        st, txt = post(GW_PORT, "/v1/responses", body)
        ok = ctrl == 400 and st == 200
        print(f"    {name:<30} 直连={ctrl} 走网关={st} {'OK' if ok else 'FAIL ' + (txt or ctxt)[:70]}")
        if not ok:
            fails.append(f"resp {name}: 直连={ctrl} 网关={st}")

    print("[12] 本来就合法的形状不该被改动")
    legal_resp = {"model": MODEL, "input": [
        {"type": "message", "role": "user", "content": ["hi"]}]}   # 裸字符串块，上游认
    ctrl, _ = post(MOCK_PORT, "/v1/responses", legal_resp)
    st, _ = post(GW_PORT, "/v1/responses", legal_resp)
    print(f"    responses content 裸字符串块: 直连={ctrl} 走网关={st}")
    if not (ctrl == 200 and st == 200):
        fails.append(f"合法的裸字符串块被改坏: {ctrl}/{st}")

    clean_resp = {"model": MODEL, "input": [
        {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]},
        {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "yo"}]},
        {"role": "user", "content": "再来"}]}
    ctrl, _ = post(MOCK_PORT, "/v1/responses", clean_resp)
    st, txt = post(GW_PORT, "/v1/responses", clean_resp)
    sent = last("/v1/responses")
    # 网关会把非流式请求改成上游流式（stream/stream_options 是传输层的事，
    # 不是「归一化」），所以比干净体之前先把这两个字段摘掉。
    body_wo_transport = {k: v for k, v in sent.items()
                         if k not in ("stream", "stream_options")}
    same = (json.dumps(body_wo_transport, sort_keys=True, ensure_ascii=False)
            == json.dumps(clean_resp, sort_keys=True, ensure_ascii=False))
    via_stream = sent.get("stream") is True
    print(f"    直连={ctrl} 走网关={st} 送到上游的体未改动={'是' if same else '否'} "
          f"改走上游流式={'是' if via_stream else '否'}")
    if not (ctrl == 200 and st == 200 and same and via_stream):
        fails.append(f"干净请求被改坏: {ctrl}/{st} same={same} stream={via_stream} {txt[:60]}")

    # ---------------- chat tool_calls：上游报 messages[i]: missing field `id`
    print("[17] chat assistant.tool_calls 缺 id / 缺 type / function:null")
    tc_cases = {
        "缺 id": {"role": "assistant", "content": None, "tool_calls": [
            {"type": "function", "function": {"name": "f", "arguments": "{}"}}]},
        "缺 type": {"role": "assistant", "content": None, "tool_calls": [
            {"id": "c1", "function": {"name": "f", "arguments": "{}"}}]},
        "id 是数字": {"role": "assistant", "content": None, "tool_calls": [
            {"id": 7, "type": "function", "function": {"name": "f", "arguments": "{}"}}]},
        "function 是 null": {"role": "assistant", "content": None, "tool_calls": [
            {"id": "c1", "type": "function", "function": None}]},
        "type 不是 function": {"role": "assistant", "content": None, "tool_calls": [
            {"id": "c1", "type": "web_search", "function": {"name": "f", "arguments": "{}"}}]},
        "平铺 name/arguments": {"role": "assistant", "content": None, "tool_calls": [
            {"id": "c1", "type": "function", "name": "f", "arguments": "{}"}]},
    }
    for name, m in tc_cases.items():
        body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}, m]}
        ctrl, ctxt = post(MOCK_PORT, "/v1/chat/completions", body)
        st, txt = post(GW_PORT, "/v1/chat/completions", body)
        sent = (last("/v1/chat/completions").get("messages") or [{}, {}])[1]
        tcs = sent.get("tool_calls") or []
        okid = all(isinstance(t.get("id"), str) and t["id"] and t.get("type") == "function"
                   and isinstance(t.get("function"), dict) for t in tcs)
        ok = ctrl == 400 and st == 200 and okid
        print(f"    {name:<18} 直连={ctrl} 走网关={st} 实发 {len(tcs)} 个调用"
              f" {'OK' if ok else 'FAIL ' + (txt or ctxt)[:70]}")
        if not ok:
            fails.append(f"tool_calls {name}: 直连={ctrl} 网关={st} 实发={tcs}")

    print("[18] 缺 id 时优先复用后面 tool 消息的 tool_call_id，保持调用/结果配对")
    body = {"model": MODEL, "messages": [
        {"role": "user", "content": "几点"},
        {"role": "assistant", "content": None, "tool_calls": [
            {"type": "function", "function": {"name": "get_time", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "call_realtime", "content": "12:00"}]}
    ctrl, _ = post(MOCK_PORT, "/v1/chat/completions", body)
    st, txt = post(GW_PORT, "/v1/chat/completions", body)
    sent = (last("/v1/chat/completions").get("messages") or [{}, {}, {}])[1]
    tid = ((sent.get("tool_calls") or [{}])[0]).get("id")
    ok = ctrl == 400 and st == 200 and tid == "call_realtime"
    print(f"    直连={ctrl} 走网关={st} 补的 id={tid!r} {'OK' if ok else 'FAIL ' + txt[:70]}")
    if not ok:
        fails.append(f"tool_call id 没跟 tool 消息配对: {tid!r}")

    # ---------------- tools：上游只认 function，别的不认
    print("[19] chat tools：非 function 类型丢弃，function 缺 parameters 补空 schema")
    tool_cases = {
        "tool_search": [{"type": "tool_search"}],
        "function + tool_search": [{"type": "function",
                                    "function": {"name": "g",
                                                 "parameters": {"type": "object",
                                                                "properties": {}}}},
                                   {"type": "tool_search"}],
        "function 缺 parameters": [{"type": "function", "function": {"name": "g"}}],
        "平铺 function": [{"type": "function", "name": "g",
                           "parameters": {"type": "object", "properties": {}}}],
        "type 大写 FUNCTION": [{"type": "FUNCTION",
                                "function": {"name": "g",
                                             "parameters": {"type": "object",
                                                            "properties": {}}}}],
    }
    for name, tools in tool_cases.items():
        body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}],
                "tools": tools}
        ctrl, ctxt = post(MOCK_PORT, "/v1/chat/completions", body)
        st, txt = post(GW_PORT, "/v1/chat/completions", body)
        sent = last("/v1/chat/completions").get("tools") or []
        okfn = all(t.get("type") == "function"
                   and isinstance((t.get("function") or {}).get("parameters"), dict)
                   for t in sent)
        ok = ctrl == 400 and st == 200 and okfn
        print(f"    {name:<22} 直连={ctrl} 走网关={st} 实发 {len(sent)} 个工具"
              f" {'OK' if ok else 'FAIL ' + (txt or ctxt)[:70]}")
        if not ok:
            fails.append(f"chat tools {name}: 直连={ctrl} 网关={st} 实发={sent}")

    print("[20] chat tool_choice 平铺写法→嵌套，指向被丢的工具→auto")
    body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function", "function": {"name": "g",
                                                        "parameters": {"type": "object",
                                                                       "properties": {}}}}],
            "tool_choice": {"type": "function", "name": "g"}}
    ctrl, _ = post(MOCK_PORT, "/v1/chat/completions", body)
    st, txt = post(GW_PORT, "/v1/chat/completions", body)
    sent = last("/v1/chat/completions").get("tool_choice")
    ok = ctrl == 400 and st == 200 and sent == {"type": "function", "function": {"name": "g"}}
    print(f"    平铺 choice: 直连={ctrl} 走网关={st} 实发={sent} {'OK' if ok else 'FAIL ' + txt[:60]}")
    if not ok:
        fails.append(f"chat tool_choice 没转成嵌套: {sent}")
    body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "tool_search"}],
            "tool_choice": {"type": "function", "function": {"name": "g"}}}
    st, txt = post(GW_PORT, "/v1/chat/completions", body)
    sent = last("/v1/chat/completions")
    ok = st == 200 and "tool_choice" not in sent
    print(f"    choice 指向被丢的工具: 走网关={st} tool_choice={'已删' if 'tool_choice' not in sent else '还在'}"
          f" {'OK' if ok else 'FAIL ' + txt[:60]}")
    if not ok:
        fails.append(f"chat tool_choice 没清掉: {sent.get('tool_choice')}")

    print("[21] /v1/responses tools：只留 function/namespace，嵌套摊平，tool_choice 对象→auto")
    rtool_cases = {
        "tool_search": {"tools": [{"type": "tool_search"}]},
        "web_search_preview": {"tools": [{"type": "web_search_preview"}]},
        "嵌套 function": {"tools": [{"type": "function",
                                     "function": {"name": "g",
                                                  "parameters": {"type": "object",
                                                                 "properties": {}}}}]},
        "function 缺 parameters": {"tools": [{"type": "function", "name": "g"}]},
        "namespace 套嵌套 function": {"tools": [
            {"type": "namespace", "name": "ns",
             "tools": [{"type": "function",
                        "function": {"name": "g",
                                     "parameters": {"type": "object", "properties": {}}}}]}]},
        "tool_choice 对象": {"tools": [{"type": "function", "name": "g",
                                        "parameters": {"type": "object", "properties": {}}}],
                             "tool_choice": {"type": "function", "name": "g"}},
    }
    for name, extra in rtool_cases.items():
        body = {"model": MODEL, "input": [{"role": "user", "content": "hi"}]}
        body.update(extra)
        ctrl, ctxt = post(MOCK_PORT, "/v1/responses", body)
        st, txt = post(GW_PORT, "/v1/responses", body)
        sent = last("/v1/responses")
        tools = sent.get("tools") or []
        okfn = all(t.get("type") in ("function", "namespace")
                   and isinstance(t.get("name"), str)
                   and (t["type"] == "namespace"
                        or isinstance(t.get("parameters"), dict)) for t in tools)
        okchoice = not isinstance(sent.get("tool_choice"), dict)
        ok = ctrl == 400 and st == 200 and okfn and okchoice
        print(f"    {name:<24} 直连={ctrl} 走网关={st} 实发 {len(tools)} 个工具"
              f" {'OK' if ok else 'FAIL ' + (txt or ctxt)[:70]}")
        if not ok:
            fails.append(f"resp tools {name}: 直连={ctrl} 网关={st} 实发={tools}")

    # ---------------- 兜底重试独立生效
    print("[13] 只开 SAFE_RETRY（形状归一化关掉）：兜底重试自己也能救")
    body = {"model": MODEL, "input": [
        {"role": "user", "content": [{"type": "input_text", "text": "看图"},
                                     {"type": "input_image", "image_url": "https://e/x.png"}]}]}
    ctrl, _ = post(MOCK_PORT, "/v1/responses", body)
    st, txt = post(GW_PORT_RETRY, "/v1/responses", body)
    sent = last("/v1/responses")
    flat = json.dumps(sent, ensure_ascii=False)
    good = ctrl == 400 and st == 200 and "input_image" not in flat
    print(f"    直连={ctrl} 走网关={st} 实发体已扁平化={'是' if 'input_image' not in flat else '否'}"
          f" {'OK' if good else 'FAIL ' + txt[:70]}")
    if not good:
        fails.append(f"兜底重试没生效: 直连={ctrl} 网关={st}")

    # ---------------- 本地预校验：形状归一化覆盖不到的东西，直接压平，别等上游 400
    print("[15] 本地预校验（归一化覆盖不到的写法）")
    pre_cases = {
        "input 是数字": {"model": MODEL, "input": 42},
        "input 是布尔": {"model": MODEL, "input": True},
        "input 是 null": {"model": MODEL, "input": None},
        "input 条目里混了个数字": {"model": MODEL, "input": [
            {"role": "user", "content": "hi"}, 7]},
        "content 块是纯数字": {"model": MODEL, "input": [
            {"role": "user", "content": [1, 2]}]},
    }
    for name, body in pre_cases.items():
        ctrl, _ = post(MOCK_PORT, "/v1/responses", body)
        st, txt = post(GW_PORT, "/v1/responses", body)
        ok = ctrl == 400 and st == 200
        print(f"    {name:<26} 直连={ctrl} 走网关={st} {'OK' if ok else 'FAIL ' + txt[:70]}")
        if not ok:
            fails.append(f"预校验 {name}: 直连={ctrl} 网关={st}")

    # ---------------- DEBUG_BODY=1 时坏体要落盘，方便照着 column 找条目
    print("[16] DEBUG_BODY=1：预校验不过的体落一份")
    # input 空数组归一化救不了（上游要求至少一条 message，压平才有意义）
    dump_body = {"model": MODEL, "input": []}
    ctrl, _ = post(MOCK_PORT, "/v1/responses", dump_body)
    st, txt = post(GW_PORT, "/v1/responses", dump_body)
    print(f"    input=[] 直连={ctrl} 走网关={st} {'OK' if ctrl == 400 and st == 200 else 'FAIL ' + txt[:60]}")
    if not (ctrl == 400 and st == 200):
        fails.append(f"input=[] 没被兜住: 直连={ctrl} 网关={st}")
    dumped = 0
    if os.path.exists(BAD):
        with open(BAD, encoding="utf-8") as f:
            rows = [json.loads(x) for x in f if x.strip()]
        dumped = len(rows)
        print(f"    {os.path.basename(BAD)} 里有 {dumped} 条，最后一条 problem="
              f"{rows[-1].get('problem') if rows else '-'!r}")
    else:
        print(f"    {os.path.basename(BAD)} 不存在 FAIL")
    if dumped < 1:
        fails.append("坏体没落盘（DEBUG_BODY=1 没生效）")

    # ---------------- 全关：原样透传，脏值照样 400
    print("[14] 三道闸全关：原样透传")
    for name, path, body in [
        ("chat reasoning_effort=none", "/v1/chat/completions", chat({"reasoning_effort": "none"})),
        ("resp input_image 块", "/v1/responses", {"model": MODEL, "input": [
            {"role": "user", "content": [{"type": "input_image", "image_url": "https://e/x.png"}]}]}),
        ("resp reasoning.effort=max", "/v1/responses", resp({"reasoning": {"effort": "max"}})),
        ("chat tool_calls 缺 id", "/v1/chat/completions", {"model": MODEL, "messages": [
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": None, "tool_calls": [
                {"type": "function", "function": {"name": "f", "arguments": "{}"}}]}]}),
        ("resp tools tool_search", "/v1/responses", {"model": MODEL,
                                                     "input": [{"role": "user", "content": "hi"}],
                                                     "tools": [{"type": "tool_search"}]}),
    ]:
        st, _ = post(GW_PORT_NOFIX, path, body)
        print(f"    {name:<30} → {st}（应 400）")
        if st != 400:
            fails.append(f"开关没生效，{name} 仍是 {st}")

    print("\n==== 结论：", "全部通过" if not fails else "失败 " + "; ".join(fails), "====")
    return 0 if not fails else 1


if __name__ == "__main__":
    rc = 1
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