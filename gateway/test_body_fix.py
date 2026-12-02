#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""验证「请求体归一化」：下游带上来的脏形状不能变成上游 400。

  python gateway/test_body_fix.py

mock 上游按真上游（Rust + serde）的严格度校验：reasoning_effort 只认
low/high/xhigh/max（顶层另外认 medium/minimal），/v1/responses 的 input 只认
message / reasoning / function_call_output。脏请求直连 mock 会 400，走网关应该 200。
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
GW_PORT = 8901
GW_PORT_NOFIX = 8903          # EFFORT_FIX=0：验证开关真的能关
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys_body.json")
POLICY = os.path.join(TMP, "policy_body.json")
TOKENS = os.path.join(TMP, "tokens_body.json")
REQ = os.path.join(TMP, "requests_body.jsonl")

PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
MODEL = "mock-model"


def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    p = subprocess.Popen([PY] + args, env=e, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True)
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


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-body1111"}]}, f)
    for p in (POLICY, TOKENS, REQ):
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
          {**base_env, "PORT": str(GW_PORT)})
    start([os.path.join(HERE, "server.py"), str(GW_PORT_NOFIX)],
          {**base_env, "PORT": str(GW_PORT_NOFIX), "EFFORT_FIX": "0",
           "REQ_FILE": os.path.join(TMP, "requests_body_nofix.jsonl"),
           "STATE_FILE": os.path.join(TMP, "state_body_nofix.json")})
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock 未就绪"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway 未就绪"
    assert wait(f"http://127.0.0.1:{GW_PORT_NOFIX}/health"), "第二实例未就绪"
    print("[1] 服务就绪")

    fails = []

    def chat(effort=None, extra=None):
        body = {"model": MODEL, "messages": [{"role": "user", "content": "hi"}]}
        if effort is not None:
            body["reasoning_effort"] = effort
        body.update(extra or {})
        return body

    # ---- 对照组：脏请求直连 mock，必须真的是 400（否则本测试没有意义）
    st, _ = post(MOCK_PORT, "/v1/chat/completions", chat("none"))
    print(f"[2] 对照：直连 mock reasoning_effort=none → {st}（应 400）")
    if st != 400:
        fails.append(f"mock 没按真上游拒绝脏值（{st}），测试无意义")

    # ---- 各种脏 reasoning_effort 走网关，都应该是 200
    print("[3] reasoning_effort 脏值走网关")
    dirty = ["none", "off", "disabled", "3", "abc", "auto", 50, 200, 0, 1.5, "MINIMAL", "medium"]
    for v in dirty:
        st, body = post(GW_PORT, "/v1/chat/completions", chat(v))
        ok = st == 200
        print(f"    reasoning_effort={v!r:<12} → {st} {'OK' if ok else 'FAIL ' + body[:90]}")
        if not ok:
            fails.append(f"reasoning_effort={v!r} 仍被拒: {st} {body[:80]}")

    # ---- 干净值不该被改坏
    print("[4] 合法值原样通过")
    for v in ["low", "high", "xhigh", "max", "medium"]:
        st, _ = post(GW_PORT, "/v1/chat/completions", chat(v))
        print(f"    reasoning_effort={v!r:<8} → {st} {'OK' if st == 200 else 'FAIL'}")
        if st != 200:
            fails.append(f"合法值 {v} 反而失败: {st}")

    # ---- chat_template_kwargs 那条更严：medium 会被真上游拒
    st, _ = post(MOCK_PORT, "/v1/chat/completions",
                 chat(extra={"chat_template_kwargs": {"reasoning_effort": "medium"}}))
    print(f"[5] 对照：直连 mock chat_template_kwargs.medium → {st}（应 400）")
    if st != 400:
        fails.append("mock 没按真上游拒绝模板层 medium")
    st, body = post(GW_PORT, "/v1/chat/completions",
                    chat(extra={"chat_template_kwargs": {"reasoning_effort": "medium"}}))
    print(f"    走网关 → {st} {'OK' if st == 200 else 'FAIL ' + body[:90]}")
    if st != 200:
        fails.append(f"chat_template_kwargs 没被归一化: {st} {body[:80]}")

    # ---- /v1/responses 的 input 形状
    print("[6] /v1/responses input 脏形状走网关")
    cases = {
        "input 对象": {"model": MODEL, "input": {"role": "user", "content": "hi"}},
        "裸 input_text 条目": {"model": MODEL, "input": [{"type": "input_text", "text": "hi"}]},
        "裸 text 条目": {"model": MODEL, "input": [{"type": "text", "text": "hi"}]},
        "content type=text": {"model": MODEL, "input": [
            {"type": "message", "role": "user", "content": [{"type": "text", "text": "hi"}]}]},
        "content 裸字符串": {"model": MODEL, "input": [
            {"type": "message", "role": "user", "content": ["hi"]}]},
        "item_reference": {"model": MODEL, "input": [
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]},
            {"type": "item_reference", "id": "msg_1"}]},
        "function_call + output 数组": {"model": MODEL, "input": [
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "1+1"}]},
            {"type": "function_call", "call_id": "c1", "name": "add", "arguments": "{\"a\":1}"},
            {"type": "function_call_output", "call_id": "c1",
             "output": [{"type": "input_text", "text": "2"}]}]},
        "role 不认识": {"model": MODEL, "input": [
            {"type": "message", "role": "tool", "content": [{"type": "input_text", "text": "hi"}]}]},
    }
    for name, body in cases.items():
        st, txt = post(MOCK_PORT, "/v1/responses", body)
        ctrl = st
        st2, txt2 = post(GW_PORT, "/v1/responses", body)
        ok = st2 == 200 and ctrl == 400
        print(f"    {name:<28} 直连={ctrl} 走网关={st2} {'OK' if ok else 'FAIL ' + txt2[:80]}")
        if not ok:
            fails.append(f"{name}: 直连={ctrl} 网关={st2}")

    # ---- 干净的 responses 请求不该被改动
    print("[7] 干净的 responses 请求")
    clean = {"model": MODEL, "input": [
        {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]},
        {"type": "reasoning", "id": "rs_1", "summary": []},
        {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "yo"}]}]}
    st, _ = post(MOCK_PORT, "/v1/responses", clean)
    st2, body2 = post(GW_PORT, "/v1/responses", clean)
    print(f"    直连={st} 走网关={st2} {'OK' if st == 200 and st2 == 200 else 'FAIL'}")
    if not (st == 200 and st2 == 200):
        fails.append(f"干净请求被改坏: {st}/{st2} {body2[:80]}")

    # ---- 开关：EFFORT_FIX=0 时原样透传，脏值照样 400
    print("[8] EFFORT_FIX=0 开关")
    st, txt = post(GW_PORT_NOFIX, "/v1/chat/completions", chat("none"))
    print(f"    关闭归一化后 reasoning_effort=none → {st}（应 400：真的透传了）")
    if st != 400:
        fails.append(f"EFFORT_FIX=0 没生效: {st}")

    print("\n==== 结论：", "全部通过 ✅" if not fails else "失败 ❌ " + "; ".join(fails), "====")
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