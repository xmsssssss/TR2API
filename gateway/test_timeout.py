#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""上游卡住时的行为：读超时 / 总预算 / 504，以及非流式请求改走上游流式再拼回来。

对应现象：下游看到
    502  361.80s  0 0 — —  all keys failed: TimeoutError: The read operation timed out

两个根因：
  1. 上游非流式是「憋完整个回答才吐第一个字节」，socket 读超时等于生成长度上限；
  2. 超时后还换 key 重试，3 把 × 120s = 361s，最后回的还是 502（日志里写 502，
     实际返回 504，两边不一致）。

这里用 mock 的 stall 模式（模型名带 stall 就一个字节都不吐）复现。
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
MOCK_PORT = 8799
GW_PORT = 8899
GW_PORT2 = 8896
GW_PORT3 = 8895
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")

PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
fails = []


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


def post(port, path, body, timeout=120):
    url = f"http://127.0.0.1:{port}{path}"
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method="POST",
                                 headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


def last(path):
    with OPENER.open(f"http://127.0.0.1:{MOCK_PORT}/last", timeout=5) as r:
        return json.loads(r.read().decode())["last"].get(path) or {}


def gw_env(port, **kw):
    e = {"PORT": str(port), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
         "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
         "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
         "KEY_LIMIT": "10", "COOLDOWN": "86400"}
    e.update(kw)
    return e


def req_rows():
    """读 requests.jsonl。日志现在是后台线程批量落盘（请求线程不做文件 I/O），
    所以这里要短暂轮询，等写线程把行刷出来。"""
    end = time.time() + 3.0
    rows = []
    while time.time() < end:
        rows = []
        if os.path.exists(REQ):
            with open(REQ, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rows.append(json.loads(line))
                    except Exception:
                        pass
        if rows:
            break
        time.sleep(0.05)
    return rows


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-aaaa1111"}, {"api_key": "sk-bbbb2222"},
                            {"api_key": "sk-cccc4444"}, {"api_key": "sk-dddd5555"}]}, f)
    for p in (STATE, POLICY, TOKENS, REQ):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0,
                   "cache_mode": "pass"}, f)

    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)],
          {"MOCK_DELAY": "0", "MOCK_STALL": "30"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)],
          gw_env(GW_PORT, UPSTREAM_TIMEOUT="3", UPSTREAM_HEADER_TIMEOUT="3",
                 UPSTREAM_DEADLINE="8", TIMEOUT_RETRY_LIMIT="1", HEADER_TRY_LIMIT="4"))
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock not ready"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway not ready"
    print("[1] ready")

    # ---- 非流式 chat：网关应该改走上游流式，再本地拼回非流式
    st, txt = post(GW_PORT, "/v1/chat/completions",
                   {"model": "mock-model", "messages": [{"role": "user", "content": "hi"}]})
    sent = last("/v1/chat/completions")
    try:
        j = json.loads(txt)
    except Exception:
        j = {}
    ch = (j.get("choices") or [{}])[0]
    content = ((ch.get("message") or {}).get("content") or "")
    usage = j.get("usage") or {}
    ok = (st == 200 and content == "tok0tok1tok2"
          and ch.get("finish_reason") == "stop"
          and usage.get("prompt_tokens") == 1000
          and sent.get("stream") is True
          and (sent.get("stream_options") or {}).get("include_usage") is True)
    print(f"[2] nonstream chat: status={st} content={content!r} "
          f"finish={ch.get('finish_reason')} prompt={usage.get('prompt_tokens')} "
          f"upstream_saw_stream={sent.get('stream')} "
          f"include_usage={(sent.get('stream_options') or {}).get('include_usage')} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"nonstream chat agg: {st} {txt[:160]}")

    # ---- 非流式 responses：response.completed 里带的就是成品
    st, txt = post(GW_PORT, "/v1/responses", {"model": "mock-model", "input": "hi"})
    try:
        rj = json.loads(txt)
    except Exception:
        rj = {}
    out = json.dumps(rj.get("output") or [], ensure_ascii=False)
    ok = (st == 200 and rj.get("object") == "response"
          and "tok0tok1tok2" in out
          and (rj.get("usage") or {}).get("input_tokens") == 1000)
    print(f"[3] nonstream responses: status={st} object={rj.get('object')} "
          f"has_text={'tok0tok1tok2' in out} "
          f"input_tokens={(rj.get('usage') or {}).get('input_tokens')} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"nonstream responses agg: {st} {txt[:200]}")

    # ---- 下游流式请求本身不能受影响
    st, txt = post(GW_PORT, "/v1/chat/completions",
                   {"model": "mock-model", "stream": True,
                    "messages": [{"role": "user", "content": "hi"}]})
    ok = st == 200 and "data:" in txt and "[DONE]" in txt
    print(f"[4] downstream stream: status={st} frames={txt.count('data:')} "
          f"DONE={'[DONE]' in txt} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"stream broken: {st} {txt[:120]}")

    # ---- 上游卡死：必须在预算内回 504，且日志里的状态码和真实返回一致
    t0 = time.time()
    st, txt = post(GW_PORT, "/v1/chat/completions",
                   {"model": "stall-model", "messages": [{"role": "user", "content": "hi"}]},
                   timeout=60)
    el = time.time() - t0
    try:
        ej = json.loads(txt).get("error") or {}
    except Exception:
        ej = {}
    # 落盘是后台线程（请求线程只入队），这里必须等**这一条**真的写下去：
    # 直接读会拿到上一轮的旧行（row[-1] 是别的请求），断言 504 时就成了假失败。
    before = len(req_rows())
    end = time.time() + 3.0
    while True:
        rows_now = req_rows()
        if len(rows_now) > before or time.time() >= end:
            break
        time.sleep(0.1)
    row = [r for r in rows_now if str(r.get("err", "")).startswith("all keys failed")]
    row_status = row[-1].get("status") if row else None
    msg = str(ej.get("message") or "").lower()
    ok = st == 504 and 4 <= el <= 14 and "timed out" in msg
    print(f"[5] upstream stall: status={st} elapsed={el:.1f}s log_row_status={row_status} "
          f"code={ej.get('code')} says_timed_out={'timed out' in msg} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"stall not 504 in budget: {st} {el:.1f}s {txt[:160]}")
    if row_status != 504:
        fails.append(f"log status != real status: log={row_status} real={st}")

    # ---- 决定性的对比：生成总耗时 > 读超时，但一直在吐字
    # slow 模型总共约 6s，每片隔 1.2s，网关读超时 3s。
    # 走流式 → 一直在收字节，不会超时，200。
    t0 = time.time()
    st, txt = post(GW_PORT, "/v1/chat/completions",
                   {"model": "slow-model", "messages": [{"role": "user", "content": "hi"}]},
                   timeout=60)
    el = time.time() - t0
    try:
        sj = json.loads(txt)
    except Exception:
        sj = {}
    sc = (((sj.get("choices") or [{}])[0].get("message")) or {}).get("content") or ""
    ok = st == 200 and el >= 5 and sc == "tok0tok1tok2tok3tok4"
    print(f"[5b] slow model / via stream: status={st} elapsed={el:.1f}s "
          f"content={sc!r} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"long-but-alive request failed: {st} {el:.1f}s {txt[:160]}")

    # ---- 总预算：socket 超时调大也没用，deadline 到点就该收手
    start([os.path.join(HERE, "server.py"), str(GW_PORT2)],
          gw_env(GW_PORT2, UPSTREAM_TIMEOUT="30", UPSTREAM_HEADER_TIMEOUT="30",
                 UPSTREAM_DEADLINE="4", TIMEOUT_RETRY_LIMIT="9", HEADER_TRY_LIMIT="9"))
    assert wait(f"http://127.0.0.1:{GW_PORT2}/health"), "gateway2 not ready"
    t0 = time.time()
    st, txt = post(GW_PORT2, "/v1/chat/completions",
                   {"model": "stall-model", "messages": [{"role": "user", "content": "hi"}]},
                   timeout=60)
    el = time.time() - t0
    ok = st == 504 and el <= 8
    print(f"[6] deadline cap (socket 30s / budget 4s): status={st} elapsed={el:.1f}s "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"deadline not enforced: {st} {el:.1f}s")

    # ---- 关掉开关：请求体里不该出现 stream，返回的是上游原样的 JSON
    start([os.path.join(HERE, "server.py"), str(GW_PORT3)],
          gw_env(GW_PORT3, NONSTREAM_VIA_STREAM="0",
                 UPSTREAM_TIMEOUT="3", UPSTREAM_HEADER_TIMEOUT="3"))
    assert wait(f"http://127.0.0.1:{GW_PORT3}/health"), "gateway3 not ready"
    st, txt = post(GW_PORT3, "/v1/chat/completions",
                   {"model": "mock-model", "messages": [{"role": "user", "content": "hi"}]})
    sent = last("/v1/chat/completions")
    try:
        j3 = json.loads(txt)
    except Exception:
        j3 = {}
    content3 = (((j3.get("choices") or [{}])[0].get("message")) or {}).get("content") or ""
    ok = st == 200 and sent.get("stream") is not True and content3.startswith("ok via")
    print(f"[7] NONSTREAM_VIA_STREAM=0: status={st} upstream_saw_stream={sent.get('stream')} "
          f"content={content3!r} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"kill switch not honored: {st} stream={sent.get('stream')} {txt[:120]}")

    # ---- 同一台网关（原样转发）打 slow 模型：全程静默 6s > 读超时 3s，必被砍
    t0 = time.time()
    st, txt = post(GW_PORT3, "/v1/chat/completions",
                   {"model": "slow-model", "messages": [{"role": "user", "content": "hi"}]},
                   timeout=60)
    el = time.time() - t0
    ok = st in (502, 504) and el <= 15
    print(f"[8] slow model / 原样转发: status={st} elapsed={el:.1f}s "
          f"-> {'OK' if ok else 'FAIL'}（这就是老代码砍断长回答的方式）")
    if not ok:
        fails.append(f"nonstream slow should be cut: {st} {el:.1f}s {txt[:120]}")

    # ---- 等头超时按体积放宽：上游的 prefill 在发响应头之前做，
    # 固定 25s 会把「大提示词」当成「通道不通」，白白换 key。
    os.environ.update({"UPSTREAM": "http://127.0.0.1:1", "KEYS_FILE": KEYS,
                       "STATE_FILE": STATE, "POLICY_FILE": POLICY,
                       "TOKENS_FILE": TOKENS, "REQ_FILE": REQ})
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "tr_gw_probe", os.path.join(HERE, "server.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    hs = [(n, round(m.header_timeout(n), 1))
          for n in (2000, 262144, 624000, 1036000)]
    base = m.UPSTREAM_HEADER_TIMEOUT
    bps = max(1, m.UPSTREAM_HEADER_BPS)
    ok = (all(abs(v - (base + n / bps)) <= 0.2 for n, v in hs)
          and hs[0][1] < hs[1][1] < hs[2][1] < hs[3][1])
    print(f"[9] header_timeout by body size: {hs} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"header_timeout scaling wrong: {hs}")

    print()
    if fails:
        print("==== failures ====")
        for f in fails:
            print("  -", f)
    print("\n==== verdict:", "PASS" if not fails else f"{len(fails)} FAILED", "====")
    return 0 if not fails else 1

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
