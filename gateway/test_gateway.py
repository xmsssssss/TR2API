#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""网关自测：并发上限 / 429 冷却 / 自动切换 / 流式 / 模型列表"""
import concurrent.futures as cf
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
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")

PROCS = []
# 绕过系统 HTTP 代理（否则 127.0.0.1 的请求可能被代理劫持）
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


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


def call(path, body=None, timeout=120):
    url = f"http://127.0.0.1:{GW_PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET",
                                 headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def main():
    # 4 个 key，其中一个含 "rate" 会被 mock 判 429
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-aaaa1111"},
                            {"api_key": "sk-bbbb2222"},
                            {"api_key": "sk-rate3333"},
                            {"api_key": "sk-cccc4444"}]}, f)
    if os.path.exists(STATE):
        os.remove(STATE)
    # 这三个也要隔离：否则会读到工作目录里真实的 gateway_tokens.json（带 key → 401）、
    # 真实 policy.json（free_only 挡掉 mock-model）和历史 requests.jsonl。
    for p in (TOKENS, REQ):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"]}, f)

    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0.6"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], {
        "PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "KEY_LIMIT": "10", "COOLDOWN": "86400",
    })
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock 未就绪"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway 未就绪"
    print("[1] 服务就绪")

    # ---- 并发压测
    N = 90
    t0 = time.time()
    with cf.ThreadPoolExecutor(max_workers=N) as ex:
        futs = [ex.submit(call, "/v1/chat/completions",
                          {"model": "mock-model", "messages": [{"role": "user", "content": "hi"}]})
                for _ in range(N)]
        results = [f.result() for f in futs]
    codes = {}
    for st, _ in results:
        codes[st] = codes.get(st, 0) + 1
    print(f"[2] {N} 并发请求，{time.time()-t0:.1f}s，状态分布 {codes}")

    st, body = call("/admin/pool")
    pool = json.loads(body)
    print(f"[3] 池状态：可用 {pool['available']} / 冷却 {pool['cooling']} / "
          f"成功 {pool['ok']} / 429 {pool['rate_limited']}")

    st, sbody = call_mock("/stats")
    mstats = json.loads(sbody)["stats"]
    print("[4] mock 侧每 key 统计：")
    peak_ok = True
    for k, v in sorted(mstats.items()):
        flag = "OK" if v["peak"] <= 10 else "超限!"
        if v["peak"] > 10:
            peak_ok = False
        print(f"     {k:<14} peak={v['peak']:<3} requests={v['requests']:<4} 429={v['429']}  {flag}")

    cool = [p for p in pool["pool"] if p["cooling"]]
    rate_cooled = any(p["key"].startswith("sk-rat") for p in cool)
    print(f"[5] 429 冷却：{len(cool)} 个 key 冷却中，rate key 命中={rate_cooled}，"
          f"剩余≈{cool[0]['cooldown_left'] if cool else 0}s")

    # ---- 冷却后再打一轮，应全部成功
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(call, "/v1/chat/completions",
                          {"model": "m", "messages": [{"role": "user", "content": "x"}]})
                for _ in range(8)]
        r2 = [f.result() for f in futs]
    ok2 = sum(1 for st, _ in r2 if st == 200)
    print(f"[6] 冷却后 8 请求：200×{ok2}")

    # ---- 流式
    st, stream = call("/v1/chat/completions", {"model": "m", "stream": True,
                                               "messages": [{"role": "user", "content": "x"}]})
    sse_ok = st == 200 and "data:" in stream and "[DONE]" in stream
    print(f"[7] 流式 SSE：status={st} 帧数={stream.count('data:')} DONE={'[DONE]' in stream} → {sse_ok}")

    # ---- 模型列表
    st, models = call("/v1/models")
    print(f"[8] /v1/models：status={st} body={models[:80]}")

    # ---- 手动解除冷却
    st, un = call("/admin/cooldown", {"seconds": 0})
    st2, pool2 = call("/admin/pool")
    p2 = json.loads(pool2)
    print(f"[9] 手动解除冷却后：冷却 {p2['cooling']} 个")

    verdict = (codes.get(200, 0) >= 80 and peak_ok and rate_cooled and ok2 == 8 and sse_ok)
    print("\n==== 结论：", "全部通过 PASS" if verdict else "存在失败项 FAIL", "====")
    return 0 if verdict else 1


def call_mock(path):
    with OPENER.open(f"http://127.0.0.1:{MOCK_PORT}{path}", timeout=10) as r:
        return r.status, r.read().decode()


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
