#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""端到端验证 cache_ratio：上游命中数按比例改写后再发下游。

  python gateway/test_cache_ratio.py

起一个 mock 上游（固定命中 800 / prompt 1000）+ 一个真网关，
通过 POST /admin/policy 改比例，检查非流式与流式响应里下游拿到的缓存字段。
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
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys_ratio.json")
STATE = os.path.join(TMP, "state_ratio.json")
POLICY = os.path.join(TMP, "policy_ratio.json")
TOKENS = os.path.join(TMP, "tokens_ratio.json")
REQ = os.path.join(TMP, "requests_ratio.jsonl")

# 上游固定值：命中 800，prompt 1000
HIT, PROMPT = 800, 1000
EXPECT = {1.0: 800, 0.5: 400, 0.25: 200, 0.0: 0, 0.75: 600, 0.33: 264}

PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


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


def call(path, body=None, timeout=60):
    url = f"http://127.0.0.1:{GW_PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET",
                                 headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def u_of(body):
    return json.loads(body)["usage"]


def stream_usage(text):
    """从 SSE 文本里取最后一条带 usage 的 data 帧。"""
    got = None
    for ln in text.splitlines():
        ln = ln.strip()
        if not ln.startswith("data:") or ln[5:].strip() in ("", "[DONE]"):
            continue
        try:
            j = json.loads(ln[5:].strip())
        except Exception:
            continue
        if isinstance(j, dict) and j.get("usage"):
            got = j["usage"]
    return got


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-aaaa1111"}, {"api_key": "sk-bbbb2222"}]}, f)
    for p in (STATE, POLICY, TOKENS, REQ):
        if os.path.exists(p):
            os.remove(p)
    # free_only=false：免得 mock-model 被白名单挡掉；比例从 1 开始
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0}, f)

    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], {
        "PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "KEY_LIMIT": "10", "COOLDOWN": "86400",
    })
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock 未就绪"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway 未就绪"
    print("[1] 服务就绪")

    fails = []

    # ---- /health 应该带 cache_ratio
    st, hb = call("/health")
    h = json.loads(hb)
    print(f"[2] /health cache_ratio={h.get('cache_ratio')}")
    if h.get("cache_ratio") != 1.0:
        fails.append("health 未带 cache_ratio")

    # ---- 逐个比例：默认值 + 通过 /admin/policy 改
    for ratio, want in EXPECT.items():
        st, pb = call("/admin/policy", {"cache_ratio": ratio})
        p = json.loads(pb)
        if st != 200 or abs(float(p.get("cache_ratio", -1)) - ratio) > 1e-9:
            fails.append(f"policy 设置 {ratio} 失败: {st} {pb[:120]}")
            continue

        st, body = call("/v1/chat/completions",
                        {"model": "mock", "messages": [{"role": "user", "content": "hi"}]})
        if st != 200 or '"usage"' not in body:
            print(f"[3] ratio={ratio:<5} 非流式 FAIL status={st} body={body[:200]}")
            fails.append(f"非流式 ratio={ratio} 没拿到响应: {st} {body[:120]}")
            continue
        u = u_of(body)
        got = u["prompt_tokens_details"]["cached_tokens"]
        deep = u.get("prompt_cache_hit_tokens")
        miss = u.get("prompt_cache_miss_tokens")
        ok = (st == 200 and got == want and deep == want
              and u["prompt_tokens"] == PROMPT and miss == PROMPT - want)
        print(f"[3] ratio={ratio:<5} 非流式 cached={got:<4} hit={deep:<4} "
              f"miss={miss:<5} prompt={u['prompt_tokens']} 期望={want} → {'OK' if ok else 'FAIL'}")
        if not ok:
            fails.append(f"非流式 ratio={ratio} 期望 {want} 实得 {got}")

        st, text = call("/v1/chat/completions",
                        {"model": "mock", "stream": True,
                         "messages": [{"role": "user", "content": "hi"}]})
        su = stream_usage(text)
        sgot = (su or {}).get("prompt_tokens_details", {}).get("cached_tokens")
        sok = st == 200 and su is not None and sgot == want and "[DONE]" in text
        print(f"    ratio={ratio:<5} 流式   cached={sgot} → {'OK' if sok else 'FAIL'}")
        if not sok:
            fails.append(f"流式 ratio={ratio} 期望 {want} 实得 {sgot}")

    # ---- 网关自己的统计应记上游真实值（800），不是缩放后的
    st, rb = call("/admin/requests?n=200")
    rows = [r for r in json.loads(rb)["recent"] if r.get("ok")]
    cached = sorted({r.get("cached_tokens") for r in rows})
    print(f"[4] 网关统计里的 cached_tokens 取值集合：{cached}（应恒为 {{{HIT}}}）")
    if cached != [HIT]:
        fails.append(f"统计被缩放值污染: {cached}")

    # ---- 非法值应被挡回 400
    st, eb = call("/admin/policy", {"cache_ratio": "abc"})
    print(f"[5] cache_ratio=abc → {st} {eb[:90]}")
    if st != 400:
        fails.append("非法 cache_ratio 没被拒")

    # ---- 越界值夹到 0~1
    st, pb = call("/admin/policy", {"cache_ratio": 5})
    v = json.loads(pb).get("cache_ratio")
    print(f"[6] cache_ratio=5 → {v}（应被夹到 1.0）")
    if st != 200 or v != 1.0:
        fails.append("越界值未夹到 1.0")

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
