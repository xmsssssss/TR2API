#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""验证「上游说 key 失效时网关自动换 key，而不是把 401 甩给下游」。

  python gateway/test_key_dead.py

号池里故意混进一把会被上游判 401 Unauthorized 的 key（mock 按 key 名里的 dead 判），
下游应该一路 200；那把死 key 应该被冷却；整池全死时才允许回 401，且要快速失败。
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
KEYS = os.path.join(TMP, "keys_dead.json")
STATE = os.path.join(TMP, "state_dead.json")
POLICY = os.path.join(TMP, "policy_dead.json")
TOKENS = os.path.join(TMP, "tokens_dead.json")
REQ = os.path.join(TMP, "requests_dead.jsonl")

TOKEN = "sk-tr-testdeadkey000000000000000000"
PROCS = []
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


def call(path, body=None, timeout=60, auth=True):
    url = f"http://127.0.0.1:{GW_PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    h = {"Content-Type": "application/json"}
    if auth:
        h["Authorization"] = "Bearer " + TOKEN
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET", headers=h)
    t0 = time.time()
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode(), time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(), time.time() - t0


def setup(keys):
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": k} for k in keys]}, f)
    for p in (STATE, POLICY, REQ, TOKENS):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"]}, f)
    with open(TOKENS, "w", encoding="utf-8") as f:
        json.dump({"tokens": [{"token": TOKEN, "note": "test",
                               "created_at": "2026-01-01T00:00:00", "uses": 0,
                               "last_used": None}]}, f)


def main():
    setup(["sk-good1111", "sk-dead2222", "sk-good3333", "sk-dead4444"])
    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], {
        "PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "KEY_LIMIT": "10", "COOLDOWN": "86400",
    })
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock 未就绪"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway 未就绪"
    print("[1] 服务就绪（池里 2 把好 key + 2 把会被判 401 的死 key）")

    fails = []

    # ---- 连续 12 次请求：死 key 应该被自动跳过，下游始终 200
    print("[2] 连续 12 次 /v1/chat/completions：")
    codes = {}
    for i in range(1, 13):
        st, body, secs = call("/v1/chat/completions",
                              {"model": "mock", "messages": [{"role": "user", "content": "hi"}]})
        codes[st] = codes.get(st, 0) + 1
        mark = "OK " if st == 200 else "!! "
        print(f"    {i:>2} {mark}{st}  {secs:.2f}s")
        if st != 200:
            fails.append(f"第 {i} 次返回 {st}: {body[:120]}")
    print(f"    状态分布: {codes}")

    st, poolb, _ = call("/admin/pool")
    pool = json.loads(poolb)
    dead_cooled = [p for p in pool["pool"] if "死名" in p.get("last_error", "") or
                   "dead" in p["key"].lower() and p["cooling"]]
    print(f"[3] 池状态：可用 {pool['available']} / 冷却 {pool['cooling']} / "
          f"成功 {pool['ok']} / 失败 {pool['failed']}")
    for p in pool["pool"]:
        if p["cooling"]:
            print(f"    冷却中 {p['key']}  {p['last_error'][:60]}")
    if pool["cooling"] < 2:
        fails.append(f"死 key 没被冷却（冷却数 {pool['cooling']}）")

    # ---- 统计里不应该出现下游 401
    st, rb, _ = call("/admin/requests?n=100")
    rows = json.loads(rb)["recent"]
    downstream_401 = [r for r in rows if r.get("status") == 401]
    print(f"[4] 请求记录：{len(rows)} 条，其中 401 有 {len(downstream_401)} 条")
    if downstream_401:
        fails.append(f"仍有 {len(downstream_401)} 条 401 漏给下游")

    # ---- 管理面不该裸奔：不带 token 的写操作必须被挡住
    print("[5] 不带 token 调 /admin/cooldown（应为 401）：")
    st, _, _ = call("/admin/cooldown", {"seconds": 0}, auth=False)
    print(f"    结果 -> {st}")
    if st != 401:
        fails.append(f"/admin/cooldown 没鉴权，实得 {st}")

    # ---- 整池全死：应该快速失败，不空转
    print("[6] 整池换成死 key，验证快速失败：")
    setup(["sk-deadAAAA", "sk-deadBBBB", "sk-deadCCCC"])
    st, rb, _ = call("/admin/reload", {})       # /admin/* 要鉴权，必须带 token
    print(f"    reload -> {st}")
    if st != 200:
        fails.append(f"/admin/reload 带 token 应该 200，实得 {st}: {rb[:100]}")
    call("/admin/cooldown", {"seconds": 0})       # 清冷却，让死 key 重新进池
    st, body, secs = call("/v1/chat/completions",
                          {"model": "mock", "messages": [{"role": "user", "content": "hi"}]},
                          timeout=120)
    print(f"    结果 -> {st}  耗时 {secs:.2f}s")
    if st != 503:
        fails.append(f"整池全死时应回 503（网关侧数据问题，别用 401 误导下游），实得 {st}")
    if secs > 30:
        fails.append(f"整池全死时耗时太长 {secs:.1f}s（应受 DEAD_TRY_LIMIT 限制）")

    print("\n==== 结论：", "全部通过 PASS" if not fails else "失败 FAIL " + "; ".join(fails), "====")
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