#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""验证「上游一堆 429 不会把一个请求变成把整个号池打空」。

  python gateway/test_rate_storm.py

以前 429 走默认 COOLDOWN(86400)，一次请求里 432 把 key 会被逐把撞一遍、
逐把冷却 24 小时，而且每次冷却都落盘 —— 重启也救不回来，等于自己把号池废掉一天。

现在期望：
  1. 撞到 RATE_TRY_LIMIT 次 429 立刻放弃，只吃掉这几次的 key，其余留着；
  2. 限流类 429 只用 RATE_COOLDOWN 短冷却，不是 24h；
  3. msg 里明确 insufficient_user_quota 的 429 仍然长冷却（那是真没额度了）；
  4. 号池为空时回 429，不是 500（空池以前会在 min() 上抛 ValueError）。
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
MOCK_PORT = 8798
# 8898/8897 会被本机上别的常驻服务占掉（Windows 上是独占绑定，抢不过来），
# 换到确认空闲的端口，免得测试挂在一个跟代码无关的绑定失败上。
GW_PORT = 8893
EMPTY_GW_PORT = 8892
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)

KEYS = os.path.join(TMP, "keys_rate.json")
EMPTY_KEYS = os.path.join(TMP, "keys_rate_empty.json")
STATE = os.path.join(TMP, "state_rate.json")
POLICY = os.path.join(TMP, "policy_rate.json")
TOKENS = os.path.join(TMP, "tokens_rate.json")
REQ = os.path.join(TMP, "requests_rate.jsonl")

TOKEN = "sk-tr-testratekey00000000000000000000"
PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

RATE_TRY_LIMIT = 5
RATE_COOLDOWN = 30
LONG_COOLDOWN = 86400


def start(args, env=None, port=None):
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


def call(port, path, body=None, timeout=180, auth=True):
    url = f"http://127.0.0.1:{port}{path}"
    data = json.dumps(body).encode() if body is not None else None
    h = {"Content-Type": "application/json"}
    if auth:
        h["Authorization"] = "Bearer " + TOKEN
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET",
                                headers=h)
    t0 = time.time()
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode(), time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(), time.time() - t0


def setup(keys, keys_file=None):
    with open(keys_file or KEYS, "w", encoding="utf-8") as f:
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


def chat(port):
    return call(port, "/v1/chat/completions",
                {"model": "mock", "messages": [{"role": "user", "content": "hi"}]})


def main():
    fails = []

    # ---------------- 1) 限流 429：只吃 RATE_TRY_LIMIT 把，短冷却
    setup([f"sk-rate{i:04d}" for i in range(30)])
    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], {
        "PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "KEY_LIMIT": "10", "COOLDOWN": str(LONG_COOLDOWN),
        "RATE_COOLDOWN": str(RATE_COOLDOWN), "RATE_TRY_LIMIT": str(RATE_TRY_LIMIT),
        "HEALTH_WARMUP": "99999", "AUTO_RELOAD_INTERVAL": "-1",
    })
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway 未就绪"
    print(f"[1] 服务就绪：30 把会被 429 的 key，RATE_TRY_LIMIT={RATE_TRY_LIMIT}，"
          f"RATE_COOLDOWN={RATE_COOLDOWN}s")

    st, body, secs = chat(GW_PORT)
    print(f"[2] 一次请求 -> {st}  {secs:.2f}s")
    if st != 429:
        fails.append(f"全池 429 时应回 429（限流语义），实得 {st}: {body[:120]}")

    st, poolb, _ = call(GW_PORT, "/admin/pool")
    pool = json.loads(poolb)
    cooled = [p for p in pool["pool"] if p["cooling"]]
    avail = pool["available"]
    print(f"[3] 池状态：可用 {avail} / 冷却 {len(cooled)}（共 {pool['keys']} 把）")
    if len(cooled) > RATE_TRY_LIMIT:
        fails.append(f"一次请求冷却了 {len(cooled)} 把 key，超过 RATE_TRY_LIMIT="
                     f"{RATE_TRY_LIMIT}（号池被打穿）")
    if avail < pool["keys"] - RATE_TRY_LIMIT:
        fails.append(f"剩余可用 key 太少：{avail}")

    lefts = [p["cooldown_left"] for p in cooled]
    if lefts:
        mx = max(lefts)
        print(f"[4] 冷却剩余最长 {mx}s（应是 ~{RATE_COOLDOWN}s，不是 {LONG_COOLDOWN}s）")
        if mx > RATE_COOLDOWN + 5:
            fails.append(f"限流类 429 用了长冷却 {mx}s（以前会废掉整个号池一整天）")

    # ---------------- 2) 恢复：短冷却到点后 key 自己回到池子
    print(f"[5] 等 {RATE_COOLDOWN + 2}s 让短冷却过期：")
    time.sleep(RATE_COOLDOWN + 2)
    st, poolb, _ = call(GW_PORT, "/admin/pool")
    pool = json.loads(poolb)
    print(f"    可用 {pool['available']} / 冷却 {pool['cooling']}")
    if pool["available"] < pool["keys"] - RATE_TRY_LIMIT:
        fails.append(f"短冷却到期后 key 没回到池子（可用 {pool['available']}）")

    # ---------------- 3) 真·额度耗尽：429 + insufficient_user_quota 仍要长冷却
    setup([f"sk-quota{i:04d}" for i in range(10)])
    call(GW_PORT, "/admin/reload", {})
    call(GW_PORT, "/admin/cooldown", {"seconds": 0})
    for i in range(10):
        pass
    st, body, secs = chat(GW_PORT)
    print(f"[6] 额度耗尽型 429 -> {st}")
    st, poolb, _ = call(GW_PORT, "/admin/pool")
    pool = json.loads(poolb)
    cooled = [p for p in pool["pool"] if p["cooling"]]
    lefts = [p["cooldown_left"] for p in cooled]
    print(f"    冷却 {len(cooled)} 把，剩余 {max(lefts) if lefts else 0}s"
          f"（额度耗尽应该长冷却 ~{LONG_COOLDOWN}s）")
    if not lefts:
        fails.append("额度耗尽的 key 没被冷却")
    elif max(lefts) < LONG_COOLDOWN - 60:
        fails.append(f"额度耗尽型 429 冷却只有 {max(lefts)}s，应该按 COOLDOWN 长冷却")

    # ---------------- 4) 空池：429 而不是 500
    with open(EMPTY_KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": []}, f)
    start([os.path.join(HERE, "server.py"), str(EMPTY_GW_PORT)], {
        "PORT": str(EMPTY_GW_PORT), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": EMPTY_KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "KEY_LIMIT": "10", "HEALTH_WARMUP": "99999", "AUTO_RELOAD_INTERVAL": "-1",
    })
    assert wait(f"http://127.0.0.1:{EMPTY_GW_PORT}/health"), "空池网关未就绪"
    st, body, secs = chat(EMPTY_GW_PORT)
    print(f"[7] 空号池请求 -> {st}  {secs:.2f}s")
    if st != 429:
        fails.append(f"空号池应回 429，实得 {st}: {body[:120]}")

    print("\n==== 结论：", "全部通过" if not fails else "失败：" + "; ".join(fails), "====")
    return 0 if not fails else 1


if __name__ == "__main__":
    try:
        rc = main()
    finally:
        for p in PROCS:
            try:
                p.terminate()
            except Exception:
                pass
    sys.exit(rc)