#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""验证本轮「对外协议 + 并发」四件事。

  python gateway/test_scale.py

  1. /v1/* 的跨域：预检 204 + CORS 头；/admin/* 一律 403 且不带 CORS 头；
     正常响应（JSON / 流式 / 聚合）也带 CORS 头。
  2. n>1 的流式聚合：两个 choice 按 index 分槽，不会混进同一个 message。
  3. 请求日志异步落盘：请求返回后 ~1s 内文件里就有这条记录，
     且 /admin/requests 的聚合数立刻是对的（内存累加不等落盘）。
  4. 工作线程上限：MAX_WORKERS=2 时并发 6 个慢请求仍然全部成功
     （背压排队，不是无限起线程、也不是直接拒连）。
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
MOCK_PORT = 8791
GW_PORT = 8891
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)

KEYS = os.path.join(TMP, "keys_scale.json")
STATE = os.path.join(TMP, "state_scale.json")
POLICY = os.path.join(TMP, "policy_scale.json")
TOKENS = os.path.join(TMP, "tokens_scale.json")
REQ = os.path.join(TMP, "requests_scale.jsonl")

TOKEN = "sk-tr-testscalekey000000000000000000"
PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    e["PYTHONIOENCODING"] = "utf-8"
    p = subprocess.Popen([PY] + args, env=e, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                         errors="replace")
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


def call(port, path, body=None, timeout=180, auth=True, method=None):
    url = f"http://127.0.0.1:{port}{path}"
    data = json.dumps(body).encode() if body is not None else None
    h = {"Content-Type": "application/json"}
    if auth:
        h["Authorization"] = "Bearer " + TOKEN
    req = urllib.request.Request(url, data=data, headers=h,
                                 method=method or ("POST" if data else "GET"))
    t0 = time.time()
    try:
        r = OPENER.open(req, timeout=timeout)
        raw = r.read()
        return r.status, dict(r.headers), raw, time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read(), time.time() - t0


def gw_env(**kw):
    e = {
        "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ, "KEY_LIMIT": "10",
        "COOLDOWN": "60", "HEALTH_INTERVAL": "3600", "PROXY": "",
    }
    e.update(kw)
    return e


def rows():
    if not os.path.exists(REQ):
        return []
    out = []
    with open(REQ, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                pass
    return out


def wait_rows(n, timeout=3.0):
    end = time.time() + timeout
    while time.time() < end:
        r = rows()
        if len(r) >= n:
            return r
        time.sleep(0.05)
    return rows()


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
          {"MOCK_DELAY": "0.05", "MOCK_STALL": "5", "MOCK_SLOW": "0.4"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)],
          gw_env(MAX_WORKERS="2", LISTEN_BACKLOG="128", UPSTREAM_TIMEOUT="10",
                 UPSTREAM_HEADER_TIMEOUT="10", UPSTREAM_DEADLINE="30"))
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock not ready"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway not ready"
    print("[1] ready")

    ok = True

    def check(label, cond, detail=""):
        nonlocal ok
        if not cond:
            ok = False
        print(f"    {label} {'OK' if cond else 'FAIL ' + str(detail)}")

    # ---- [2] 跨域
    st, hd, _, _ = call(GW_PORT, "/v1/chat/completions", {}, auth=False,
                        method="OPTIONS")
    acao = hd.get("Access-Control-Allow-Origin")
    check("[2] 预检 /v1 → 204 + ACAO", st == 204 and acao == "*", (st, acao))

    st, hd, _, _ = call(GW_PORT, "/admin/pool", {}, auth=False, method="OPTIONS")
    check("[2b] 预检 /admin → 403 且无 ACAO",
          st == 403 and not hd.get("Access-Control-Allow-Origin"),
          (st, hd.get("Access-Control-Allow-Origin")))

    st, hd, _, _ = call(GW_PORT, "/v1/models")
    check("[2c] GET /v1/models 带 ACAO",
          st == 200 and hd.get("Access-Control-Allow-Origin") == "*",
          (st, hd.get("Access-Control-Allow-Origin")))

    st, hd, _, _ = call(GW_PORT, "/v1/chat/completions",
                        {"model": "mock-model", "messages": [{"role": "user",
                                                              "content": "hi"}]})
    check("[2d] 非流式响应带 ACAO",
          st == 200 and hd.get("Access-Control-Allow-Origin") == "*",
          (st, hd.get("Access-Control-Allow-Origin")))

    st, hd, raw, _ = call(GW_PORT, "/v1/chat/completions",
                          {"model": "mock-model", "stream": True,
                           "messages": [{"role": "user", "content": "hi"}]})
    check("[2e] 流式响应带 ACAO",
          st == 200 and hd.get("Access-Control-Allow-Origin") == "*",
          (st, hd.get("Access-Control-Allow-Origin")))

    st, hd, _, _ = call(GW_PORT, "/admin/pool")
    check("[2f] /admin/pool 不带 ACAO（管理面不开跨域）",
          st == 200 and not hd.get("Access-Control-Allow-Origin"),
          hd.get("Access-Control-Allow-Origin"))

    # ---- [3] n>1 聚合
    st, hd, raw, _ = call(GW_PORT, "/v1/chat/completions",
                          {"model": "multi-model", "n": 2,
                           "messages": [{"role": "user", "content": "hi"}]})
    obj = json.loads(raw or b"{}")
    chs = obj.get("choices") or []
    c0 = (chs[0]["message"]["content"] if len(chs) > 0 else "")
    c1 = (chs[1]["message"]["content"] if len(chs) > 1 else "")
    check("[3] n=2 聚合出两个 choice",
          st == 200 and len(chs) == 2 and [c["index"] for c in chs] == [0, 1],
          [c.get("index") for c in chs])
    check("[3b] 两个 choice 内容各自独立（没被拼到一起）",
          c0 == "c0tok0c0tok1c0tok2" and c1 == "c1tok0c1tok1c1tok2", (c0, c1))
    check("[3c] finish_reason 各自保留",
          chs[0].get("finish_reason") == "stop"
          and chs[1].get("finish_reason") == "length",
          [c.get("finish_reason") for c in chs])
    check("[3d] usage 仍然下发", bool(obj.get("usage")), obj.get("usage"))

    # ---- [4] 异步落盘
    n_before = len(rows())
    st, _, _, _ = call(GW_PORT, "/v1/chat/completions",
                       {"model": "mock-model", "messages": [{"role": "user",
                                                             "content": "x"}]})
    r = wait_rows(n_before + 1, 3.0)
    check("[4] 请求返回后日志在 3s 内落盘", len(r) >= n_before + 1,
          f"{n_before} -> {len(r)}")
    st2, _, raw2, _ = call(GW_PORT, "/admin/requests?n=5")
    agg = json.loads(raw2 or b"{}").get("totals") or {}
    check("[4b] 聚合数立刻正确（内存累加不等落盘）",
          agg.get("requests", 0) >= n_before + 1, agg.get("requests"))
    check("[4c] 落盘没有丢行（dropped=0）",
          json.loads(raw2 or b"{}").get("dropped") == 0,
          json.loads(raw2 or b"{}").get("dropped"))

    # ---- [5] 工作线程上限 = 2，并发 6 个慢请求
    results = []
    lock = threading.Lock()

    def one():
        st, _, raw, el = call(GW_PORT, "/v1/chat/completions",
                              {"model": "slow-model",
                               "messages": [{"role": "user", "content": "x"}]},
                              timeout=60)
        with lock:
            results.append((st, el))

    ths = [threading.Thread(target=one) for _ in range(6)]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    total = time.time() - t0
    good = [r for r in results if r[0] == 200]
    check("[5] MAX_WORKERS=2 下 6 个并发慢请求全部 200",
          len(good) == 6, results)
    # 2 个线程 × 每个约 2s（slow 非流式）→ 6 个约 6s；不限线程时约 2s。
    check("[5b] 确实是排队（总耗时 >= 4s），不是无限起线程",
          total >= 4.0, round(total, 2))
    print(f"    并发 6 个 slow 请求总耗时 {total:.1f}s，状态 {sorted(set(r[0] for r in results))}")

    # ---- [6] 上游连接复用
    _, _, raw0, _ = call(GW_PORT, "/health")
    c0 = (json.loads(raw0 or b"{}") or {}).get("conn_pool") or {}
    for _ in range(5):
        call(GW_PORT, "/v1/chat/completions",
             {"model": "mock-model", "messages": [{"role": "user", "content": "x"}]})
    _, _, raw1, _ = call(GW_PORT, "/health")
    c1 = (json.loads(raw1 or b"{}") or {}).get("conn_pool") or {}
    hits = c1.get("hits", 0) - c0.get("hits", 0)
    misses = c1.get("misses", 0) - c0.get("misses", 0)
    check("[6] 连续 5 个请求复用到了已有连接", hits >= 4, (hits, misses))
    check("[6b] 复用之后几乎不再新建连接", misses <= 1, misses)
    print(f"    连接池 hits+{hits} misses+{misses} idle={c1.get('idle')} "
          f"ttl={c1.get('ttl')} keepalive={c1.get('keepalive')}")

    # ---- [7] 连接池的安全阀：上游说 Connection: close 时绝不能还回池子
    probe = r'''
import importlib.util, json, os, sys
spec = importlib.util.spec_from_file_location("gwprobe", r"%s")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class RespClose:
    will_close = True

class RespKeep:
    will_close = False

class FakeConn:
    def __init__(self):
        self.sock = object()
        self.closed = False
    def close(self):
        self.closed = True

out = {}
# a) 上游说 Connection: close → 关掉，不进池
p = m.ConnPool(max_idle=4, ttl=60)
c = FakeConn()
m._ConnLease(p, ("k",), c, False).keep(RespClose())
out["close_conn_closed"] = c.closed
out["close_pool_idle"] = p.stats()["idle"]
# b) 上游 keep-alive → 进池，能被下一次租到
p2 = m.ConnPool(max_idle=4, ttl=60)
c2 = FakeConn()
k2 = p2._key("https", "x", 1)
m._ConnLease(p2, k2, c2, False).keep(RespKeep())
out["keep_pool_idle"] = p2.stats()["idle"]
lease2 = p2.lease("https", "x", 1, 5)
out["reused"] = lease2.reused
out["same_conn"] = lease2.conn is c2
# c) 出错路径 → drop() 必须关掉
p3 = m.ConnPool(max_idle=4, ttl=60)
c3 = FakeConn()
m._ConnLease(p3, ("k",), c3, False).drop()
out["drop_closed"] = c3.closed
out["drop_pool_idle"] = p3.stats()["idle"]
print(json.dumps(out))
''' % os.path.join(HERE, "server.py")
    pr = subprocess.run([PY, "-c", probe], capture_output=True, text=True,
                        encoding="utf-8", errors="replace",
                        env={**os.environ, **gw_env()})
    try:
        r7 = json.loads((pr.stdout or "").strip().splitlines()[-1])
    except Exception:
        r7 = {}
        print("    probe stdout:", (pr.stdout or "")[:300])
        print("    probe stderr:", (pr.stderr or "")[:300])
    check("[7] 上游 Connection: close → 连接关掉且不进池",
          r7.get("close_conn_closed") is True and r7.get("close_pool_idle") == 0, r7)
    check("[7b] 上游 keep-alive → 进池且下一次能原样租到",
          r7.get("keep_pool_idle") == 1 and r7.get("reused") is True
          and r7.get("same_conn") is True, r7)
    check("[7c] 出错路径 drop() 关连接、不进池",
          r7.get("drop_closed") is True and r7.get("drop_pool_idle") == 0, r7)

    print()
    print("==== verdict:", "PASS ====" if ok else "FAIL ====")
    return 0 if ok else 1


if __name__ == "__main__":
    try:
        rc = main()
    finally:
        for p in PROCS:
            try:
                p.terminate()
                p.wait(timeout=5)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass
    sys.exit(rc)
