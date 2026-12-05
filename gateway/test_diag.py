#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""AI 诊断面（/admin/diag/*）：统计口径、报错分类、rid 闭环、自检。

这块接口是给「调用方不是人」用的 —— 脚本 / agent / 另一个模型拿到一个 5xx
之后，要能自己问清三件事，而不是去 grep 日志：

  1. 现在什么状况              GET /admin/diag
  2. 这类错误多少、从何时开始   GET /admin/diag/errors?window=1h
  3. 哪把 key 在拖后腿          GET /admin/diag/stats?group=key

所以这里检查的不是「能不能返回 JSON」，而是：

  · 统计口径对不对：窗口过滤、成功率、分位、分桶求和、分组排序；
  · 报错能不能归并：上游错误消息里带 request id，原样分组会变成「每条都是新错误」；
  · rid 能不能闭环：下游拿到的 X-Request-Id / 错误体里的 request_id，
    必须能在 /admin/diag/request?rid= 查回同一条记录。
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
MOCK_PORT = 8794
GW_PORT = 8890
TMP = os.path.join(HERE, "_test_diag")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
BAD = os.path.join(TMP, "bad_bodies.jsonl")
ADMIN = "diag-test-token"

PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
fails = []

# 造一份已知答案的请求日志。ts 用相对现在的时间，窗口过滤才有意义。
K1 = "K1AAAAaa…1111"
K2 = "K2BBBBbb…2222"
FIXTURE = [
    # (多久以前, path, model, status, ok, seconds, key, err, usage)
    (60,    "/v1/chat/completions", "m1", 200, True, 1.5, K1, "", (100, 50, 150, 10)),
    (120,   "/v1/chat/completions", "m1", 401, False, 0.4, K1,
     "Unauthorized. (request id: 20261201081106565245784rDVSFUyM)", None),
    (180,   "/v1/chat/completions", "m1", 401, False, 0.5, K1,
     "Unauthorized. (request id: 20261201081208610988100xZ0jNf5Y)", None),
    (240,   "/v1/chat/completions", "m2", 504, False, 12.0, K2,
     "all keys failed: TimeoutError: The read operation timed out", None),
    (300,   "/v1/chat/completions", "m2", 429, False, 0.1, K2,
     "pool exhausted: 所有 key 均在冷却中，86256s 后恢复", None),
    (360,   "/v1/responses", "m2", 403, False, 0.05, K2,
     "model_not_allowed (free only)", None),
    (420,   "/v1/chat/completions", "m2", 200, True, 62.0, K2, "", (200, 80, 280, 0)),
    (480,   "/v1/chat/completions", "m1", 499, False, 3.0, K1, "client disconnected", None),
    (540,   "/v1/chat/completions", "m1", 400, False, 0.2, K1,
     "serde: missing field `messages`", None),
    (5400,  "/v1/chat/completions", "m3", 200, True, 2.0, K1, "", (10, 5, 15, 0)),
]
# 1h 窗口里应该是 9 条（最后那条 5400s 前的不算），其中 2 条成功、7 条失败
N_1H, N_OK_1H, N_BAD_1H = 9, 2, 7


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
        except urllib.error.HTTPError:
            return True
        except Exception:
            time.sleep(0.3)
    return False


def call(port, path, body=None, token=ADMIN, headers=None, timeout=30):
    url = f"http://127.0.0.1:{port}{path}"
    h = dict(headers or {})
    if token:
        h["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET", headers=h)
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace"), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace"), dict(e.headers)


def diag(port, path, **kw):
    st, txt, hdr = call(port, path, **kw)
    try:
        return st, json.loads(txt), hdr
    except Exception:
        return st, {"_raw": txt[:400]}, hdr


def _at(ts):
    try:
        return time.strftime("%m-%d %H:%M:%S", time.localtime(float(ts)))
    except Exception:
        return str(ts)


def gw_env(**kw):
    e = {"PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
         "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
         "TOKENS_FILE": TOKENS, "REQ_FILE": REQ, "BAD_BODY_FILE": BAD,
         "PROXY": "", "PROXY_FILE": os.path.join(TMP, "proxy.json"),
         "ADMIN_TOKEN": ADMIN, "KEY_LIMIT": "10", "COOLDOWN": "86400",
         "DEBUG_BODY": "1"}
    e.update(kw)
    return e


def write_fixture():
    now = time.time()
    rows = []
    for ago, path, model, status, ok, secs, key, err, usage in FIXTURE:
        ts = now - ago
        rec = {"path": path, "model": model, "status": status, "ok": ok,
               "stream": False, "seconds": secs, "has_usage": bool(usage),
               "key": key, "err": err, "ts": ts,
               "at": time.strftime("%H:%M:%S", time.localtime(ts)),
               "rid": "rFX%03d" % len(rows)}
        p, c, t, ca = usage or (0, 0, 0, 0)
        rec.update({"prompt_tokens": p, "completion_tokens": c,
                    "total_tokens": t, "cached_tokens": ca})
        rows.append(rec)
    with open(REQ, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    # 坏请求体样本：一条短、一条长（用来验截断）
    with open(BAD, "w", encoding="utf-8") as f:
        f.write(json.dumps({"ts": "2026-12-04 10:00:00", "path": "/v1/chat/completions",
                            "problem": "chat messages", "error": "missing field",
                            "bytes": 40, "body": '{"model":"x","messages":[]}'},
                           ensure_ascii=False) + "\n")
        f.write(json.dumps({"ts": "2026-12-04 10:01:00", "path": "/v1/responses",
                            "problem": "responses input", "error": "invalid type",
                            "bytes": 2000, "body": "A" * 2000},
                           ensure_ascii=False) + "\n")
    return rows


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-dddd1111"}, {"api_key": "sk-eeee2222"}]}, f)
    for p in (STATE, POLICY, TOKENS):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0,
                   "cache_mode": "pass"}, f)
    # 有对外 key 才会走鉴权分支（也顺带让 selftest 的 tokens 项为真）
    with open(TOKENS, "w", encoding="utf-8") as f:
        json.dump({"tokens": ["sk-dddd1111"]}, f)
    fixture = write_fixture()

    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], gw_env())
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock not ready"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway not ready"
    print(f"[1] ready（日志 {len(fixture)} 条）")

    # ---- 鉴权 + 错误体里带 request_id（AI 拿到 401 也要能顺着查）
    st, j, hdr = diag(GW_PORT, "/admin/diag", token="")
    rid = j.get("error", {}).get("request_id") or ""
    ok = (st == 401 and rid and hdr.get("X-Request-Id") == rid
          and j.get("error", {}).get("lookup") == f"/admin/diag/request?rid={rid}")
    print(f"[2] 无 token: status={st} request_id={rid} "
          f"lookup={j.get('error', {}).get('lookup')} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"auth error body should carry request_id: {st} {j}")

    # ---- help：AI 靠这份清单发现接口
    st, j, _ = diag(GW_PORT, "/admin/diag/help")
    paths = [e.get("path") for e in (j.get("endpoints") or [])]
    ok = (st == 200 and "/admin/diag" in paths and "/admin/diag/stats" in paths
          and "/admin/diag/errors" in paths and "/admin/diag/selftest" in paths
          and "request_id" in (j.get("conventions") or {}))
    print(f"[3] help: status={st} endpoints={len(paths)} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"help incomplete: {paths}")

    # ---- 总览：verdict + problems + next
    st, j, _ = diag(GW_PORT, "/admin/diag")
    codes = [p.get("code") for p in (j.get("problems") or [])]
    ok = (st == 200 and j.get("verdict") in ("healthy", "degraded", "error")
          and isinstance(j.get("next"), list) and j.get("next")
          and (j.get("pool") or {}).get("keys") == 2
          and "last_15m" in (j.get("traffic") or {})
          and "last_1h" in (j.get("traffic") or {}))
    print(f"[4] overview: verdict={j.get('verdict')} problems={codes} "
          f"next={len(j.get('next') or [])} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"overview shape wrong: {json.dumps(j, ensure_ascii=False)[:300]}")

    # ---- 统计口径：1h 窗口
    st, j, _ = diag(GW_PORT, "/admin/diag/stats?window=1h")
    t = j.get("totals") or {}
    tok = j.get("tokens") or {}
    ok = (st == 200 and t.get("requests") == N_1H and t.get("ok") == N_OK_1H
          and t.get("failed") == N_BAD_1H
          and abs(t.get("success_rate", 0) - round(N_OK_1H * 100.0 / N_1H, 1)) < 0.05
          and tok.get("prompt_tokens") == 300 and tok.get("completion_tokens") == 130
          and tok.get("cached_tokens") == 10)
    print(f"[5] stats 1h: req={t.get('requests')} ok={t.get('ok')} "
          f"failed={t.get('failed')} rate={t.get('success_rate')} "
          f"prompt={tok.get('prompt_tokens')} cached={tok.get('cached_tokens')} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"stats 1h totals wrong: {t} {tok}")

    # ---- 分位：p50 <= p90 <= p99 <= max，且 max 就是最慢那条
    p50, p90, p99, mx = (t.get("p50"), t.get("p90"), t.get("p99"), t.get("max"))
    slow = (j.get("slowest") or [{}])[0]
    ok = (p50 <= p90 <= p99 <= mx and mx == 62.0 and slow.get("seconds") == 62.0
          and slow.get("model") == "m2")
    print(f"[6] 分位: p50={p50} p90={p90} p99={p99} max={mx} "
          f"slowest={slow.get('seconds')}s/{slow.get('model')} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"percentiles wrong: {p50} {p90} {p99} {mx} slowest={slow}")

    # ---- 时间线分桶求和必须等于请求数
    tl = j.get("timeline") or []
    ok = (len(tl) == 12 and sum(b.get("requests", 0) for b in tl) == N_1H
          and sum(b.get("ok", 0) for b in tl) == N_OK_1H)
    print(f"[7] timeline: buckets={len(tl)} sum_req={sum(b.get('requests', 0) for b in tl)} "
          f"sum_ok={sum(b.get('ok', 0) for b in tl)} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"timeline does not sum up: {tl}")

    # ---- 窗口过滤：2m 只该剩 1 条；all 是全部 fixture；scope=all 才看得到管理面失败
    st2, j2, _ = diag(GW_PORT, "/admin/diag/stats?window=2m")
    st3, j3, _ = diag(GW_PORT, "/admin/diag/stats?window=all")
    st4, j4, _ = diag(GW_PORT, "/admin/diag/stats?window=1h&scope=all")
    n2 = (j2.get("totals") or {}).get("requests")
    n3 = (j3.get("totals") or {}).get("requests")
    n4 = (j4.get("totals") or {}).get("requests")
    ok = (n2 == 1 and n3 == len(FIXTURE) and n4 == N_1H + 1
          and (j2.get("filters") or {}).get("scope") == "v1"
          and (j4.get("filters") or {}).get("scope") == "all")
    print(f"[8] 窗口/scope: 2m={n2} all={n3} 1h+scope=all={n4}（多出来的那条是 [2] 的 401）"
          f" -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"window/scope filter wrong: 2m={n2} all={n3} all_scope={n4}")

    # ---- 分组：K1 是失败最多的那把（1h 内 5 次调用、4 次失败）
    st, j, _ = diag(GW_PORT, "/admin/diag/stats?window=1h&group=key&top=5")
    g = (j.get("by_group") or [{}])[0]
    ok = (st == 200 and j.get("group") == "key" and g.get("group") == K1
          and g.get("failed") == 4 and g.get("requests") == 5)
    print(f"[9] group=key: top={g.get('group')} req={g.get('requests')} "
          f"failed={g.get('failed')} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"group=key wrong: {g}")

    # ---- 报错分类：每一类都得对得上
    st, j, _ = diag(GW_PORT, "/admin/diag/errors?window=1h")
    want = {"upstream_auth": 2, "timeout": 1, "pool": 1, "policy": 1,
            "client_gone": 1, "shape": 1}
    got = j.get("by_kind") or {}
    ok = (st == 200 and j.get("failed") == N_BAD_1H and j.get("matched") == N_BAD_1H
          and all(got.get(k) == v for k, v in want.items()))
    print(f"[10] errors by_kind: {got} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"by_kind wrong: got={got} want={want}")

    # ---- 归并：两条只差 request id 的 401 必须合成一条
    bm = j.get("by_message") or []
    merged = [m for m in bm if m.get("count") == 2]
    ok = (len(merged) == 1 and "request id" in merged[0].get("message", "")
          and merged[0].get("statuses", {}).get("401") == 2
          and merged[0].get("sample_rid"))
    print(f"[11] by_message 归并: {[(m.get('count'), m.get('message')[:42]) for m in bm[:3]]} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"by_message merge wrong: {bm[:3]}")

    # ---- kind 过滤
    st, j, _ = diag(GW_PORT, "/admin/diag/errors?window=1h&kind=upstream_auth")
    rows = j.get("rows") or []
    ok = (st == 200 and j.get("matched") == 2 and len(rows) == 2
          and all(r.get("kind") == "upstream_auth" for r in rows))
    print(f"[12] kind 过滤: matched={j.get('matched')} rows={len(rows)} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"kind filter wrong: {j.get('matched')} {rows}")

    # ---- 每行都带 kind + hint（AI 不用自己再判一遍）
    ok = all(r.get("kind") for r in rows) and (j.get("kind_hint") or {}).get("upstream_auth")
    print(f"[13] 行内 kind/hint: kind_hint={bool((j.get('kind_hint') or {}).get('upstream_auth'))} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append("rows should carry kind and kind_hint")

    # ---- 按 rid 查单条（命中 / 未命中）
    st, j, _ = diag(GW_PORT, "/admin/diag/request?rid=rFX001")
    hit = (j.get("request") or {})
    # 启动时 load_history 会把日志读进内存，所以命中的可能是 memory 也可能是 log
    ok = (st == 200 and j.get("ok") and hit.get("status") == 401
          and hit.get("kind") == "upstream_auth"
          and j.get("source") in ("memory", "log"))
    st2, j2, _ = diag(GW_PORT, "/admin/diag/request?rid=nope-nope")
    ok2 = (st2 == 200 and j2.get("ok") is False and "没有" in (j2.get("error") or ""))
    print(f"[14] request?rid=: hit={hit.get('status')}/{hit.get('kind')} "
          f"miss_ok={j2.get('ok')} -> {'OK' if (ok and ok2) else 'FAIL'}")
    if not ok or not ok2:
        fails.append(f"rid lookup wrong: hit={j} miss={j2}")

    # ---- 坏请求体样本：长 body 要截断，full=1 不截断
    st, j, _ = diag(GW_PORT, "/admin/diag/bad-bodies")
    r0 = (j.get("rows") or [{}])[0]
    ok = (st == 200 and j.get("count") == 2 and j.get("debug_body") is True
          and r0.get("body_len") == 2000 and len(r0.get("body") or "") == 1201)
    st2, j2, _ = diag(GW_PORT, "/admin/diag/bad-bodies?full=1")
    r2 = (j2.get("rows") or [{}])[0]
    ok2 = len(r2.get("body") or "") == 2000
    print(f"[15] bad-bodies: count={j.get('count')} len={r0.get('body_len')} "
          f"trunc={len(r0.get('body') or '')} full={len(r2.get('body') or '')} "
          f"-> {'OK' if (ok and ok2) else 'FAIL'}")
    if not ok or not ok2:
        fails.append(f"bad-bodies wrong: {j} {j2}")

    # ---- 自检：各项都在，且上游可达
    st, j, _ = diag(GW_PORT, "/admin/diag/selftest")
    names = {c.get("name"): c for c in (j.get("checks") or [])}
    need = {"pool", "keys_file", "policy_writable", "upstream", "tokens",
            "conn_pool", "reqlog", "workers"}
    ok = (st == 200 and need <= set(names) and names["upstream"]["ok"] is True
          and names["pool"]["ok"] is True and names["tokens"]["ok"] is True
          and names["policy_writable"]["ok"] is True)
    print(f"[16] selftest: passed={j.get('passed')} failed={j.get('failed')} "
          f"upstream_ms={names.get('upstream', {}).get('detail', {}).get('connect_ms')} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"selftest wrong: {json.dumps(j, ensure_ascii=False)[:400]}")

    # ---- probe=1：真打一次上游
    st, j, _ = diag(GW_PORT, "/admin/diag/selftest?probe=1")
    probe = next((c for c in (j.get("checks") or []) if c.get("name") == "upstream_probe"), {})
    ok = st == 200 and probe.get("ok") is True
    print(f"[17] selftest?probe=1: probe_ok={probe.get('ok')} "
          f"detail={probe.get('detail')} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"probe failed: {probe}")

    # ---- POST 也收（AI 更喜欢发 JSON body）
    st, j, _ = diag(GW_PORT, "/admin/diag/stats", body={"window": "1h", "group": "model"})
    ok = st == 200 and (j.get("totals") or {}).get("requests") == N_1H
    print(f"[18] POST /admin/diag/stats: status={st} "
          f"req={(j.get('totals') or {}).get('requests')} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"POST stats wrong: {st} {j}")

    # ---- 未知子路径要 404，别静默回总览
    st, j, _ = diag(GW_PORT, "/admin/diag/nope")
    ok = st == 404 and "/admin/diag/help" in (j.get("error", {}).get("message") or "")
    print(f"[19] 未知子路径: status={st} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"unknown subpath should 404: {st} {j}")

    # ---- rid 闭环：下游自己带 X-Request-Id，网关要沿用并记进日志
    my_rid = "ai-check-0001"
    st, txt, hdr = call(GW_PORT, "/v1/chat/completions",
                        {"model": "mock-model", "messages": [{"role": "user", "content": "hi"}]},
                        token="sk-dddd1111", headers={"X-Request-Id": my_rid})
    echoed = hdr.get("X-Request-Id")
    st2, j2, _ = diag(GW_PORT, "/admin/diag/request?rid=" + my_rid)
    rec = j2.get("request") or {}
    ok = (st == 200 and echoed == my_rid and j2.get("ok") is True
          and rec.get("path") == "/v1/chat/completions" and rec.get("ok") is True
          and j2.get("source") == "memory")
    # 上游也带了一个 X-Request-Id（mock 里写死的），必须被丢掉，不能两个一起发给下游
    leaked = "upstream-rid" in str(echoed or "")
    print(f"[20] rid 闭环: status={st} echo={echoed} found={j2.get('ok')} "
          f"source={j2.get('source')} 上游 rid 泄漏={leaked} -> "
          f"{'OK' if (ok and not leaked) else 'FAIL'}")
    if not ok or leaked:
        fails.append(f"rid roundtrip broken: {st} {echoed} leak={leaked} {j2}")

    # ---- 新请求要出现在统计里（缓存不能把新数据挡住）
    st, j, _ = diag(GW_PORT, "/admin/diag/stats?window=5m")
    n = (j.get("totals") or {}).get("requests")
    st2, j2, _ = diag(GW_PORT, "/admin/diag/errors?window=5m&rid=" + my_rid)
    ok2 = st2 == 200 and j2.get("matched") == 0      # 这次是成功的，不该出现在失败里
    # 5m 窗口 = fixture 里 300s 内的那几条 + 刚才这条（管理面的 401 不算，scope=v1）
    want_n = sum(1 for ago, *_ in FIXTURE if ago < 300) + 1
    ok = st == 200 and n == want_n and ok2
    print(f"[21] 新请求进统计: 5m req={n}（应为 {want_n}）"
          f" 失败里没有它={j2.get('matched') == 0} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"fresh request not visible: n={n} want={want_n} {j2.get('matched')}")

    # ---- 连接说明 /ai.md：服务端实时拼，带密钥，地址按 Host 头自适应
    import http.client
    st, md, hdr = call(GW_PORT, "/ai.md")
    tok_in = "sk-dddd1111" in md
    ok = (st == 200 and "markdown" in (hdr.get("Content-Type") or "")
          and tok_in and "## 四、诊断接口" in md and "## 八、系统提示词" in md
          and f"http://127.0.0.1:{GW_PORT}" in md)
    print(f"[22] /ai.md: status={st} ct={hdr.get('Content-Type')} bytes={len(md)} "
          f"含密钥={tok_in} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"/ai.md wrong: {st} {hdr.get('Content-Type')} {md[:200]}")

    # Host 头换了，文档里的地址要跟着换（同一个进程服务本机和公网）
    conn = http.client.HTTPConnection("127.0.0.1", GW_PORT, timeout=15)
    conn.request("GET", "/ai.md", headers={"Host": "gw.example.test:8443"})
    r = conn.getresponse()
    md2 = r.read().decode("utf-8", "replace")
    conn.close()
    # 只认「地址 / base_url 这两行跟着 Host 走」，不去扫整段正文 ——
    # 正文里本来就会提到出口代理之类带 127.0.0.1 的东西（代理行一出现就误报）。
    ok = (r.status == 200
          and "| 地址 | `http://gw.example.test:8443` |" in md2
          and "`http://gw.example.test:8443/v1`" in md2)
    print(f"[23] /ai.md 按 Host 自适应: status={r.status} "
          f"含 gw.example.test:8443={('http://gw.example.test:8443' in md2)} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"/ai.md host derivation wrong: {md2[:300]}")

    # /admin/diag/connect.md 是同一份，但走鉴权
    st, md3, _ = call(GW_PORT, "/admin/diag/connect.md")
    st4, _, _ = call(GW_PORT, "/admin/diag/connect.md", token="")
    ok = st == 200 and "TR2API 网关" in md3 and st4 == 401
    print(f"[24] /admin/diag/connect.md: 有token={st} 无token={st4} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"connect.md auth wrong: {st} {st4}")

    # help 里要能发现 /ai.md（agent 先拉 help 才知道有这个）
    st, j, _ = diag(GW_PORT, "/admin/diag/help")
    paths = [e.get("path") for e in (j.get("endpoints") or [])]
    ok = st == 200 and "/ai.md" in paths and "connect_md" in (j.get("conventions") or {})
    print(f"[25] help 里发现 /ai.md: {'/ai.md' in paths} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"help should list /ai.md: {paths}")

    # ---- window=all 的 since 不能是 1970（否则时间线把 56 年压进 12 个桶，全落最后一格）
    st, j, _ = diag(GW_PORT, "/admin/diag/stats?window=all")
    since = j.get("since") or 0
    tl = j.get("timeline") or []
    nonempty = sum(1 for b in tl if b.get("requests"))
    oldest = time.time() - max(ago for ago, *_ in FIXTURE)
    ok = (st == 200 and since > 1.6e9 and abs(since - oldest) < 120 and nonempty >= 3)
    print(f"[26] window=all: since={_at(since)} 非空桶={nonempty} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"window=all since wrong: {since} vs {oldest}, buckets={nonempty}")

    # ---- 死上游必须报红。make_conn 只构造对象不握手，漏掉 connect() 这个检查会永远绿
    DEAD_PORT = 8888
    dead_env = gw_env()
    dead_env.update({"PORT": str(DEAD_PORT), "UPSTREAM": "http://127.0.0.1:1",
                     "STATE_FILE": os.path.join(TMP, "state_dead.json"),
                     "REQ_FILE": os.path.join(TMP, "req_dead.jsonl"),
                     "BAD_BODY_FILE": os.path.join(TMP, "bad_dead.jsonl"),
                     "HEALTH_WARMUP": "999"})
    start([os.path.join(HERE, "server.py"), str(DEAD_PORT)], dead_env)
    assert wait(f"http://127.0.0.1:{DEAD_PORT}/health"), "dead-upstream gateway not ready"
    st, j, _ = diag(DEAD_PORT, "/admin/diag/selftest")
    up = next((c for c in (j.get("checks") or []) if c.get("name") == "upstream"), {})
    err = str((up.get("detail") or {}).get("error") or "")
    ok = st == 200 and up.get("ok") is False and err and j.get("verdict") == "error"
    print(f"[27] 死上游必须报红: upstream.ok={up.get('ok')} verdict={j.get('verdict')} "
          f"err={err[:44]} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"dead upstream should be reported: {up} verdict={j.get('verdict')}")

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
