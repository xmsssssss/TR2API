#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""第二批回归：流式总预算 / 首字延迟(ttft) / 超时归因。

三条都来自线上实测：
  · 一条流能跑 1215s —— 预算只在「两次尝试之间」检查，流一旦开始就没有上界；
  · p95 143~174s 却分不清「上游迟迟不开口」和「上游吐字慢」—— 日志里只有总时长；
  · 1395 把 key 的 last_error 全是 "The read operation timed out" ——
    明明是出口链路在抖，却被记成了这些 key 的问题。

跑法：python gateway/test_budget.py    （固定端口 8793 / 8891，先确保没被占用）
"""
import json
import os
import shutil
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
TMP = os.path.join(HERE, "_test_budget")
if os.path.isdir(TMP):
    shutil.rmtree(TMP, ignore_errors=True)
os.makedirs(TMP, exist_ok=True)

MOCK_PORT = 8793
GW_PORT = 8891

KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
ADMIN = "budget-test-token"
CALLER = "sk-tr-budget-test-0001"

# 流式总预算：上游的 slow 模型是 5 帧 × 1.2s = 6s，预算压到 3s 必被掐。
BUDGET = 3

fails = []
PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def check(name, ok, detail=""):
    print(("  PASS  " if ok else "  FAIL  ") + name + (("  " + str(detail)) if detail else ""))
    if not ok:
        fails.append(name)


def eq(name, got, want):
    check(name, got == want, f"got={got!r} want={want!r}")


# ---------------------------------------------------------------- 纯函数部分
os.environ["DATA_DIR"] = TMP
os.environ["KEYS_FILE"] = KEYS
os.environ["STATE_FILE"] = STATE
os.environ["POLICY_FILE"] = POLICY
os.environ["TOKENS_FILE"] = TOKENS
os.environ["REQ_FILE"] = REQ
os.environ["GATEWAY_TOKEN"] = ""
os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
with open(KEYS, "w", encoding="utf-8") as f:
    json.dump({"keys": [{"api_key": "sk-mock-key-1"}]}, f)

sys.path.insert(0, HERE)
import server as gw            # noqa: E402

print("[1] 网络层失败的判定：这些不该记到 key 头上")
check("ConnectionResetError", gw._is_net_error(ConnectionResetError("boom")))
check("BrokenPipeError", gw._is_net_error(BrokenPipeError("boom")))
check("SSLError", gw._is_net_error(ssl.SSLError("EOF occurred in violation of protocol")))
check("TimeoutError", gw._is_net_error(TimeoutError("The read operation timed out")))
_conn_err = ConnectionRefusedError("refused")
_conn_err.errno = 111
check("errno=ECONNREFUSED", gw._is_net_error(_conn_err))
check("参数错误不算网络问题", not gw._is_net_error(ValueError("top_p out of range")))
check("普通 OSError(errno=0) 不算", not gw._is_net_error(OSError("oops")))

print("[2] Pool：neterr 与 errors 分离，超时不污染 last_error")
gw.STATE_FILE = STATE
pool = gw.Pool(["sk-aaa"], limit=1)
s0 = pool.states[0]
pool.note_neterr(s0, "TimeoutError: The read operation timed out")
eq("neterr 累计 1", s0.neterr, 1)
eq("errors 不动", s0.errors, 0)
eq("last_error 不被污染", s0.last_error, "")
check("last_net_error 单独留痕", s0.last_net_error.startswith("TimeoutError"), s0.last_net_error)
pool.mark_error(s0, "upstream error: HTTP 500")
eq("真上游错误仍进 errors", s0.errors, 1)
eq("neterr 保持 1", s0.neterr, 1)
snap = s0.snapshot()
check("snapshot 暴露 neterr", snap.get("neterr") == 1 and "last_net_error" in snap, snap.get("neterr"))
st_ = pool.stats()
check("stats 含 stream_cut / stream_over_budget",
      {"stream_cut", "stream_over_budget"} <= set(st_), sorted(st_)[:6])
pool.revive(s0)
eq("revive 清掉 last_net_error", s0.last_net_error, "")

# ---------------------------------------------------------------- 端到端部分
def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    lf = open(os.path.join(TMP, "sub_%d.log" % len(PROCS)), "wb")
    p = subprocess.Popen([PY] + args, env=e, stdout=lf, stderr=subprocess.STDOUT)
    p._lf = lf
    PROCS.append(p)
    return p


def wait(url, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            OPENER.open(url, timeout=2).read()
            return True
        except Exception:
            time.sleep(0.3)
    return False


def call(path, body=None, timeout=60, auth=None):
    url = f"http://127.0.0.1:{GW_PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    hdr = {"Content-Type": "application/json"}
    if auth:
        hdr["Authorization"] = "Bearer " + auth
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET",
                                 headers=hdr)
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode(), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(), dict(e.headers)


def rows_from_log():
    """直接读请求日志：比拼 diag 的返回结构稳，也顺便验证字段真落盘了。"""
    out = []
    if not os.path.exists(REQ):
        return out
    with open(REQ, encoding="utf-8") as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(json.loads(ln))
            except Exception:
                pass
    return out


def stop_all():
    for p in PROCS:
        try:
            p.terminate()
            p.wait(timeout=5)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass
    PROCS.clear()


print("[3] 端到端：流式撞总预算 → 截断收尾（不再无限拖）")
with open(POLICY, "w", encoding="utf-8") as f:
    json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0}, f)
with open(TOKENS, "w", encoding="utf-8") as f:
    json.dump({"tokens": [{"token": CALLER, "note": "budget",
                           "created_at": "2026-12-12T00:00:00", "uses": 0,
                           "last_used": None, "cache_ratio": None}]}, f)
try:
    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)])
    start([os.path.join(HERE, "server.py")], {
        "PORT": str(GW_PORT), "HOST": "127.0.0.1",
        "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "DATA_DIR": TMP, "KEYS_FILE": KEYS, "STATE_FILE": STATE,
        "POLICY_FILE": POLICY, "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "ADMIN_TOKEN": ADMIN,
        "UPSTREAM_DEADLINE": str(BUDGET),
        "HEALTH_INTERVAL": "3600", "HEALTH_WARMUP": "0",
        "CONTEXT_PRECHECK": "0", "BLOCK_PATHS": "",
    })
    check("gateway 起来了", wait(f"http://127.0.0.1:{GW_PORT}/health"))

    t = time.time()
    st, body, hdr = call("/v1/chat/completions",
                         {"model": "m-slow", "stream": True,
                          "messages": [{"role": "user", "content": "hi"}],
                          "max_tokens": 32}, timeout=30, auth=CALLER)
    elapsed = time.time() - t
    eq("HTTP 200（流已经开始了，只能按截断收）", st, 200)
    check(f"在预算处被掐断（{elapsed:.2f}s < 5.5s，上游本来要 6s）", elapsed < 5.5, f"{elapsed:.2f}s")
    check("真的转发过内容（不是一开始就空）", '"content"' in body or "tok0" in body, body[:80])
    flat = body.replace(" ", "")
    check("补的是 finish_reason=length（截断语义）", '"finish_reason":"length"' in flat, flat[-120:])
    check("chunked 正常收尾（有 [DONE]）", "[DONE]" in body)
    rid = hdr.get("X-Request-Id")
    check("回带 X-Request-Id", bool(rid), rid)

    time.sleep(1.2)
    row = next((r for r in rows_from_log() if r.get("rid") == rid), None)
    check("日志里落了一行", row is not None, rid)
    if row:
        check("finish 标记 budget（跟「上游断气」区分开）",
              "budget" in str(row.get("finish")), row.get("finish"))
        eq("这条按 200 记（下游确实拿到了内容）", row.get("status"), 200)
        check("记了 ttft", isinstance(row.get("ttft"), (int, float)), row.get("ttft"))
        eq("没 usage 的原因记成「截断发生在 usage 帧之前」",
           row.get("usage_missing"), "stream_cut_before_usage")

    st, body, _ = call("/admin/diag/stats?window=5m", auth=ADMIN)
    tot = (json.loads(body).get("totals") or {})
    check("totals.stream_over_budget ≥ 1", tot.get("stream_over_budget", 0) >= 1,
          tot.get("stream_over_budget"))
    check("totals.stream_cut 也记了这一条", tot.get("stream_cut", 0) >= 1,
          tot.get("stream_cut"))
    hint = " ".join(json.loads(body).get("hints") or [])
    check("hints 里点名总预算", "总预算" in hint or "截断" in hint, hint[:100])

    print("[4] 端到端：ttft 进了统计（总时长与首字分开看）")
    st, body, hdr2 = call("/v1/chat/completions",
                          {"model": "m-fast", "stream": True,
                           "messages": [{"role": "user", "content": "hi"}],
                           "max_tokens": 32}, timeout=30, auth=CALLER)
    eq("正常流式 200", st, 200)
    time.sleep(1.2)
    rid2 = hdr2.get("X-Request-Id")
    row2 = next((r for r in rows_from_log() if r.get("rid") == rid2), None)
    check("这条也记了 ttft", bool(row2) and isinstance(row2.get("ttft"), (int, float)),
          row2 and row2.get("ttft"))
    if row2 and isinstance(row2.get("ttft"), (int, float)):
        check("ttft 小（上游立刻开口）", row2["ttft"] < 2.0, row2["ttft"])
        check("ttft ≤ 总时长", row2["ttft"] <= row2.get("seconds", 0) + 0.001,
              f'{row2["ttft"]} vs {row2.get("seconds")}')
        check("上游没给 finish_reason → 我们补了帧", str(row2.get("finish") or "").startswith("finish="),
              row2.get("finish"))
    check("这条有 usage，不该写 usage_missing", not row2.get("usage_missing"),
          row2.get("usage_missing"))

    st, body, _ = call("/admin/diag/stats?window=5m", auth=ADMIN)
    d = json.loads(body)
    tot = d.get("totals") or {}
    check("totals.ttft_sample ≥ 1", tot.get("ttft_sample", 0) >= 1, tot.get("ttft_sample"))
    check("totals.ttft_p50 是数字", isinstance(tot.get("ttft_p50"), (int, float)),
          tot.get("ttft_p50"))
    tl = d.get("timeline") or []
    check("timeline 每个桶都带 ttft_p50", tl and all("ttft_p50" in b for b in tl),
          len(tl))

    print("[5] 端到端：没有 usage 时记下原因（不是只丢一个计数）")
    st, body, _ = call("/v1/models", auth=CALLER)
    eq("/v1/models 200", st, 200)
    time.sleep(1.0)
    mrow = next((r for r in rows_from_log() if str(r.get("path", "")).startswith("/v1/models")),
                None)
    check("models 这一行也落盘了", bool(mrow), mrow and mrow.get("path"))
    if mrow:
        eq("models 本来就没有 usage → not_applicable",
           mrow.get("usage_missing"), "not_applicable")
        eq("models 这一条没有 usage（本来就该没有）", mrow.get("has_usage"), False)
    st, body, _ = call("/admin/diag/stats?window=5m&group=no_usage", auth=ADMIN)
    d = json.loads(body)
    eq("group=no_usage 被接受", d.get("group"), "no_usage")
    grp = {g.get("group"): g.get("requests") for g in d.get("by_group") or []}
    check("按原因分组里有 not_applicable", "not_applicable" in grp, grp)
    check("按原因分组里有截断", "stream_cut_before_usage" in grp, grp)
    check("totals.no_usage_by 同源", "not_applicable" in
          (d.get("totals") or {}).get("no_usage_by", {}),
          (d.get("totals") or {}).get("no_usage_by"))

    print("[6] 端到端：上游卡死 → 504，但不算这把 key 的错")
    st, body, _ = call("/v1/chat/completions",
                       {"model": "m-stall", "stream": True,
                        "messages": [{"role": "user", "content": "hi"}],
                        "max_tokens": 8}, timeout=20, auth=CALLER)
    check("卡死 → 504（或 502）", st in (502, 504), st)
    time.sleep(1.0)
    st, body, _ = call("/admin/diag", auth=ADMIN)
    di = json.loads(body)
    prow = ((di.get("pool_offenders") or [{}])[0])
    check("这把 key 出现在 pool_offenders（只按 errors 筛会漏掉它）",
          bool(prow.get("key")), prow.get("key"))
    eq("超时没进 errors", prow.get("errors"), 0)
    eq("last_error 保持空", prow.get("last_error"), "")
    check("超时记在 neterr 上", prow.get("neterr", 0) >= 1, prow.get("neterr"))
    check("last_net_error 写着超时", "timed out" in str(prow.get("last_net_error")).lower(),
          prow.get("last_net_error"))
    check("总览里 neterr_total ≥ 1", (di.get("pool") or {}).get("neterr_total", 0) >= 1,
          (di.get("pool") or {}).get("neterr_total"))
    check("problems 里点名网络层失败",
          any(p.get("code") == "network_errors" for p in di.get("problems") or []),
          [p.get("code") for p in di.get("problems") or []])
    check("/admin/diag 里 pool 计数器可读",
          isinstance((di.get("pool") or {}).get("stream_over_budget"), int),
          (di.get("pool") or {}).get("stream_over_budget"))
finally:
    stop_all()

print()
if fails:
    print("==== 失败 %d 项：%s ====" % (len(fails), ", ".join(fails)))
    sys.exit(1)
print("==== 结论： 全部通过 PASS ====")