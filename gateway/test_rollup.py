#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""分钟级 rollup 回归：长窗口统计不再受 DIAG_SCAN_LINES 上限影响。

背景（线上实测）：`window=24h` 的统计永远停在 `requests: 20000, cut: true` ——
原始日志按行 tail，24h 早就超过 2 万行，那个数字一直是不准的。
rollup 把每分钟压成一行（计数 + 固定桶直方图 + 按模型小计），一天 1440 行，
24h/7d 从它算。

跑法：python gateway/test_rollup.py   （固定端口 8794 / 8899）
"""
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
TMP = os.path.join(HERE, "_test_rollup")
if os.path.isdir(TMP):
    shutil.rmtree(TMP, ignore_errors=True)
os.makedirs(os.path.join(TMP, "gateway"), exist_ok=True)

MOCK_PORT = 8794
GW_PORT = 8899

KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
ROLLUP_FILE = os.path.join(TMP, "gateway", "stats-rollup.jsonl")
ADMIN = "rollup-test-token"
CALLER = "sk-tr-rollup-test-0001"

fails = []
PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def check(name, ok, detail=""):
    print(("  PASS  " if ok else "  FAIL  ") + name + (("  " + str(detail)) if detail else ""))
    if not ok:
        fails.append(name)


def eq(name, got, want):
    check(name, got == want, f"got={got!r} want={want!r}")


os.environ["DATA_DIR"] = TMP
os.environ["KEYS_FILE"] = KEYS
os.environ["STATE_FILE"] = STATE
os.environ["POLICY_FILE"] = POLICY
os.environ["TOKENS_FILE"] = TOKENS
os.environ["REQ_FILE"] = REQ
os.environ["ROLLUP_FILE"] = ROLLUP_FILE
os.environ["GATEWAY_TOKEN"] = ""
os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
with open(KEYS, "w", encoding="utf-8") as f:
    json.dump({"keys": [{"api_key": "sk-mock-key-1"}]}, f)

sys.path.insert(0, HERE)
import server as gw            # noqa: E402

NOW = time.time()
M1 = int((NOW - 120) // 60 * 60)      # 两分钟前那一分钟
M2 = M1 + 60


def rec(minute, ok=True, secs=1.0, model="m-one", ttft=None, finish="",
        has_usage=True, status=200, path="/v1/chat/completions", stream=True,
        usage_missing="", prompt=100, completion=10):
    r = {"ts": minute + 5, "path": path, "model": model, "status": status,
         "ok": ok, "stream": stream, "seconds": secs,
         "prompt_tokens": prompt, "completion_tokens": completion,
         "total_tokens": prompt + completion, "cached_tokens": 0,
         "has_usage": has_usage, "finish": finish, "err": "", "rid": "r-x"}
    if ttft is not None:
        r["ttft"] = ttft
    if usage_missing:
        r["usage_missing"] = usage_missing
    return r


print("[1] 直方图分位：上界即分位值，空直方图给 None")
eq("0.05s → 第 0 桶", gw._hist_bin(0.05), 0)
eq("2.0s → edges 里 2 的位置", gw._hist_bin(2.0), list(gw.ROLLUP_EDGES).index(2))
eq("超上界 → 最后一桶（溢出桶）", gw._hist_bin(99999), gw.ROLLUP_BINS - 1)
eq("空直方图 → None", gw._hist_pct([0] * gw.ROLLUP_BINS, 0.5), None)
_h = [0] * gw.ROLLUP_BINS
_h[gw._hist_bin(1.0)] = 10
eq("全落在 1s 桶 → p95 = 1.0", gw._hist_pct(_h, 0.95), 1.0)
_h2 = [0] * gw.ROLLUP_BINS
_h2[gw._hist_bin(0.5)] = 90
_h2[gw._hist_bin(8.0)] = 10
eq("九成长 0.5s 一成 8s → p50=0.5", gw._hist_pct(_h2, 0.5), 0.5)
eq("同一批 → p95=8.0", gw._hist_pct(_h2, 0.95), 8.0)
eq("max 取最后一个非空桶", gw._hist_max(_h2), 8.0)

print("[2] Rollup 汇总：计数、token、分位、切流/无 usage 归因")
ru = gw.Rollup(path=os.path.join(TMP, "unit-rollup.jsonl"))
ru.bump(rec(M1, ok=True, secs=0.4, ttft=0.2))
ru.bump(rec(M1, ok=True, secs=2.5, ttft=1.5, model="m-two"))
ru.bump(rec(M2, ok=False, secs=30.0, status=504, finish="finish=length,budget",
            has_usage=False, usage_missing="stream_cut_before_usage"))
tot = ru.totals(M1, M2 + 60)
eq("requests", tot["requests"], 3)
eq("ok", tot["ok"], 2)
eq("failed", tot["failed"], 1)
eq("成功率", tot["success_rate"], 66.7)
eq("撞预算计数", tot["stream_over_budget"], 1)
eq("stream_cut 不含 budget 那条（分开计数）", tot["stream_cut"], 0)
eq("补帧计数", tot["stream_padded"], 1)
eq("no_usage", tot["no_usage"], 1)
eq("no_usage_by 归因", tot["no_usage_by"], {"stream_cut_before_usage": 1})
eq("prompt token 合计", tot["tokens"]["prompt_tokens"], 300)
eq("ttft 样本数", tot["ttft_sample"], 2)
eq("ttft_p50（两成 0.2 / 1.5）", tot["ttft_p50"], 0.25)
eq("p50 落在桶上界（0.4/2.5/30 三条 → 中位是 3s 桶）", tot["p50"], 3.0)
eq("max 精确值", tot["max"], 30.0)
check("by_model 两个模型", set(tot["by_model"]) == {"m-one", "m-two"}, list(tot["by_model"]))
eq("by_status 分段", tot["by_status"], {"200": 2, "504": 1})
eq("单模型筛选只算它", ru.totals(M1, M2 + 60, model="m-two")["requests"], 1)
tl = ru.timeline(M1, M2 + 60, buckets=2)
eq("时间线两条桶", len(tl), 2)
eq("时间线合计等于总请求", sum(b["requests"] for b in tl), 3)
check("时间线带 p50 / ttft_p50 字段", all("p50" in b and "ttft_p50" in b for b in tl), tl)

print("[3] covers / earliest：长窗口能不能用 rollup 代表")
check("窗口起点等于最早一分钟 → covers", ru.covers(M1), ru.earliest())
check("窗口起点早于最早一分钟 → 不 covers（缺数据，回退原始行）",
      not ru.covers(M1 - 1), ru.earliest())
check("窗口比数据还早 → 不 covers", not ru.covers(M1 - 600), ru.earliest())

print("[4] 落盘 + 重启回读")
n = ru.flush_ready(now=M2 + 120)
eq("写了两分钟", n, 2)
check("文件存在", os.path.exists(ru.path), ru.path)
check("当前分钟没被写掉（还在变）", len(ru.minutes) == 0, len(ru.minutes))
ru2 = gw.Rollup(path=ru.path)
eq("重载分钟数", len(ru2.minutes), 2)
eq("重载后 requests 一致", ru2.totals(M1, M2 + 60)["requests"], 3)
eq("重载后 token 一致", ru2.totals(M1, M2 + 60)["tokens"]["prompt_tokens"], 300)

print("[5] 只收 /v1/*：管理面请求不进 rollup")
ru3 = gw.Rollup(path=os.path.join(TMP, "unit3-rollup.jsonl"))
ru3.bump(rec(M1, path="/admin/diag"))
eq("admin 请求被忽略", ru3.totals(M1, M2 + 60)["requests"], 0)
ru3.bump(rec(M1, path="/v1/models"))
eq("v1 请求计入", ru3.totals(M1, M2 + 60)["requests"], 1)


# ---------------------------------------------------------------- 端到端
LOGDIR = os.path.join(TMP, "logs")
os.makedirs(LOGDIR, exist_ok=True)


def start(args, env=None, name=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    e["PYTHONIOENCODING"] = "utf-8"
    # 输出写文件而不是 PIPE：子进程活着但没起监听时，PIPE 读不出东西，
    # 只能对着「连不上」猜。文件里是它的全部启动日志。
    tag = name or os.path.splitext(os.path.basename(args[0]))[0]
    lf = open(os.path.join(LOGDIR, f"{tag}.log"), "wb")
    p = subprocess.Popen([PY] + args, env=e, stdout=lf,
                         stderr=subprocess.STDOUT)
    p._dsh_log = lf
    PROCS.append(p)
    return p


def tail_log(p, n=2000):
    try:
        path = getattr(p, "_dsh_log").name
        with open(path, "rb") as f:
            return f.read()[-n:].decode("utf-8", "replace")
    except Exception as e:
        return f"(读不到子进程日志: {e})"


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


print("[6] 端到端：HTTP 长窗口走 rollup（含 40 分钟前注入的假数据）")
# 注入 60 分钟的历史：每分钟 2 条（1 好 1 坏），模型 m-hist
seeder = gw.Rollup(path=ROLLUP_FILE)
for i in range(60, 0, -1):
    m = int((NOW - i * 60) // 60 * 60)
    seeder.bump(rec(m, ok=True, secs=0.5, model="m-hist", ttft=0.2))
    seeder.bump(rec(m, ok=False, secs=20.0, model="m-hist", status=500))
seeder.flush_ready(now=NOW + 60)
check("历史 rollup 已落盘", os.path.exists(ROLLUP_FILE))

with open(POLICY, "w", encoding="utf-8") as f:
    json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0}, f)
with open(TOKENS, "w", encoding="utf-8") as f:
    json.dump({"tokens": [{"token": CALLER, "note": "rollup",
                           "created_at": "2026-12-12T00:00:00", "uses": 0,
                           "last_used": None, "cache_ratio": None}]}, f)
try:
    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)])
    start([os.path.join(HERE, "server.py")], {
        "PORT": str(GW_PORT), "HOST": "127.0.0.1",
        "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "DATA_DIR": TMP, "KEYS_FILE": KEYS, "STATE_FILE": STATE,
        "POLICY_FILE": POLICY, "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "ROLLUP_FILE": ROLLUP_FILE,
        "ADMIN_TOKEN": ADMIN,
        # 让 40m 这种窗口也走 rollup（默认是 1h 以上才走）
        "ROLLUP_MIN_WINDOW": "60",
        "HEALTH_INTERVAL": "3600", "HEALTH_WARMUP": "0",
        "CONTEXT_PRECHECK": "0", "BLOCK_PATHS": "",
    })
    check("gateway 起来了", wait(f"http://127.0.0.1:{GW_PORT}/health"))
    if not wait(f"http://127.0.0.1:{GW_PORT}/health", timeout=1):
        print("---- gateway 输出 ----")
        print(tail_log(PROCS[-1]))
        print("----------------------")

    st, body, _ = call("/admin/diag/stats?window=40m", auth=ADMIN)
    d = json.loads(body)
    eq("40m 走 rollup", d.get("stats_source"), "rollup")
    tot = d.get("totals") or {}
    # 40m 窗口里大约 39 分钟有数据 × 每分钟 2 条（分钟对齐，别写死 80）
    check("拿到了注入的历史数据（≥70 条）", tot.get("requests", 0) >= 70,
          tot.get("requests"))
    check("失败数也进去了（约一半）", tot.get("failed", 0) >= 30, tot.get("failed"))
    check("分位是数字", isinstance(tot.get("p50"), (int, float)), tot.get("p50"))
    check("approx 说明带桶边界", bool((d.get("approx") or {}).get("bucket_edges")),
          len((d.get("approx") or {}).get("bucket_edges") or []))
    grp = {g.get("group") for g in d.get("by_group") or []}
    check("分组里有注入的模型", "m-hist" in grp, grp)
    check("timeline 有 12 个桶且带 ttft_p50",
          len(d.get("timeline") or []) == 12
          and all("ttft_p50" in b for b in d.get("timeline") or []), len(d.get("timeline") or []))

    # path 过滤走不了 rollup（没这个维度）→ 回退原始行，并明确标出来
    st, body, _ = call("/admin/diag/stats?window=40m&path=/v1/chat", auth=ADMIN)
    d2 = json.loads(body)
    eq("path 过滤回退原始行", d2.get("stats_source"), "raw")
    eq("原始行模式保留了 path 过滤条件",
       (d2.get("filters") or {}).get("path"), "/v1/chat")

    st, body, _ = call("/admin/diag", auth=ADMIN)
    di = json.loads(body)
    rl = di.get("rollup") or {}
    check("/admin/diag 暴露 rollup 状态", {"file", "minutes", "keep_minutes"} <= set(rl),
          sorted(rl)[:5])
    check("rollup 已载入历史分钟", rl.get("minutes", 0) >= 60, rl.get("minutes"))

    # 真实打一条，确认它进了 rollup（当前分钟，内存里就有）
    before = dict(tot)
    st, body, _ = call("/v1/chat/completions",
                       {"model": "m-hist", "messages": [{"role": "user", "content": "hi"}],
                        "max_tokens": 8}, auth=CALLER)
    eq("真实请求 200", st, 200)
    st, body, _ = call("/admin/diag/stats?window=40m&group=model", auth=ADMIN)
    d3 = json.loads(body)
    hist = [g for g in d3.get("by_group") or [] if g.get("group") == "m-hist"]
    check("真实请求也计入了 rollup（+1）",
          bool(hist) and hist[0].get("requests", 0) >= before.get("requests", 0) + 1,
          (hist[0].get("requests") if hist else None, before.get("requests")))
finally:
    stop_all()

print()
if fails:
    print("==== 失败 %d 项：%s ====" % (len(fails), ", ".join(fails)))
    sys.exit(1)
print("==== 结论： 全部通过 PASS ====")