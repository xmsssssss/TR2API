#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""运维加固回归：端点预检、上下文预检、报错分类、日志轮转、fd/持久化自检、死号拉黑。

这批改动都来自线上实测数据：
  · /v1/embeddings + /v1/images/generations 打了 350 次才从上游拿到 500
    （convert_request_failed），而且被归成「网关自身异常」；
  · 93 把 key 的 last_error 是 [Errno 24] Too many open files；
  · window=24h 的统计永远停在 20000 行（DIAG_SCAN_LINES 上限）；
  · 10 把 key 被上游 403 了 229 次还在每 10 分钟回池撞一次。

这里既测纯函数（快、无端口），也起一套真网关 + mock 上游验端到端行为。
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
TMP = os.path.join(HERE, "_test_ops")
os.makedirs(TMP, exist_ok=True)

MOCK_PORT = 8792
GW_PORT = 8888

KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
LIMITS = os.path.join(TMP, "gateway", "model_limits.json")
ADMIN = "ops-test-token"
CALLER = "sk-tr-ops-test-0001"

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

print("[1] 不支持的端点直接 400")
for p in ("/v1/embeddings", "/v1/images/generations", "/v1/audio/speech", "/v1/moderations"):
    d = gw.blocked_endpoint(p)
    check(f"{p} 被拦", isinstance(d, dict) and d["error"]["code"] == "unsupported_endpoint",
          d["error"]["code"] if isinstance(d, dict) else d)
for p in ("/v1/chat/completions", "/v1/responses", "/v1/models", "/v1/models/x"):
    eq(f"{p} 放行", gw.blocked_endpoint(p), None)
_good = gw.BLOCK_PATHS
gw.BLOCK_PATHS = []
eq("BLOCK_PATHS 置空即关闭", gw.blocked_endpoint("/v1/embeddings"), None)
gw.BLOCK_PATHS = _good

print("[2] prompt 粗估 + 上下文预检")
eq("纯 ASCII 4 字符 1 token", gw.estimate_prompt_tokens("a" * 400), 100)
eq("中文 1 字符 1 token", gw.estimate_prompt_tokens("中" * 100), 100)
gw.MODEL_LIMITS.clear()
gw.MODEL_LIMITS["m-small"] = 1000
eq("没超就不拦（估 900 ≤ 1020）", gw.context_guard("m-small", {"messages": [{"role": "user", "content": "a" * 3600}]}), None)
_over = gw.context_guard("m-small", {"messages": [{"role": "user", "content": "a" * 8000}]})
check("超了就拦（估 2000 > 1020）", isinstance(_over, dict)
      and _over["error"]["code"] == "context_length_exceeded", _over and _over["_estimated_tokens"])
eq("未知模型不拦（没上限可查）", gw.context_guard("m-unknown", {"messages": [{"role": "user", "content": "a" * 99999}]}), None)

print("[3] 从上游 400 学模型上限")
gw.MODEL_LIMITS.clear()
msg = ("This model's maximum context length is 1048576 tokens. However, your prompt "
       "contains 1188849 input tokens, which exceeds this limit even without any output tokens.")
eq("学到 1048576", gw.note_model_limit("m-big", msg), 1048576)
eq("再学一次不重复写", gw.note_model_limit("m-big", msg), 1048576)
eq("落盘了", gw._load_model_limits().get("m-big"), 1048576)
eq("别的错误不误学", gw.note_model_limit("m-big", "rate limit exceeded"), None)

print("[4] 报错分类：上游 5xx 不再算「网关自身异常」")
eq("convert_request_failed → upstream",
   gw._diag_kind({"err": "Internal server error. [convert_request_failed]", "status": 500}),
   "upstream")
eq("Too many open files → fd",
   gw._diag_kind({"err": "upstream error: [Errno 24] Too many open files", "status": 503}), "fd")
eq("普通 500 仍是 server", gw._diag_kind({"err": "", "status": 500}), "server")
eq("白名单 403 仍是 policy",
   gw._diag_kind({"err": "model_not_allowed (free only)", "status": 403}), "policy")
eq("上游 403 是 upstream_auth", gw._diag_kind({"err": "Forbidden.", "status": 403}), "upstream_auth")

print("[5] 请求日志按小时轮转 + 跨文件回读")
rl = gw.ReqLog(path=REQ, mem=10)
try:
    with open(REQ, "a", encoding="utf-8") as f:
        f.write(json.dumps({"rid": "r-old", "status": 200, "ok": True, "ts": time.time()}) + "\n")
    rl._hour = "19990101-00"          # 假装跨小时
    rl._rotate_if_needed()
    rotated = os.path.join(TMP, "requests-19990101-00.jsonl")
    check("活动文件被改名", os.path.exists(rotated) and not os.path.exists(REQ),
          os.path.basename(rotated))
    files = gw._req_log_files(REQ)
    check("回读列表包含轮转文件", rotated in files, len(files))
    lines, _cut = gw._tail_text_lines_multi(files, 10)
    check("跨文件能读回旧行", any(b"r-old" in ln for ln in lines), len(lines))
finally:
    rl.stop()

print("[6] fd / 持久化自检")
fds = gw.fd_stats()
check("fd_stats 有数字或明确不可用",
      isinstance(fds.get("used"), int) or fds.get("source") == "unavailable", fds)
check("fd_stats 给出上限或 pct", fds.get("soft_limit") is not None or fds.get("pct") is None, fds)
ps = gw.persist_stats()
check("persist_stats 结构完整", {"data_dir", "persistent", "mount_point"} <= set(ps), ps.get("persistent"))
check("临时目录不在卷上 → persistent=False 或非 Linux 不计",
      ps.get("persistent") is not True or os.name != "posix", ps.get("reason", "")[:60])

print("[7] 死号拉黑与放回")
gw.STATE_FILE = STATE
gw.DEAD_BLACKLIST = 3
pool = gw.Pool(["sk-aaa", "sk-bbb"], limit=1)
s1 = pool.states[0]
eq("初始可用 2", pool.stats()["available"], 2)
pool.note_reject(s1, "Forbidden.")
pool.note_reject(s1, "Forbidden.")
eq("两次还不够阈值", pool.stats()["dead"], 0)
pool.note_reject(s1, "Forbidden.")
eq("三次拉黑", pool.stats()["dead"], 1)
eq("可用只剩 1", pool.stats()["available"], 1)
got = pool.acquire(timeout=2)
eq("acquire 跳过死号", got.key, "sk-bbb")
pool.release(got)
with open(STATE, encoding="utf-8") as f:
    saved = json.load(f)
check("拉黑状态落盘", any(v.get("dead") for v in (saved.get("keys") or {}).values()), saved.get("keys"))
pool.revive(s1)
eq("放回后可用 2", pool.stats()["available"], 2)
gw.DEAD_BLACKLIST = 3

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


def call(path, body=None, timeout=60, port=None, auth=None):
    url = f"http://127.0.0.1:{port or GW_PORT}{path}"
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


print("[8] 端到端：预检不回上游、正常请求照走")
os.makedirs(os.path.dirname(LIMITS), exist_ok=True)
with open(LIMITS, "w", encoding="utf-8") as f:
    json.dump({"mock-free": 50}, f)
with open(POLICY, "w", encoding="utf-8") as f:
    json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0}, f)
with open(TOKENS, "w", encoding="utf-8") as f:
    json.dump({"tokens": [{"token": CALLER, "note": "ops", "created_at": "2026-12-11T00:00:00",
                           "uses": 0, "last_used": None, "cache_ratio": None}]}, f)
try:
    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)])
    start([os.path.join(HERE, "server.py")], {
        "PORT": str(GW_PORT), "HOST": "127.0.0.1",
        "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "DATA_DIR": TMP, "KEYS_FILE": KEYS, "STATE_FILE": STATE,
        "POLICY_FILE": POLICY, "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "ADMIN_TOKEN": ADMIN, "DEAD_BLACKLIST": "3", "CONTEXT_PRECHECK": "1",
        "HEALTH_INTERVAL": "3600", "HEALTH_WARMUP": "0",
    })
    check("gateway 起来了", wait(f"http://127.0.0.1:{GW_PORT}/health"))

    st, body, hdr = call("/v1/embeddings", {"model": "mock-free", "input": "hi"}, auth=CALLER)
    d = json.loads(body)
    eq("embeddings → 400", st, 400)
    eq("错误码 unsupported_endpoint", (d.get("error") or {}).get("code"), "unsupported_endpoint")
    check("回带 X-Request-Id", bool(hdr.get("X-Request-Id")), hdr.get("X-Request-Id"))
    rid = hdr.get("X-Request-Id")
    time.sleep(1.2)
    st, body, _ = call(f"/admin/diag/errors?window=5m&rid={rid}", port=GW_PORT, auth=ADMIN)
    rows = (json.loads(body).get("rows") or [])
    eq("diag 里 kind=unsupported（不是 policy）", rows[0].get("kind") if rows else None, "unsupported")

    st, body, _ = call("/v1/chat/completions",
                       {"model": "mock-free", "messages": [{"role": "user", "content": "hi"}],
                        "max_tokens": 8}, auth=CALLER)
    eq("短 prompt 照常 200", st, 200)

    long_text = "a" * 4000        # 估 1000 tokens > 50×1.02
    st, body, hdr = call("/v1/chat/completions",
                         {"model": "mock-free",
                          "messages": [{"role": "user", "content": long_text}],
                          "max_tokens": 8}, auth=CALLER)
    dd = json.loads(body)
    eq("超上限 → 400（没打上游）", st, 400)
    eq("code=context_length_exceeded", (dd.get("error") or {}).get("code"), "context_length_exceeded")
    eq("响应头带模型上限", hdr.get("X-Model-Limit"), "50")

    st, body, _ = call("/admin/diag", port=GW_PORT, auth=ADMIN)
    di = json.loads(body)
    eq("/admin/diag 200", st, 200)
    check("resources.fd 在", "fd" in (di.get("resources") or {}), (di.get("resources") or {}).get("fd"))
    check("resources.persist 在", "persist" in (di.get("resources") or {}))
    check("config 暴露新开关", {"block_paths", "context_precheck", "dead_blacklist"}
          <= set(di.get("config") or {}), sorted(set(di.get("config") or {})))

    st, body, _ = call("/admin/diag/selftest", port=GW_PORT, auth=ADMIN)
    se = json.loads(body)
    names = [c["name"] for c in se.get("checks") or []]
    check("selftest 含 fds / persist", "fds" in names and "persist" in names, names)
    check("selftest 全过（本地临时目录不算持久化错误）",
          se.get("failed") == 0, [c for c in se.get("checks") or [] if not c["ok"]])

    st, body, _ = call("/admin/cooldown", {"all": True, "revive": True}, port=GW_PORT, auth=ADMIN)
    eq("revive 接口 200", st, 200)
    check("revive 返回条数", "revived" in json.loads(body), json.loads(body))
finally:
    stop_all()

print()
if fails:
    print("==== 失败 %d 项：%s ====" % (len(fails), ", ".join(fails)))
    sys.exit(1)
print("==== 结论： 全部通过 PASS ====")