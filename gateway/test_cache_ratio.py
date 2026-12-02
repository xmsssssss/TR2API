#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""端到端验证缓存下发口径：cache_mode + cache_ratio。

  python gateway/test_cache_ratio.py

起一个 mock 上游（prompt 1000，命中 800；模型名带 nocache 时命中 0）+ 一个真网关，
通过 POST /admin/policy 改口径，检查非流式与流式响应里下游拿到的缓存字段。

三种口径：
  rate  下游 = round(prompt_tokens × ratio)，与上游命中多少无关（默认）
  scale 下游 = round(上游真实命中 × ratio)
  pass  原值透传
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
GW_PORT2 = 8901          # 第二个实例：POLICY_FILE 指向不存在的目录，验证「写不进去要报错」
GW_PORT3 = 8907          # 第三个实例：gateway/ 不可写，验证退到 DATA_DIR/policy.json
TMP = os.path.join(HERE, "_test")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys_ratio.json")
STATE = os.path.join(TMP, "state_ratio.json")
POLICY = os.path.join(TMP, "policy_ratio.json")
TOKENS = os.path.join(TMP, "tokens_ratio.json")
REQ = os.path.join(TMP, "requests_ratio.jsonl")

# 上游固定值：prompt 1000，命中 800
PROMPT, HIT = 1000, 800
RATE = {1.0: 1000, 0.5: 500, 0.25: 250, 0.1: 100, 0.33: 330, 0.0: 0}
SCALE = {1.0: 800, 0.5: 400, 0.1: 80, 0.0: 0}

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


def call(path, body=None, timeout=60, port=None):
    url = f"http://127.0.0.1:{port or GW_PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET",
                                 headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def usage_of(body):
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


def set_mode(mode, ratio):
    """改口径；返回 (ok, 说明)。"""
    st, pb = call("/admin/policy", {"cache_ratio": ratio, "cache_mode": mode})
    try:
        p = json.loads(pb)
    except Exception:
        p = {}
    ok = (st == 200 and abs(float(p.get("cache_ratio", -1)) - float(ratio)) < 1e-9
          and p.get("cache_mode") == mode)
    return ok, f"{st} {pb[:120]}"


def chat(model="mock", stream=False):
    body = {"model": model, "messages": [{"role": "user", "content": "hi"}]}
    if stream:
        body["stream"] = True
    st, text = call("/v1/chat/completions", body)
    if st != 200:
        return st, None, text
    if stream:
        return st, stream_usage(text), text
    try:
        return st, usage_of(text), text
    except Exception:
        return st, None, text


def check(u, want, fails, tag):
    """校验一条下发给下游的 usage。"""
    if not isinstance(u, dict):
        fails.append(f"{tag} 没有 usage")
        return False
    got = (u.get("prompt_tokens_details") or {}).get("cached_tokens")
    deep = u.get("prompt_cache_hit_tokens")
    anth = u.get("cache_read_input_tokens")
    miss = u.get("prompt_cache_miss_tokens")
    ok = (got == want and deep == want and anth == want
          and u.get("prompt_tokens") == PROMPT and miss == PROMPT - want)
    print(f"    {tag:<28} cached={got:<5} hit={deep:<5} read={anth:<5} "
          f"miss={miss:<5} prompt={u.get('prompt_tokens')} 期望={want} → {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"{tag} 期望 cached={want} 实得 {got}/{deep}/{anth}, miss={miss}")
    return ok


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-aaaa1111"}, {"api_key": "sk-bbbb2222"}]}, f)
    for p in (STATE, POLICY, TOKENS, REQ):
        if os.path.exists(p):
            os.remove(p)
    # 故意不写 cache_ratio / cache_mode：验证老配置的推断（1.0 → pass，原值透传）
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"]}, f)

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

    # ---- 老配置推断：文件里没有 cache_mode，ratio 缺省 → pass，原值透传
    st, hb = call("/health")
    h = json.loads(hb)
    print(f"[2] /health cache_ratio={h.get('cache_ratio')} cache_mode={h.get('cache_mode')}"
          f"（未配置时应为 1.0 / pass）")
    if not (h.get("cache_ratio") == 1.0 and h.get("cache_mode") == "pass"):
        fails.append(f"老配置推断不对: ratio={h.get('cache_ratio')} mode={h.get('cache_mode')}")
    st, u, _ = chat()
    check(u, HIT, fails, "pass 未配置 → 上游 800")

    # ---- rate 口径：下游命中数 = prompt × ratio，跟上游命中 800 无关
    print("[3] rate 口径（下游 = round(prompt_tokens × ratio)）")
    for ratio, want in RATE.items():
        ok, why = set_mode("rate", ratio)
        if not ok:
            fails.append(f"设置 rate/{ratio} 失败: {why}")
            continue
        st, u, txt = chat()
        check(u, want, fails, f"rate {ratio}")
        # 上游命中 0 时，下游仍然是这个比例（这是和 scale 口径的关键区别）
        st, u0, _ = chat(model="mock-nocache")
        check(u0, want, fails, f"rate {ratio} + 上游0命中")

    # ---- scale 口径：下游 = 上游真实命中 × ratio，上游没命中就还是 0
    print("[4] scale 口径（下游 = round(上游真实命中 × ratio)）")
    for ratio, want in SCALE.items():
        ok, why = set_mode("scale", ratio)
        if not ok:
            fails.append(f"设置 scale/{ratio} 失败: {why}")
            continue
        st, u, _ = chat()
        check(u, want, fails, f"scale {ratio}")
        st, u0, _ = chat(model="mock-nocache")
        check(u0, 0, fails, f"scale {ratio} + 上游0命中")

    # ---- 流式也要一样
    print("[5] 流式响应")
    set_mode("rate", 0.1)
    st, su, text = chat(stream=True)
    ok = st == 200 and su is not None and "[DONE]" in text
    check(su, 100, fails, "rate 0.1 流式")
    if not ok:
        fails.append("流式响应结构不对")

    # ---- 网关自己的统计永远记上游真实命中（800），不受口径影响
    st, rb = call("/admin/requests?n=300")
    rows = [r for r in json.loads(rb)["recent"] if r.get("ok")]
    cached = sorted({r.get("cached_tokens") for r in rows})
    print(f"[6] 网关统计里的 cached_tokens 取值集合：{cached}（应恒为 {{0, 800}}：上游真实值）")
    if not set(cached) <= {0, HIT} or HIT not in cached:
        fails.append(f"统计被下发值污染: {cached}")

    # ---- 非法值
    st, eb = call("/admin/policy", {"cache_ratio": "abc"})
    print(f"[7] cache_ratio=abc → {st} {eb[:80]}")
    if st != 400:
        fails.append("非法 cache_ratio 没被拒")
    st, eb = call("/admin/policy", {"cache_mode": "nope"})
    print(f"[8] cache_mode=nope → {st} {eb[:80]}")
    if st != 400:
        fails.append("非法 cache_mode 没被拒")

    # ---- 越界值夹到 0~1
    st, pb = call("/admin/policy", {"cache_ratio": 5, "cache_mode": "rate"})
    v = json.loads(pb).get("cache_ratio")
    print(f"[9] cache_ratio=5 → {v}（应被夹到 1.0）")
    if st != 200 or v != 1.0:
        fails.append("越界值未夹到 1.0")
    st, u, _ = chat()
    check(u, PROMPT, fails, "rate 1.0 → 全命中")

    # ---- 策略文件写不进去时必须报错，不能 200 + 旧值
    print("[10] POLICY_FILE 不可写：必须 500 + 原因，不能 200 + 旧值")
    bad = os.path.join(TMP, "nope", "policy.json")      # nope 目录不存在
    start([os.path.join(HERE, "server.py"), str(GW_PORT2)], {
        "PORT": str(GW_PORT2), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": os.path.join(TMP, "state_bad.json"),
        "POLICY_FILE": bad, "TOKENS_FILE": os.path.join(TMP, "tokens_bad.json"),
        "REQ_FILE": os.path.join(TMP, "req_bad.jsonl"), "KEY_LIMIT": "10",
    })
    assert wait(f"http://127.0.0.1:{GW_PORT2}/health"), "第二实例未就绪"
    st, hb = call("/health", port=GW_PORT2)
    hb = json.loads(hb)
    print(f"    /health policy_writable={hb.get('policy_writable')} "
          f"policy_problem={hb.get('policy_problem')}")
    if hb.get("policy_writable") is not False or not hb.get("policy_problem"):
        fails.append("不可写的 POLICY_FILE 没在 /health 里报出来")
    st, eb = call("/admin/policy", {"cache_ratio": 0.1, "cache_mode": "rate"}, port=GW_PORT2)
    print(f"    POST /admin/policy -> {st} {eb[:120]}")
    if st != 500 or json.loads(eb).get("ok") is not False:
        fails.append(f"写不进策略文件却返回 {st}（应 500 + ok:false）")
    # 报错里必须带得走人的修法（容器里 99% 是 bind mount 属主问题）
    hint = json.loads(eb).get("error", "")
    print(f"    错误文案含修法提示：{'是' if 'chown' in hint else '否'}")
    if "chown" not in hint:
        fails.append("500 的错误文案没给出 chown 修法")

    # ---- Docker 场景：<DATA_DIR>/gateway 不可写（被宿主机 root 目录盖住）时
    #      自动退到 <DATA_DIR>/policy.json，比例还能存下来
    print("[11] gateway/ 目录不可写：退到 DATA_DIR/policy.json")
    alt_root = os.path.join(TMP, "alt")
    os.makedirs(alt_root, exist_ok=True)
    # 把 gateway 这个「目录」做成文件：os.path.isdir 为假、也无法建文件
    blocker = os.path.join(alt_root, "gateway")
    if os.path.exists(blocker):
        os.remove(blocker) if os.path.isfile(blocker) else None
    with open(blocker, "w", encoding="utf-8") as f:
        f.write("not a dir")
    start([os.path.join(HERE, "server.py"), str(GW_PORT3)], {
        "PORT": str(GW_PORT3), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "DATA_DIR": alt_root,
        "KEYS_FILE": KEYS, "STATE_FILE": os.path.join(TMP, "state_alt.json"),
        "TOKENS_FILE": os.path.join(TMP, "tokens_alt.json"),
        "REQ_FILE": os.path.join(TMP, "req_alt.jsonl"), "KEY_LIMIT": "10",
        # 故意不设 POLICY_FILE：让网关自己挑落点
    })
    assert wait(f"http://127.0.0.1:{GW_PORT3}/health"), "第三实例未就绪"
    st, hb = call("/health", port=GW_PORT3)
    hb = json.loads(hb)
    picked = hb.get("policy_file")
    want_alt = os.path.join(alt_root, "policy.json")
    print(f"    policy_file={picked}")
    print(f"    note={hb.get('policy_file_note')}")
    if os.path.normcase(picked or "") != os.path.normcase(want_alt):
        fails.append(f"没退到 {want_alt}（实际 {picked}）")
    st, pb = call("/admin/policy", {"cache_ratio": 0.25, "cache_mode": "rate"}, port=GW_PORT3)
    ok = st == 200 and os.path.exists(want_alt)
    saved = {}
    if ok:
        with open(want_alt, encoding="utf-8") as f:
            saved = json.load(f)
    print(f"    POST /admin/policy -> {st} 落盘文件存在={os.path.exists(want_alt)} "
          f"内容 cache_ratio={saved.get('cache_ratio')}")
    if not ok or saved.get("cache_ratio") != 0.25:
        fails.append(f"退到 DATA_DIR 后仍存不下比例: {st} {saved}")

    # ---- 落点选择：gateway/ 不可写时退到 DATA_DIR，并把已有配置迁移过去
    print("[12] 落点选择（不依赖真实权限：直接注入 _dir_writable）")
    import importlib.util

    root = os.path.join(TMP, "pick")
    gwdir = os.path.join(root, "gateway")
    os.makedirs(gwdir, exist_ok=True)
    old_policy = os.path.join(gwdir, "policy.json")
    with open(old_policy, "w", encoding="utf-8") as f:
        json.dump({"cache_ratio": 0.33, "cache_mode": "scale"}, f)
    keep = {k: os.environ.get(k) for k in ("DATA_DIR", "POLICY_FILE")}
    os.environ["DATA_DIR"] = root
    os.environ.pop("POLICY_FILE", None)
    try:
        spec = importlib.util.spec_from_file_location(
            "gw_pick", os.path.join(HERE, "server.py"))
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        # 目录可写 → 原地
        m._dir_writable = lambda d: True
        p_ok, note_ok = m._resolve_policy_file()
        # 目录不可写（只让 gateway/ 不可写，DATA_DIR 仍可写）→ 退到 DATA_DIR，并把旧配置复制过来
        m._dir_writable = lambda d: os.path.normcase(d) != os.path.normcase(gwdir)
        p_alt, note_alt = m._resolve_policy_file()
        moved = os.path.join(root, "policy.json")
        copied = {}
        if os.path.exists(moved):
            with open(moved, encoding="utf-8") as f:
                copied = json.load(f)
        print(f"    目录可写 → {os.path.basename(os.path.dirname(p_ok))}/policy.json")
        print(f"    目录不可写 → {p_alt}")
        print(f"    note = {note_alt}")
        print(f"    旧配置已迁移：cache_ratio={copied.get('cache_ratio')} "
              f"cache_mode={copied.get('cache_mode')}")
        if os.path.normcase(p_ok) != os.path.normcase(old_policy):
            fails.append(f"可写时没留在 gateway/：{p_ok}")
        if os.path.normcase(p_alt) != os.path.normcase(moved):
            fails.append(f"不可写时没退到 DATA_DIR：{p_alt}")
        if copied.get("cache_ratio") != 0.33 or copied.get("cache_mode") != "scale":
            fails.append(f"旧配置没迁移过来：{copied}")
    finally:
        for k, v in keep.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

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