#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""端到端验证缓存下发：口径固定「按上游命中缩放」+ 每条对外 key 可单独设比例。

  python gateway/test_cache_ratio.py

起一个 mock 上游（prompt 1000，命中 800；模型名带 nocache 时命中 0）+ 一个真网关，
改全局比例、改单条 key 的比例，检查非流式与流式响应里下游拿到的缓存字段。

规则（只有一条，不再有第二种口径）：
  下游 cached_tokens = round(上游真实命中 × 比例)
  比例 = 这条对外 key 自己的 cache_ratio（设了就用）
         否则 policy.json 里的 cache_ratio（默认值）
  上游没命中 → 下游恒 0（不按 prompt_tokens 伪造命中）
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
# 全局比例 → 下游该看到的命中数（全部按 scale 算）
SCALE = {1.0: 800, 0.5: 400, 0.25: 200, 0.1: 80, 0.33: 264, 0.0: 0}

# 三把对外 key：A 不设（跟全局）、B 设 0.5、C 设 1.0
KEY_A = "sk-tr-testA"
KEY_B = "sk-tr-testB"
KEY_C = "sk-tr-testC"

PROCS = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    # 输出写文件，不用 PIPE：没人读的 PIPE 四五千字节就满，子进程会卡在 write 上，
    # 表现是「网关活着但不回请求」。文件随便长。
    lf = open(os.path.join(TMP, "sub_%d.log" % len(PROCS)), "wb")
    p = subprocess.Popen([PY] + args, env=e, stdout=lf,
                         stderr=subprocess.STDOUT)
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


def set_ratio(ratio, auth=None):
    """只改全局默认比例；返回 (ok, 说明)。"""
    st, pb = call("/admin/policy", {"cache_ratio": ratio}, auth=auth)
    try:
        p = json.loads(pb)
    except Exception:
        p = {}
    ok = (st == 200 and abs(float(p.get("cache_ratio", -1)) - float(ratio)) < 1e-9
          and p.get("cache_mode") == "scale")
    return ok, f"{st} {pb[:160]}"


def chat(model="mock", stream=False, auth=None, port=None):
    body = {"model": model, "messages": [{"role": "user", "content": "hi"}]}
    if stream:
        body["stream"] = True
    st, text = call("/v1/chat/completions", body, auth=auth, port=port)
    if st != 200:
        return st, None, text
    if stream:
        return st, stream_usage(text), text
    try:
        return st, usage_of(text), text
    except Exception:
        return st, None, text


def check(u, want, fails, tag):
    """校验一条下发给下游的 usage：三种缓存字段口径必须一致、miss 加得回来。"""
    if not isinstance(u, dict):
        fails.append(f"{tag} 没有 usage")
        return False
    got = (u.get("prompt_tokens_details") or {}).get("cached_tokens")
    deep = u.get("prompt_cache_hit_tokens")
    anth = u.get("cache_read_input_tokens")
    miss = u.get("prompt_cache_miss_tokens")
    ok = (got == want and deep == want and anth == want
          and u.get("prompt_tokens") == PROMPT and miss == PROMPT - want)
    print(f"    {tag:<30} cached={got:<5} hit={deep:<5} read={anth:<5} "
          f"miss={miss:<5} prompt={u.get('prompt_tokens')} 期望={want} → {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"{tag} 期望 cached={want} 实得 {got}/{deep}/{anth}, miss={miss}")
    return ok


def tok_of(pub, token):
    for t in (pub.get("tokens") or []):
        if t.get("token") == token:
            return t
    return {}


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": "sk-aaaa1111"}, {"api_key": "sk-bbbb2222"}]}, f)
    for p in (STATE, POLICY, TOKENS, REQ):
        if os.path.exists(p):
            os.remove(p)
    # 老配置：口径写的是 rate（已废弃），比例 0.1 —— 读进来必须转成 scale + 0.1
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"],
                   "cache_ratio": 0.1, "cache_mode": "rate"}, f)

    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0"})
    gw = start([os.path.join(HERE, "server.py"), str(GW_PORT)], {
        "PORT": str(GW_PORT), "UPSTREAM": f"http://127.0.0.1:{MOCK_PORT}",
        "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
        "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
        "KEY_LIMIT": "10", "COOLDOWN": "86400",
    })
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock 未就绪"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway 未就绪"
    print("[1] 服务就绪")

    fails = []

    # ---- 老配置：文件里 cache_mode=rate，读进来口径固定成 scale
    st, hb = call("/health")
    h = json.loads(hb)
    print(f"[2] 老配置 cache_mode=rate → /health cache_ratio={h.get('cache_ratio')} "
          f"cache_mode={h.get('cache_mode')}（应为 0.1 / scale）")
    if not (abs(float(h.get("cache_ratio")) - 0.1) < 1e-9 and h.get("cache_mode") == "scale"):
        fails.append(f"老配置没转成 scale/0.1: ratio={h.get('cache_ratio')} "
                     f"mode={h.get('cache_mode')}")
    st, u, _ = chat()
    check(u, 80, fails, "老配置 0.1 → 800×0.1")
    # 关键回归：老 rate 口径会把它算成 prompt×0.1=100，现在必须是 80
    if isinstance(u, dict) and (u.get("prompt_tokens_details") or {}).get("cached_tokens") == 100:
        fails.append("还在按 prompt_tokens 伪造命中（rate 口径没拆干净）")

    # ---- 全局默认比例：全部按「上游真实命中 × 比例」
    print("[3] 全局默认比例（下游 = round(上游真实命中 × 比例)）")
    for ratio, want in SCALE.items():
        ok, why = set_ratio(ratio)
        if not ok:
            fails.append(f"设置全局 {ratio} 失败: {why}")
            continue
        st, u, _ = chat()
        check(u, want, fails, f"全局 {ratio}")
        # 上游完全没命中时，不管比例多大下游都必须是 0（这条是 scale 的地基）
        st, u0, _ = chat(model="mock-nocache")
        check(u0, 0, fails, f"全局 {ratio} + 上游0命中")

    # ---- 流式也要一样
    print("[4] 流式响应")
    set_ratio(0.1)
    st, su, text = chat(stream=True)
    ok = st == 200 and su is not None and "[DONE]" in text
    check(su, 80, fails, "全局 0.1 流式")
    if not ok:
        fails.append("流式响应结构不对")

    # ---- 网关自己的统计永远记上游真实命中（800），不受下发比例影响
    st, rb = call("/admin/requests?n=400")
    rows = [r for r in json.loads(rb)["recent"] if r.get("ok")]
    cached = sorted({r.get("cached_tokens") for r in rows})
    print(f"[5] 网关统计里的 cached_tokens 取值集合：{cached}（应恒为 {{0, 800}}：上游真实值）")
    if not set(cached) <= {0, HIT} or HIT not in cached:
        fails.append(f"统计被下发值污染: {cached}")

    # ---- 每条对外 key 自己的比例
    print("[6] 每条对外 key 单独设比例")
    st, tb = call("/admin/tokens", {"action": "add", "token": KEY_A, "note": "跟全局"})
    if st != 200:
        fails.append(f"建 key A 失败: {st} {tb[:120]}")
    st, tb = call("/admin/tokens", {"action": "add", "token": KEY_B, "note": "0.5",
                                    "cache_ratio": 0.5}, auth=KEY_A)
    if st != 200:
        fails.append(f"建 key B（带比例）失败: {st} {tb[:120]}")
    st, tb = call("/admin/tokens", {"action": "add", "token": KEY_C, "note": "1.0"}, auth=KEY_A)
    st, tb = call("/admin/tokens", {"action": "ratio", "token": KEY_C,
                                    "cache_ratio": 1.0}, auth=KEY_A)
    if st != 200:
        fails.append(f"给 key C 设比例失败: {st} {tb[:120]}")
    pub = json.loads(tb)
    b = tok_of(pub, KEY_B)
    print(f"    keyB cache_ratio={b.get('cache_ratio')} 生效={b.get('cache_ratio_effective')} "
          f"来源={b.get('cache_ratio_source')}")
    if b.get("cache_ratio") != 0.5 or b.get("cache_ratio_source") != "key":
        fails.append(f"key B 的比例没存住: {b}")

    # 全局 0.1：A 跟全局 80，B 用它自己的 400，C 用 800 —— 同一条上游响应，三个数
    st, u, _ = chat(auth=KEY_A)
    check(u, 80, fails, "全局0.1 + keyA(跟全局)")
    st, u, _ = chat(auth=KEY_B)
    check(u, 400, fails, "全局0.1 + keyB(0.5)")
    # 流式 + 按 key 的比例也要一致（流的 usage 帧走的是另一条改写路径）
    st, su, txt = chat(stream=True, auth=KEY_B)
    check(su, 400, fails, "全局0.1 + keyB(0.5) 流式")
    if st != 200 or "[DONE]" not in txt:
        fails.append(f"keyB 流式结构不对: {st}")
    st, u, _ = chat(auth=KEY_C)
    check(u, 800, fails, "全局0.1 + keyC(1.0)")

    # 全局改成 1.0：A 变 800，B 仍然是 400（key 覆盖优先于全局）
    ok, why = set_ratio(1.0, auth=KEY_A)
    if not ok:
        fails.append(f"改全局 1.0 失败: {why}")
    st, u, _ = chat(auth=KEY_A)
    check(u, 800, fails, "全局1.0 + keyA(跟全局)")
    st, u, _ = chat(auth=KEY_B)
    check(u, 400, fails, "全局1.0 + keyB 仍 0.5")
    # 上游 0 命中时，key 的比例再大也是 0
    st, u0, _ = chat(model="mock-nocache", auth=KEY_C)
    check(u0, 0, fails, "keyC(1.0) + 上游0命中")

    # 单独给 A 设 0.25 → 200；再把全局拉到 0.5，A 仍然 200（覆盖胜过全局）
    st, tb = call("/admin/tokens", {"action": "ratio", "token": KEY_A,
                                    "cache_ratio": 0.25}, auth=KEY_A)
    if st != 200:
        fails.append(f"给 key A 设 0.25 失败: {st} {tb[:120]}")
    st, u, _ = chat(auth=KEY_A)
    check(u, 200, fails, "keyA 自己 0.25")
    set_ratio(0.5, auth=KEY_A)
    st, u, _ = chat(auth=KEY_A)
    check(u, 200, fails, "全局0.5 + keyA 仍 0.25")
    st, u, _ = chat(auth=KEY_B)
    check(u, 400, fails, "全局0.5 + keyB 0.5")

    # A 设回「跟全局」→ 回到全局 0.5
    st, tb = call("/admin/tokens", {"action": "ratio", "token": KEY_A,
                                    "cache_ratio": "inherit"}, auth=KEY_A)
    pub = json.loads(tb)
    a = tok_of(pub, KEY_A)
    print(f"    keyA 回 inherit: cache_ratio={a.get('cache_ratio')} "
          f"生效={a.get('cache_ratio_effective')} 来源={a.get('cache_ratio_source')}")
    if a.get("cache_ratio") is not None or a.get("cache_ratio_source") != "global":
        fails.append(f"inherit 没清掉覆盖: {a}")
    if abs(float(a.get("cache_ratio_effective") or -1) - 0.5) > 1e-9:
        fails.append(f"inherit 后生效比例不等于全局 0.5: {a}")
    st, u, _ = chat(auth=KEY_A)
    check(u, 400, fails, "keyA inherit → 全局0.5")

    # 非法 / 越界 / 不存在
    st, eb = call("/admin/tokens", {"action": "ratio", "token": KEY_A,
                                    "cache_ratio": "abc"}, auth=KEY_A)
    print(f"[7] key 比例 abc → {st} {eb[:80]}")
    if st != 400:
        fails.append("非法 key 比例没被拒")
    st, tb = call("/admin/tokens", {"action": "ratio", "token": KEY_A,
                                    "cache_ratio": 5}, auth=KEY_A)
    v = tok_of(json.loads(tb), KEY_A).get("cache_ratio")
    print(f"[8] key 比例 5 → {v}（应夹到 1.0）")
    if st != 200 or v != 1.0:
        fails.append(f"key 比例越界未夹到 1.0: {st} {v}")
    st, eb = call("/admin/tokens", {"action": "ratio", "token": "sk-tr-nope",
                                    "cache_ratio": 0.1}, auth=KEY_A)
    print(f"[9] 不存在的 key → {st} {eb[:80]}")
    if st != 404:
        fails.append("给不存在的 key 设比例没回 404")

    # ---- 落盘：比例写进 tokens.json，重启后还在
    # 先把 A（上面被越界测试夹成 1.0）设回「跟全局」，再验落盘内容
    call("/admin/tokens", {"action": "ratio", "token": KEY_A,
                           "cache_ratio": "inherit"}, auth=KEY_A)
    st, tb = call("/admin/tokens", {"action": "ratio", "token": KEY_B,
                                    "cache_ratio": 0.4}, auth=KEY_A)
    saved = {}
    with open(TOKENS, encoding="utf-8") as f:
        saved = json.load(f)
    disk_b = [t for t in (saved.get("tokens") or []) if t.get("token") == KEY_B]
    disk_a = [t for t in (saved.get("tokens") or []) if t.get("token") == KEY_A]
    print(f"[10] tokens.json: keyB.cache_ratio={disk_b and disk_b[0].get('cache_ratio')} "
          f"keyA.cache_ratio={disk_a and disk_a[0].get('cache_ratio')}")
    if not disk_b or abs(float(disk_b[0].get("cache_ratio")) - 0.4) > 1e-9:
        fails.append(f"key 比例没落盘: {disk_b}")
    if not disk_a or disk_a[0].get("cache_ratio") is not None:
        fails.append(f"跟全局的 key 不该有覆盖值: {disk_a}")

    # ---- 老客户端还在传 cache_mode=rate：不报错，但口径仍是 scale
    print("[11] 老客户端传 cache_mode=rate：接受但口径不变")
    st, pb = call("/admin/policy", {"cache_ratio": 0.2, "cache_mode": "rate"}, auth=KEY_A)
    p = json.loads(pb)
    print(f"    → {st} cache_mode={p.get('cache_mode')} cache_ratio={p.get('cache_ratio')}")
    if st != 200 or p.get("cache_mode") != "scale" or abs(float(p.get("cache_ratio")) - 0.2) > 1e-9:
        fails.append(f"老 cache_mode 处理不对: {st} {pb[:160]}")
    st, u, _ = chat(auth=KEY_C)
    check(u, 800, fails, "cache_mode=rate 被忽略 → 仍是 scale")

    # ---- 非法 / 越界的全局比例
    st, eb = call("/admin/policy", {"cache_ratio": "abc"}, auth=KEY_A)
    print(f"[12] 全局 cache_ratio=abc → {st} {eb[:80]}")
    if st != 400:
        fails.append("非法 cache_ratio 没被拒")
    st, pb = call("/admin/policy", {"cache_ratio": 5}, auth=KEY_A)
    v = json.loads(pb).get("cache_ratio")
    print(f"[13] 全局 cache_ratio=5 → {v}（应被夹到 1.0）")
    if st != 200 or v != 1.0:
        fails.append("全局越界值未夹到 1.0")

    # ---- 策略文件写不进去时必须报错，不能 200 + 旧值
    print("[14] POLICY_FILE 不可写：必须 500 + 原因，不能 200 + 旧值")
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
    st, eb = call("/admin/policy", {"cache_ratio": 0.1}, port=GW_PORT2)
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
    print("[15] gateway/ 目录不可写：退到 DATA_DIR/policy.json")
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
    st, pb = call("/admin/policy", {"cache_ratio": 0.25}, port=GW_PORT3)
    ok = st == 200 and os.path.exists(want_alt)
    saved = {}
    if ok:
        with open(want_alt, encoding="utf-8") as f:
            saved = json.load(f)
    print(f"    POST /admin/policy -> {st} 落盘文件存在={os.path.exists(want_alt)} "
          f"内容 cache_ratio={saved.get('cache_ratio')}")
    if not ok or saved.get("cache_ratio") != 0.25:
        fails.append(f"退到 DATA_DIR 后仍存不下比例: {st} {saved}")
    # 这个实例也要按 scale 算（同一份代码，没有别的口径）。
    # 它没有 policy.json 里的 free_only 配置 → 默认只放行带 free 的模型，
    # 所以用 mock-free（mock 命中判定只认 nocache，别的都一样）。
    st, u, _txt = chat(model="mock-free", port=GW_PORT3)
    if not isinstance(u, dict):
        print(f"    !! 第三实例回 {st}: {_txt[:200]}")
    check(u, 200, fails, "退到 DATA_DIR 的实例也按 scale")

    # ---- 落点选择：gateway/ 不可写时退到 DATA_DIR，并把已有配置迁移过去
    print("[16] 落点选择（不依赖真实权限：直接注入 _dir_writable）")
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
        print(f"    旧配置已迁移：cache_ratio={copied.get('cache_ratio')}")
        if os.path.normcase(p_ok) != os.path.normcase(old_policy):
            fails.append(f"可写时没留在 gateway/：{p_ok}")
        if os.path.normcase(p_alt) != os.path.normcase(moved):
            fails.append(f"不可写时没退到 DATA_DIR：{p_alt}")
        if copied.get("cache_ratio") != 0.33:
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