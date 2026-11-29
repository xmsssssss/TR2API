#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""出口 IP 轮换 + 限流记账。

后端实测的两条 IP 级限制（与验证码对错无关，纯 IP 配额）：
  · mutationSendEmailVerificationCode → "Too many accounts attempted from this IP"
  · emailRegister / builderLogin       → "Too many verification attempts"

所以每个落地 IP 能开的号是有限的。本模块负责：
  1. 通过 mihomo 命名管道切换 Clash 节点，换一个落地 IP；
  2. 把被限流的 /24 记进 ip_state.json，冷却期内不再选它；
  3. 给注册流程提供「换到一个干净 IP」和「这个 IP 被封了」两个动作。

用法:
  python tr_rotate.py status
  python tr_rotate.py rotate
  python tr_rotate.py clear
"""
import importlib.util
import json
import os
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR") or HERE
STATE_FILE = os.environ.get("IP_STATE_FILE") or os.path.join(DATA_DIR, "ip_state.json")

# 所有 key 的白名单都包含这些段（现在默认 30 天 + 全放行，这里只给永久模式用）
KNOWN_CIDRS = [
    "211.173.70.0/24",       # 家节点：🇰🇷 韩国-2
    "183.87.152.0/24", "111.252.187.0/24", "107.172.55.0/24", "38.134.116.0/24",
    "199.127.152.0/24", "179.254.94.0/24", "45.11.1.0/24", "160.16.66.0/24",
    "45.192.199.0/24", "13.214.190.0/24", "52.220.24.0/24", "45.38.190.0/24",
    "38.6.219.0/24", "45.202.248.0/24", "126.51.222.0/24", "114.207.150.0/24",
    "13.141.37.0/24", "154.202.74.0/24", "80.174.118.0/24", "158.101.15.0/24",
    "13.228.222.0/24", "107.173.17.0/24", "52.4.132.0/24", "43.239.249.0/24",
    "43.166.8.0/24", "116.202.176.0/24", "195.201.47.0/24", "195.201.251.0/24",
    "88.99.173.0/24", "167.235.74.0/24", "78.47.205.0/24", "84.17.47.0/24",
]

# 实测有独立落地的节点，按顺序轮。clash_scan_more.py 扫出的 egress_map.json
# 会自动合并进来（每个网段只取一个节点），所以轮换池会随扫描结果变宽。
BASE_NODES = [
    "🇭🇰 香港-优质节点",      # 183.87.152.163
    "🇹🇼 台湾-1",            # 111.252.187.76
    "Reality-ST-443",        # 107.172.55.200
    "CF-443",
    "CF-2053",
    "电信私优-1",
    "移动私优-1",
]

EGRESS_MAP = os.environ.get("EGRESS_MAP") or os.path.join(DATA_DIR, "egress_map.json")


def _load_nodes():
    nodes = list(BASE_NODES)
    try:
        with open(EGRESS_MAP, encoding="utf-8") as f:
            m = json.load(f)
        for _seg, names in m.items():
            for n in names[:1]:            # 每个网段取一个代表节点
                if n not in nodes:
                    nodes.append(n)
    except Exception:
        pass
    return nodes


NODES = _load_nodes()

THROTTLE_MARKS = ("too many accounts attempted", "too many verification attempts")
DEFAULT_COOLDOWN = 3600 * 6   # 一个 IP 被封后默认静默 6 小时

# 注册跑完回到这个节点：所有 key 的白名单都包含它的网段，号池最不容易掉线
# 能用环境变量覆盖 —— 容器里接的 mihomo 节点名跟宿主机不一样，硬编码会切不过去。
# 设成空字符串（HOME_NODE=）表示「不回归」，交给 mihomo 自己的 url-test 选优。
HOME_NODE = (os.environ["HOME_NODE"] if "HOME_NODE" in os.environ
             else "🇰🇷 韩国-2")
HOME_CIDR = (os.environ["HOME_CIDR"] if "HOME_CIDR" in os.environ
             else "211.173.70.0/24")


# ------------------------------------------------------------------ clash
def _clash():
    spec = importlib.util.spec_from_file_location("cp", os.path.join(HERE, "clash_pipe.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def current_node():
    try:
        return _clash().now_node()
    except Exception:
        return ""


def current_group():
    try:
        return _clash().resolve_group()
    except Exception:
        return ""


def current_group_type():
    try:
        return _clash().group_type() or "?"
    except Exception:
        return "?"


_CLASH_OK = None


def clash_available(refresh=False):
    """控制端口能不能用。不能用（比如容器里没接 mihomo）就不做 IP 轮换。"""
    global _CLASH_OK
    if _CLASH_OK is None or refresh:
        try:
            _CLASH_OK = bool(_clash().available())
        except Exception:
            _CLASH_OK = False
    return _CLASH_OK


def switchable():
    """当前代理组能不能手动指定节点。订阅里的「自动选择 / 优质节点」是 url-test，不行。"""
    try:
        return bool(_clash().switchable())
    except Exception:
        return False


def switch_node(name):
    try:
        cp = _clash()
        ok, st, d = cp.switch(cp.resolve_group(), name)
        if ok:
            time.sleep(1.2)
        return ok
    except Exception:
        return False


# 非落地节点，切过去也没用
NON_EXIT = ("direct", "reject", "reject-drop", "pass", "compatible", "global", "dns")


def candidates():
    """可切的节点：优先问 mihomo 要订阅里的真实列表，拿不到才用硬编码兜底。

    Windows 上那份硬编码节点名是 Clash Verge 订阅里的；容器里换成另一份订阅后
    名字就不同了。所以只要控制端口通，节点清单一律从 mihomo 现拉 ——
    订阅改了、重订了，这里自动跟着变，不用改代码。
    """
    try:
        ns, _ = _clash().nodes()
        ns = [n for n in ns if n and n.lower().strip() not in NON_EXIT]
        if ns:
            known = [n for n in NODES if n in ns]     # 已知可用的排前面
            rest = [n for n in ns if n not in known]
            return known + rest
    except Exception:
        pass
    return list(NODES)


# ------------------------------------------------------------------ egress
def egress_ip(rounds=3, timeout=12):
    """探测当前出口 IP。网络抖动时多试几轮，全失败才返回空串。"""
    for _ in range(rounds):
        for url in ("https://api.ipify.org", "https://icanhazip.com", "https://ifconfig.me/ip"):
            try:
                ip = urllib.request.urlopen(url, timeout=timeout).read().decode().strip().split()[0]
                if ip.count(".") == 3:
                    return ip
            except Exception:
                continue
        time.sleep(1.2)
    return ""


PROBE_URLS = ("https://api.ipify.org", "https://icanhazip.com", "https://ifconfig.me/ip")


def _probe(timeout=5):
    """换节点后快速探出口：单轮、最多 2 个站点。

    早期版本是 3 轮 × 3 站点 × 12s —— 一个死节点能耗 95s，扫一轮节点就三分半。
    现在死节点最多 10s，配合 is_dead 记账，第二次就直接跳过。
    """
    for url in PROBE_URLS[:2]:
        try:
            ip = urllib.request.urlopen(url, timeout=timeout).read().decode().strip().split()[0]
            if ip.count(".") == 3:
                return ip
        except Exception:
            continue
    return ""


def _node_cidr_map():
    """node → 已知出口 /24（来自 egress_map.json，clash_scan_more.py 扫出来的）。"""
    out = {}
    try:
        with open(EGRESS_MAP, encoding="utf-8") as f:
            m = json.load(f)
        for cidr, names in m.items():
            for n in names:
                out.setdefault(n, cidr)
    except Exception:
        pass
    return out


def cidr_of(ip):
    return ".".join(ip.split(".")[:3]) + ".0/24" if ip.count(".") == 3 else ""


def egress_cidr():
    return cidr_of(egress_ip())


# ------------------------------------------------------------------ 记账
def _load():
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"ips": {}}


def _save(d):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=2)
    os.replace(tmp, STATE_FILE)


def is_throttled(cidr, state=None):
    d = state if state is not None else _load()
    rec = (d.get("ips") or {}).get(cidr) or {}
    return float(rec.get("until") or 0) > time.time()


DEAD_TTL = 3600     # 探测不到出口的节点，一小时内不再优先选


def is_dead(node, state=None):
    d = state if state is not None else _load()
    return float((d.get("dead") or {}).get(node) or 0) > time.time()


def mark_dead(node, seconds=DEAD_TTL):
    d = _load()
    d.setdefault("dead", {})[node] = time.time() + seconds
    _save(d)


def clear_dead(node):
    d = _load()
    dead = d.get("dead") or {}
    if node in dead:
        dead.pop(node, None)
        d["dead"] = dead
        _save(d)


def mark_throttled(cidr, reason="", seconds=DEFAULT_COOLDOWN):
    d = _load()
    ips = d.setdefault("ips", {})
    rec = ips.setdefault(cidr, {"accounts": 0})
    rec["until"] = time.time() + seconds
    rec["reason"] = reason[:160]
    rec["marked_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    rec["accounts"] = int(rec.get("accounts") or 0)
    _save(d)
    return rec


def mark_good(cidr):
    d = _load()
    ips = d.setdefault("ips", {})
    rec = ips.setdefault(cidr, {})
    rec["accounts"] = int(rec.get("accounts") or 0) + 1
    rec.pop("until", None)
    rec.pop("reason", None)
    _save(d)


def status():
    d = _load()
    cur_ip = egress_ip()
    cur = cidr_of(cur_ip)
    nodes = []
    try:
        nodes, _ = _clash().nodes()
    except Exception:
        nodes = []
    return {
        "node": current_node(),
        "node_count": len(nodes),
        "nodes": nodes,
        "ip": cur_ip,
        "cidr": cur,
        "throttled_now": is_throttled(cur) if cur else False,
        "known_cidrs": KNOWN_CIDRS,
        "ips": d.get("ips") or {},
        "dead": {k: round(v - time.time()) for k, v in (d.get("dead") or {}).items()
                 if v > time.time()},
    }


# ------------------------------------------------------------------ 轮换
def _remember(node, seg):
    """把探测到的 node → /24 写回 egress_map.json，下次直接按已知映射过滤。

    没有这一步，BASE_NODES 里那几个「同段节点」（CF-443 / CF-2053 / 电信私优 / 移动私优
    全落在 107.172.55.0/24）每次都要一个个切过去再探测，才发现是同段。
    """
    if not node or not seg:
        return
    try:
        try:
            with open(EGRESS_MAP, encoding="utf-8") as f:
                m = json.load(f)
        except Exception:
            m = {}
        names = m.setdefault(seg, [])
        if node not in names:
            names.append(node)
            tmp = EGRESS_MAP + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(m, f, ensure_ascii=False, indent=2)
            os.replace(tmp, EGRESS_MAP)
    except Exception:
        pass


def _scan(cands, log, st, should_stop=None):
    """在一批候选节点里找可用落地。st 里带 tried / n / tries / state，跨两轮共用。"""
    for node in cands:
        if should_stop and should_stop():
            log("[ip] 任务已停止，不再找节点")
            return None
        if st["tries"] and st["n"] >= st["tries"]:
            return None
        if node == current_node():
            continue
        st["n"] += 1
        log(f"[ip] 切换节点 → {node}")
        if not switch_node(node):
            log(f"[ip] 切换失败 {node}")
            continue
        time.sleep(1.2)
        ip = _probe()
        seg = cidr_of(ip)
        if not seg:
            log(f"[ip] {node} 探测不到出口（记 1 小时，先不用它）")
            mark_dead(node)
            continue
        clear_dead(node)
        _remember(node, seg)
        if seg in st["tried"]:
            log(f"[ip] {node} 出口仍是 {seg}（同段），跳过")
            continue
        st["tried"].add(seg)
        if is_throttled(seg, st["state"]):
            log(f"[ip] {node} → {ip} 该段仍在封禁期，继续找")
            continue
        log(f"[ip] {node} → {ip} 可用")
        return node, ip, seg
    return None


def rotate(log=print, skip_current=True, tries=None, should_stop=None):
    """切到一个没被限流的落地 IP。返回 (node, ip, cidr) 或 None。

    should_stop: 可选回调，返回 True 时立刻停止找节点（任务被手动停止）。

    分两轮找：
      第一轮只用「出口网段没被封 + 最近没探测失败」的节点 —— 靠 egress_map.json 的
            已知映射和 dead 记账直接排除，不切过去、不探测；
      第二轮才回头看被排除的那些（可能已经解封 / 网络恢复了），顺序照旧。
    """
    known = _node_cidr_map()
    state = _load()
    if not clash_available():
        log("[ip] 没有可用的 mihomo 控制端口（设 CLASH_API 才启用换 IP），跳过轮换")
        return None
    if not switchable():
        # 订阅挂的是 url-test / fallback 组，节点由 mihomo 按延迟自动选，
        # 手动指定节点会 400。这时上游质量交给 mihomo，注册流程照跑。
        log(f"[ip] 代理组 {current_group()} 不是 selector（{current_group_type()}），"
            f"节点由 mihomo 自动选优，跳过手动轮换")
        return None
    order = candidates()
    if skip_current:
        cur = current_node()
        order = [n for n in order if n != cur]

    fresh, stale = [], []
    for n in order:
        c = known.get(n) or ""
        bad = (c and is_throttled(c, state)) or is_dead(n, state)
        (stale if bad else fresh).append(n)
    if stale:
        log(f"[ip] 已知不可用（被封/探测失败）{len(stale)} 个先跳过："
            f"{', '.join(stale[:6])}{' …' if len(stale) > 6 else ''}")

    st = {"tried": set(), "n": 0, "tries": tries, "state": state}
    got = _scan(fresh, log, st, should_stop)
    if got:
        return got
    if stale:
        log(f"[ip] 干净节点没找到，回头看那 {len(stale)} 个")
        got = _scan(stale, log, st, should_stop)
        if got:
            return got
    log("[ip] 没有找到未封禁的落地，保持当前节点")
    return None


def ensure_clean(log=print, should_stop=None):
    """确保当前出口没被封；被封才轮换。返回 (ip, cidr, rotated)。

    探测不到 IP 不等于被封 —— 那通常是代理抖动。这种情况不切节点，
    交给上层重试，避免把别人的在途请求打断。
    """
    ip = egress_ip()
    if not ip:
        log("[ip] 出口探测失败（代理抖动），本轮不切节点")
        return "", "", False
    seg = cidr_of(ip)
    if not is_throttled(seg):
        return ip, seg, False
    log(f"[ip] 当前出口 {ip} 已被限流，开始轮换")
    got = rotate(log=log, should_stop=should_stop)
    if got:
        return got[1], got[2], True
    return ip, seg, False


def is_throttle_error(msg):
    m = (msg or "").lower()
    return any(k in m for k in THROTTLE_MARKS)


def restore_home(log=print, force=False):
    """注册结束回到 HOME_NODE —— 它被所有 key 的白名单覆盖，号池不会因为换 IP 掉线。

    但家节点自己也可能在封禁期：这时候回去等于把刚验证好的出口扔掉，
    下一个账号还得重新扫一遍。所以封禁期内不回归（force=True 可强制）。
    """
    if not clash_available():
        return False
    if not HOME_NODE:
        # 空 = 不管节点。订阅 + url-test 自动选优的场景就该这么配，
        # 应用层别去覆盖 mihomo 自己的选择。
        return False
    if not switchable():
        log(f"[ip] 代理组 {current_group()} 是 {current_group_type()}，节点自动选优，不回归家节点")
        return False
    if not force and is_throttled(HOME_CIDR):
        log(f"[ip] 家节点 {HOME_CIDR} 仍在封禁期，不回归（保持当前出口）")
        return False
    cur = current_node()
    if cur == HOME_NODE:
        return False
    ip = egress_ip()
    if ip and cidr_of(ip) == HOME_CIDR:
        return False
    log(f"[ip] 回归兼容节点 {HOME_NODE}")
    if not switch_node(HOME_NODE):
        log(f"[ip] 回归失败，保持 {cur}")
        return False
    time.sleep(1.5)
    return True


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "status":
        print(json.dumps(status(), ensure_ascii=False, indent=2))
    elif cmd == "rotate":
        print(rotate())
    elif cmd == "clear":
        _save({"ips": {}})
        print("已清空限流记账")
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
