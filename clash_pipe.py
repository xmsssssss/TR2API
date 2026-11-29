#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""操作 mihomo 的 external-controller：切换代理组节点（换出口 IP）。

两种接法，按环境自动选：
  · Windows：Clash Verge 的命名管道 \\\\.\\pipe\\verge-mihomo-...（默认，免开端口）
  · Linux / 容器：HTTP 控制端口，设 CLASH_API=http://127.0.0.1:9090

  CLASH_SECRET   控制端口 secret，默认 set-your-secret
  CLASH_TIMEOUT  单次请求超时秒数，默认 8

用法:
  python clash_pipe.py groups
  python clash_pipe.py ls <group>
  python clash_pipe.py now <group>
  python clash_pipe.py set <group> <node>
  python clash_pipe.py ping          # 控制端口通不通
"""
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

PIPE = (r"\\.\pipe\verge-mihomo-production-"
        r"a5257e7d8033085de3de4d4040a464323451f9fd6037da29251d0d31acc771c3")
SECRET = os.environ.get("CLASH_SECRET") or "set-your-secret"
API = (os.environ.get("CLASH_API") or os.environ.get("CLASH_API_URL") or "").strip().rstrip("/")
TIMEOUT = float(os.environ.get("CLASH_TIMEOUT", "8"))
# 要切的那个代理组。Clash 订阅一般叫 PROXY，但「节点选择」之类也很常见，
# 所以留一个自动探测：CLASH_GROUP 指错了也能自己找回来。
GROUP = (os.environ.get("CLASH_GROUP") or "PROXY").strip()

# 控制端口在本机，别被 HTTP_PROXY 拐走
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _p(name):
    """代理组/节点名可能带中文、空格、emoji，拼进 URL 前必须编码。"""
    return urllib.parse.quote(str(name), safe="")


def groups():
    """所有可切的组：{name: {type, now, all}}。"""
    st, d = call("GET", "/proxies")
    out = {}
    for name, p in (d.get("proxies") or {}).items():
        if p.get("type") in ("Selector", "URLTest", "Fallback", "LoadBalance"):
            out[name] = p
    return out


def resolve_group():
    """找当前真正能切的组：CLASH_GROUP → PROXY → 第一个 Selector → 组数最多的那个。"""
    try:
        gs = groups()
    except Exception:
        return GROUP
    if GROUP in gs:
        return GROUP
    if "PROXY" in gs:
        return "PROXY"
    sel = [(n, p) for n, p in gs.items() if p.get("type") == "Selector"]
    if sel:
        sel.sort(key=lambda kv: -len(kv[1].get("all") or []))
        return sel[0][0]
    if gs:
        return max(gs, key=lambda n: len(gs[n].get("all") or []))
    return GROUP


def nodes(group=None):
    """(所有可切节点, 当前节点)。订阅换了名字这里就跟着变，不用改代码。"""
    g = group or resolve_group()
    st, d = call("GET", f"/proxies/{_p(g)}")
    return list(d.get("all") or []), (d.get("now") or "")


def now_node(group=None):
    g = group or resolve_group()
    st, d = call("GET", f"/proxies/{_p(g)}")
    return d.get("now") or ""


def switch(group, name):
    st, d = call("PUT", f"/proxies/{_p(group)}", {"name": name})
    return ("204" in st) or ("200" in st), st, d


def group_type(group=None):
    """组的类型：Selector / URLTest / Fallback / LoadBalance / ..."""
    g = group or resolve_group()
    try:
        st, d = call("GET", f"/proxies/{_p(g)}")
        return (d.get("type") or "") if isinstance(d, dict) else ""
    except Exception:
        return ""


def switchable(group=None):
    """只有 Selector 能手动指定节点。

    url-test / fallback / load-balance 由 mihomo 自己选，PUT 会 400 ——
    订阅里常见的「自动选择」「优质节点」就是这种组，硬切只会白报错。
    """
    return group_type(group) == "Selector"


def _http(method, path, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(API + path, data=body, method=method,
                                 headers={"Authorization": "Bearer " + SECRET,
                                          "Content-Type": "application/json"})
    try:
        with _OPENER.open(req, timeout=TIMEOUT) as r:
            txt = r.read().decode("utf-8", "replace")
            return str(r.status), json.loads(txt or "{}")
    except urllib.error.HTTPError as e:
        return str(e.code), {"raw": e.read()[:300].decode("utf-8", "replace")}


def _pipe(method, path, payload=None):
    body = b"" if payload is None else json.dumps(payload).encode()
    req = (f"{method} {path} HTTP/1.1\r\n"
           f"Host: localhost\r\n"
           f"Authorization: Bearer {SECRET}\r\n"
           f"Content-Type: application/json\r\n"
           f"Content-Length: {len(body)}\r\n"
           f"Connection: close\r\n\r\n").encode() + body
    with open(PIPE, "r+b", buffering=0) as f:
        f.write(req)
        chunks = []
        while True:
            b = f.read(65536)
            if not b:
                break
            chunks.append(b)
    raw = b"".join(chunks)
    head, _, rest = raw.partition(b"\r\n\r\n")
    status = head.split(b"\r\n", 1)[0].decode(errors="replace")
    # chunked?
    if b"transfer-encoding: chunked" in head.lower():
        out, pos = [], 0
        while pos < len(rest):
            e = rest.find(b"\r\n", pos)
            if e < 0:
                break
            try:
                n = int(rest[pos:e], 16)
            except ValueError:
                break
            if n == 0:
                break
            out.append(rest[e + 2:e + 2 + n])
            pos = e + 2 + n + 2
        rest = b"".join(out)
    try:
        return status, json.loads(rest.decode(errors="replace") or "{}")
    except Exception:
        return status, {"raw": rest[:400].decode(errors="replace")}


def call(method, path, payload=None):
    """优先用 CLASH_API（Linux/容器）；Windows 没设就走命名管道，管道不通再回落 HTTP。"""
    if API:
        return _http(method, path, payload)
    if sys.platform != "win32":
        raise OSError("没有可用的 mihomo 控制端口：请设置 CLASH_API=http://host:9090")
    try:
        return _pipe(method, path, payload)
    except (OSError, FileNotFoundError):
        raise OSError("命名管道不可用，且未设置 CLASH_API")


def available():
    """控制端口是否真的能操作（决定注册流程要不要做 IP 轮换）。"""
    try:
        st, _ = call("GET", "/version")
        # HTTP 状态串：管道是 "HTTP/1.1 200 OK"，控制端口是 "200" —— 找 3 位数字那个
        return any(t.isdigit() and t == "200" for t in st.split())
    except Exception:
        return False


def main():
    args = sys.argv[1:]
    cmd = args[0] if args else "groups"
    if cmd == "ping":
        print("api:", API or "(命名管道)")
        print("group:", GROUP, "-> 实际用:", resolve_group())
        print("available:", available())
        try:
            st, d = call("GET", "/version")
            print(st, json.dumps(d, ensure_ascii=False)[:300])
            ns, now = nodes()
            print(f"节点 {len(ns)} 个, 当前 {now}")
        except Exception as e:
            print("ERR", e)
        return
    if cmd == "groups":
        gs = groups()
        print("组数:", len(gs), "| 当前用:", resolve_group())
        for name, p in gs.items():
            print(f"  [{p['type']:<10}] {name}  now={p.get('now')}  n={len(p.get('all') or [])}")
    elif cmd == "nodes":
        # 不传组名就自动选
        g = args[1] if len(args) > 1 else None
        g = g or resolve_group()
        ns, now = nodes(g)
        print(f"组 {g} · {len(ns)} 个节点 · 当前 {now}")
        for i, n in enumerate(ns):
            print(f"  {i:3d}  {n}{'  <=' if n == now else ''}")
    elif cmd == "ls":
        g = args[1] if len(args) > 1 else resolve_group()
        ns, now = nodes(g)
        print(f"组 {g} · 当前 {now}")
        for i, n in enumerate(ns):
            print(f"  {i:3d}  {n}{'  <=' if n == now else ''}")
    elif cmd == "now":
        g = args[1] if len(args) > 1 else None
        g = g or resolve_group()
        print(g, "->", now_node(g))
    elif cmd == "set":
        # set <node>           自动选组
        # set <group> <node>   指定组
        if len(args) >= 3:
            g, node = args[1], args[2]
        elif len(args) == 2:
            g, node = resolve_group(), args[1]
        else:
            print("用法: set <node>  或  set <group> <node>")
            return
        ok, st, d = switch(g, node)
        print(f"切到 {node}: {'成功' if ok else '失败'}  [{g}] {st}",
              json.dumps(d, ensure_ascii=False)[:200])
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
