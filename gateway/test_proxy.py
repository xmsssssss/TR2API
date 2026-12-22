#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""上游代理：SOCKS5 / SOCKS5h / SOCKS4a / HTTP CONNECT，含认证、切换、持久化。

这里自带三个极简代理服务端（SOCKS5、SOCKS4a、HTTP CONNECT），
用来验证网关那一侧真的把协议走完了 —— 而不是「配置读进去了就算过」。

重点验的几件事：
  · socks5 在本地解析域名（发 IP），socks5h 把域名原样发给代理（发域名）；
  · 认证对不对：对的能通，错的必须报错并且归类成 proxy（不是 timeout）；
  · http 代理的 CONNECT 老行为不能被改坏；
  · 换代理后立刻生效，并且把复用池里走旧出口的连接丢掉；
  · 走 socks 也能 keep-alive 复用（连接池照常工作）。
"""
import base64
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable
MOCK_PORT = 8797
SOCKS_PORT = 8796
HTTPP_PORT = 8795
GW_PORT = 8894
TMP = os.path.join(HERE, "_test_proxy")
os.makedirs(TMP, exist_ok=True)
KEYS = os.path.join(TMP, "keys.json")
STATE = os.path.join(TMP, "state.json")
POLICY = os.path.join(TMP, "policy.json")
TOKENS = os.path.join(TMP, "tokens.json")
REQ = os.path.join(TMP, "requests.jsonl")
PROXY_FILE = os.path.join(TMP, "proxy.json")
ADMIN = "proxy-test-token"
KEY = "sk-proxytest"

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
PROCS = []
SRVRS = []
fails = []


# ------------------------------------------------------------------ 极简代理
def _rx(sock, n):
    buf = b""
    while len(buf) < n:
        c = sock.recv(n - len(buf))
        if not c:
            raise OSError("eof")
        buf += c
    return buf


def _relay(a, b):
    def pump(src, dst):
        try:
            while True:
                d = src.recv(65536)
                if not d:
                    break
                dst.sendall(d)
        except Exception:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except Exception:
                    pass
                try:
                    s.close()
                except Exception:
                    pass
    t = threading.Thread(target=pump, args=(a, b), daemon=True)
    t.start()
    pump(b, a)


class _Srvr(threading.Thread):
    daemon = True

    def __init__(self, port):
        super().__init__(daemon=True)
        self.port = port
        self.hits = []
        self.lock = threading.Lock()
        self._stop = threading.Event()
        self._s = None

    def open(self):
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", self.port))
        s.listen(64)
        s.settimeout(0.2)
        self._s = s
        self.start()
        return self

    def close(self):
        self._stop.set()
        try:
            self._s.close()
        except Exception:
            pass

    def run(self):
        while not self._stop.is_set():
            try:
                c, _ = self._s.accept()
            except socket.timeout:
                continue
            except Exception:
                return
            threading.Thread(target=self.handle_guard, args=(c,), daemon=True).start()

    def handle_guard(self, c):
        try:
            self.handle(c)
        except Exception:
            try:
                c.close()
            except Exception:
                pass

    def rec(self, **kw):
        with self.lock:
            self.hits.append(kw)

    def handle(self, c):
        raise NotImplementedError


class SocksSrv(_Srvr):
    """同时支持 SOCKS5（可选用户名密码）和 SOCKS4/4a。"""

    def __init__(self, port, user=None, pwd=None):
        super().__init__(port)
        self.user, self.pwd = user, pwd

    def handle(self, c):
        ver = _rx(c, 1)
        if ver == b"\x05":
            self._v5(c)
        elif ver == b"\x04":
            self._v4(c)
        else:
            c.close()

    def _dial(self, c, host, port):
        try:
            up = socket.create_connection((host, port), timeout=8)
        except Exception as e:
            return e
        return up

    def _v5(self, c):
        n = _rx(c, 1)[0]
        methods = _rx(c, n)
        if self.user is not None:
            if 0x02 not in methods:
                c.sendall(b"\x05\xff")
                c.close()
                return
            c.sendall(b"\x05\x02")
            _rx(c, 1)
            ul = _rx(c, 1)[0]
            u = _rx(c, ul).decode("utf-8", "replace")
            pl = _rx(c, 1)[0]
            p = _rx(c, pl).decode("utf-8", "replace")
            if u == self.user and p == self.pwd:
                c.sendall(b"\x01\x00")
            else:
                self.rec(kind="auth_fail", user=u)
                c.sendall(b"\x01\x01")
                c.close()
                return
        else:
            if 0x00 not in methods:
                c.sendall(b"\x05\xff")
                c.close()
                return
            c.sendall(b"\x05\x00")

        hdr = _rx(c, 4)
        atyp = hdr[3]
        if atyp == 1:
            host = socket.inet_ntoa(_rx(c, 4))
        elif atyp == 3:
            ln = _rx(c, 1)[0]
            host = _rx(c, ln).decode("utf-8")
        elif atyp == 4:
            host = socket.inet_ntop(socket.AF_INET6, _rx(c, 16))
        else:
            c.sendall(b"\x05\x08\x00\x01" + b"\x00" * 6)
            c.close()
            return
        port = int.from_bytes(_rx(c, 2), "big")
        self.rec(kind="v5", atyp=atyp, host=host, port=port)
        up = self._dial(c, host, port)
        if isinstance(up, Exception):
            c.sendall(b"\x05\x05\x00\x01" + b"\x00" * 6)
            c.close()
            return
        c.sendall(b"\x05\x00\x00\x01" + b"\x00" * 6)
        _relay(c, up)

    def _v4(self, c):
        _rx(c, 1)                       # CD
        port = int.from_bytes(_rx(c, 2), "big")
        ip = _rx(c, 4)
        uid = b""
        while True:
            ch = _rx(c, 1)
            if ch == b"\x00":
                break
            uid += ch
        host = socket.inet_ntoa(ip)
        if ip[:3] == b"\x00\x00\x00" and ip[3] != 0:      # 4a：域名在 userid 后面
            dom = b""
            while True:
                ch = _rx(c, 1)
                if ch == b"\x00":
                    break
                dom += ch
            host = dom.decode("utf-8")
        self.rec(kind="v4", atyp=3 if ip[3] != 0 and ip[:3] == b"\x00\x00\x00" else 1,
                 host=host, port=port, userid=uid.decode("utf-8", "replace"))
        up = self._dial(c, host, port)
        if isinstance(up, Exception):
            c.sendall(b"\x00\x5b" + b"\x00" * 6)
            c.close()
            return
        c.sendall(b"\x00\x5a" + b"\x00" * 6)
        _relay(c, up)


class HttpSrv(_Srvr):
    """HTTP CONNECT 代理。可选 Basic 认证。"""

    def __init__(self, port, user=None, pwd=None):
        super().__init__(port)
        self.user, self.pwd = user, pwd

    def handle(self, c):
        data = b""
        while b"\r\n\r\n" not in data:
            d = c.recv(4096)
            if not d:
                c.close()
                return
            data += d
        head, _rest = data.split(b"\r\n\r\n", 1)
        lines = head.decode("latin-1").split("\r\n")
        parts = lines[0].split(" ")
        if len(parts) < 2 or parts[0].upper() != "CONNECT":
            c.sendall(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
            c.close()
            return
        target = parts[1]
        host, _, port = target.rpartition(":")
        port = int(port or 443)
        if self.user is not None:
            got = ""
            for ln in lines[1:]:
                if ln.lower().startswith("proxy-authorization:"):
                    got = ln.split(":", 1)[1].strip()
            want = "Basic " + base64.b64encode(
                f"{self.user}:{self.pwd}".encode()).decode()
            if got != want:
                self.rec(kind="auth_fail", target=target)
                c.sendall(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                c.close()
                return
        self.rec(kind="connect", host=host, port=port, target=target)
        try:
            up = socket.create_connection((host, port), timeout=8)
        except Exception:
            c.sendall(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
            c.close()
            return
        c.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        _relay(c, up)


# ------------------------------------------------------------------ 网关
def start(args, env=None):
    e = dict(os.environ)
    e.update(env or {})
    e["NO_PROXY"] = "127.0.0.1,localhost"
    e.pop("http_proxy", None)
    e.pop("HTTP_PROXY", None)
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


def call(port, path, body=None, token=ADMIN, timeout=120, headers=None):
    h = dict(headers or {})
    if token:
        h["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data,
                                 method="POST" if data is not None else "GET", headers=h)
    try:
        with OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


def jcall(port, path, body=None, **kw):
    st, txt = call(port, path, body, **kw)
    try:
        return st, json.loads(txt)
    except Exception:
        return st, {"_raw": txt[:400]}


def set_proxy(raw, test=False):
    return jcall(GW_PORT, "/admin/proxy", {"proxy": raw, "test": test})


def models():
    return call(GW_PORT, "/v1/models", token=KEY)


def gw_env():
    return {"PORT": str(GW_PORT), "UPSTREAM": f"http://localhost:{MOCK_PORT}",
            "KEYS_FILE": KEYS, "STATE_FILE": STATE, "POLICY_FILE": POLICY,
            "TOKENS_FILE": TOKENS, "REQ_FILE": REQ,
            "BAD_BODY_FILE": os.path.join(TMP, "bad.jsonl"),
            "MODELS_CACHE_TTL": "0",
            "PROXY_FILE": PROXY_FILE, "PROXY": "",
            "ADMIN_TOKEN": ADMIN, "KEY_LIMIT": "10", "COOLDOWN": "86400",
            "HEALTH_WARMUP": "999", "NET_TRY_LIMIT": "2", "TIMEOUT_RETRY_LIMIT": "0"}


def main():
    with open(KEYS, "w", encoding="utf-8") as f:
        json.dump({"keys": [{"api_key": KEY}]}, f)
    for p in (STATE, POLICY, TOKENS, REQ, PROXY_FILE):
        if os.path.exists(p):
            os.remove(p)
    with open(POLICY, "w", encoding="utf-8") as f:
        json.dump({"free_only": False, "pattern": ["free"], "cache_ratio": 1.0,
                   "cache_mode": "pass"}, f)
    with open(TOKENS, "w", encoding="utf-8") as f:
        json.dump({"tokens": [KEY]}, f)

    socks = SocksSrv(SOCKS_PORT).open()
    socksauth = SocksSrv(SOCKS_PORT + 10, user="u1", pwd="p@ss").open()
    httpp = HttpSrv(HTTPP_PORT).open()
    httppauth = HttpSrv(HTTPP_PORT + 10, user="u1", pwd="p@ss").open()
    SRVRS.extend([socks, socksauth, httpp, httppauth])

    start([os.path.join(HERE, "mock_upstream.py"), str(MOCK_PORT)], {"MOCK_DELAY": "0"})
    start([os.path.join(HERE, "server.py"), str(GW_PORT)], gw_env())
    assert wait(f"http://127.0.0.1:{MOCK_PORT}/stats"), "mock not ready"
    assert wait(f"http://127.0.0.1:{GW_PORT}/health"), "gateway not ready"
    print("[1] ready")

    # ---- 初始状态：直连
    st, d = jcall(GW_PORT, "/admin/proxy")
    p = d.get("proxy") or {}
    ok = st == 200 and p.get("kind") == "direct" and not p.get("enabled")
    print(f"[2] 初始: kind={p.get('kind')} desc={p.get('desc')} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"initial proxy state wrong: {d}")

    # ---- SOCKS5（不带认证）：能通，且本地解析域名 → 发的是 IP
    st, d = set_proxy(f"socks5://127.0.0.1:{SOCKS_PORT}", test=True)
    st2, txt = models()
    hits = [h for h in socks.hits if h.get("kind") == "v5"]
    ok = (st == 200 and d.get("ok") and (d.get("test") or {}).get("ok") is True
          and st2 == 200 and hits and hits[-1]["atyp"] == 1)
    print(f"[3] socks5 直连: set={st} test_ok={(d.get('test') or {}).get('ok')} "
          f"models={st2} 代理收到 atyp={hits[-1]['atyp'] if hits else '?'} "
          f"host={hits[-1]['host'] if hits else '?'} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"socks5 basic failed: {st} {d} {st2} {txt[:120]} {hits[-3:]}")

    # ---- SOCKS5h：域名原样给代理（atyp=3，host=localhost）
    n0 = len(socks.hits)
    st, d = set_proxy(f"socks5h://127.0.0.1:{SOCKS_PORT}", test=True)
    st2, txt = models()
    new = socks.hits[n0:]
    v5 = [h for h in new if h.get("kind") == "v5"]
    ok = (st == 200 and st2 == 200 and v5 and
          all(h["atyp"] == 3 and h["host"] == "localhost" for h in v5))
    print(f"[4] socks5h: models={st2} 代理收到 {[(h['atyp'], h['host']) for h in v5]} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"socks5h should send domain: {st2} {txt[:100]} {v5}")

    # ---- SOCKS5 + 认证：密码对 → 通；密码错 → 明确报错
    st, d = set_proxy(f"socks5://u1:p%40ss@127.0.0.1:{SOCKS_PORT + 10}", test=True)
    st2, txt = models()
    ok = st == 200 and (d.get("test") or {}).get("ok") is True and st2 == 200
    print(f"[5] socks5 认证(对): test_ok={(d.get('test') or {}).get('ok')} models={st2} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"socks5 auth ok-case failed: {st} {d} {st2} {txt[:120]}")

    st, d = set_proxy(f"socks5://u1:wrong@127.0.0.1:{SOCKS_PORT + 10}", test=True)
    t = d.get("test") or {}
    st2, txt = models()
    j = {}
    try:
        j = json.loads(txt)
    except Exception:
        pass
    ok = (st == 200 and t.get("ok") is False and "认证" in str(t.get("error") or "")
          and st2 in (502, 504))
    print(f"[6] socks5 认证(错): test_ok={t.get('ok')} err={str(t.get('error'))[:40]} "
          f"models={st2} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"socks5 bad-auth should fail cleanly: {d} {st2} {txt[:120]}")

    # ---- 失败要归类成 proxy，不能落到 timeout
    st, d = jcall(GW_PORT, "/admin/diag/errors?window=1h&kind=proxy")
    ok = st == 200 and (d.get("matched") or 0) >= 1
    print(f"[7] 归类 proxy: matched={d.get('matched')} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"proxy failures should be kind=proxy: {d.get('by_kind')}")

    # ---- SOCKS4a
    n0 = len(socks.hits)
    st, d = set_proxy(f"socks4a://127.0.0.1:{SOCKS_PORT}", test=True)
    st2, txt = models()
    v4 = [h for h in socks.hits[n0:] if h.get("kind") == "v4"]
    ok = (st == 200 and st2 == 200 and v4 and v4[-1]["atyp"] == 3
          and v4[-1]["host"] == "localhost")
    print(f"[8] socks4a: models={st2} 代理收到 {[(h['atyp'], h['host']) for h in v4]} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"socks4a failed: {st} {d} {st2} {txt[:100]} {v4}")

    # ---- SOCKS4（不带 a）：域名本地解析成 IP
    n0 = len(socks.hits)
    st, d = set_proxy(f"socks4://127.0.0.1:{SOCKS_PORT}", test=True)
    st2, txt = models()
    v4 = [h for h in socks.hits[n0:] if h.get("kind") == "v4"]
    ok = st == 200 and st2 == 200 and v4 and v4[-1]["atyp"] == 1
    print(f"[9] socks4: models={st2} atyp={v4[-1]['atyp'] if v4 else '?'} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"socks4 failed: {st2} {txt[:100]} {v4}")

    # ---- HTTP CONNECT 老行为不能坏
    n0 = len(httpp.hits)
    st, d = set_proxy(f"http://127.0.0.1:{HTTPP_PORT}", test=True)
    st2, txt = models()
    ch = [h for h in httpp.hits[n0:] if h.get("kind") == "connect"]
    ok = st == 200 and st2 == 200 and ch and ch[-1]["host"] == "localhost"
    print(f"[10] http CONNECT: models={st2} 代理收到 {[(h['host'], h['port']) for h in ch]} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"http CONNECT proxy failed: {st} {d} {st2} {txt[:120]}")

    # ---- HTTP CONNECT + Basic 认证
    st, d = set_proxy(f"http://u1:p%40ss@127.0.0.1:{HTTPP_PORT + 10}", test=True)
    st2, txt = models()
    ok = st == 200 and (d.get("test") or {}).get("ok") is True and st2 == 200
    print(f"[11] http 认证(对): test_ok={(d.get('test') or {}).get('ok')} models={st2} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"http proxy auth failed: {d} {st2} {txt[:120]}")
    st, d = set_proxy(f"http://u1:bad@127.0.0.1:{HTTPP_PORT + 10}", test=True)
    st2, txt = models()
    ok = (st == 200 and (d.get("test") or {}).get("ok") is False and st2 in (502, 504))
    print(f"[12] http 认证(错): test_ok={(d.get('test') or {}).get('ok')} models={st2} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"http proxy bad auth should fail: {d} {st2}")

    # ---- 死代理
    st, d = set_proxy("socks5://127.0.0.1:1", test=True)
    st2, txt = models()
    ok = (st == 200 and (d.get("test") or {}).get("ok") is False and st2 in (502, 504))
    print(f"[13] 死代理: test_ok={(d.get('test') or {}).get('ok')} models={st2} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"dead proxy should fail: {d} {st2}")

    # ---- 非法配置：400，且当前配置不变（还是刚才那个死代理）
    st, d = set_proxy("ftp://h:21")
    st2, d2 = jcall(GW_PORT, "/admin/proxy")
    cur = (d2.get("proxy") or {}).get("desc")
    ok = (st == 400 and d.get("ok") is False and "socks5" in str(d.get("error") or "")
          and cur and cur.startswith("socks5://127.0.0.1:1"))
    print(f"[14] 非法配置: status={st} err={str(d.get('error'))[:40]} 当前仍是 {cur} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"invalid proxy should 400 and keep old: {st} {d} {cur}")

    # ---- 换代理要清空旧出口的复用连接
    set_proxy(f"socks5h://127.0.0.1:{SOCKS_PORT}")
    models()
    models()
    st, before = jcall(GW_PORT, "/health")
    b = json.loads(call(GW_PORT, "/health")[1]).get("conn_pool") or {}
    st, d = set_proxy(f"socks5h://127.0.0.1:{SOCKS_PORT}")
    dropped = d.get("dropped_conns")
    ok = st == 200 and isinstance(dropped, int) and dropped >= 1
    print(f"[15] 换代理清池: 换之前 idle={b.get('idle')} dropped_conns={dropped} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"proxy switch should drop idle conns: {d}")

    # ---- 走 socks 也能 keep-alive 复用
    set_proxy(f"socks5h://127.0.0.1:{SOCKS_PORT}")
    models()
    h1 = json.loads(call(GW_PORT, "/health")[1])["conn_pool"]
    models()
    h2 = json.loads(call(GW_PORT, "/health")[1])["conn_pool"]
    ok = h2["hits"] > h1["hits"]
    print(f"[16] socks 连接复用: hits {h1['hits']}→{h2['hits']} "
          f"misses {h1['misses']}→{h2['misses']} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"keepalive over socks broken: {h1} {h2}")

    # ---- 持久化：文件写了；新进程读同一个文件能起来
    ok = os.path.exists(PROXY_FILE)
    saved = ""
    if ok:
        with open(PROXY_FILE, encoding="utf-8") as f:
            saved = (json.load(f) or {}).get("proxy") or ""
    ok = ok and saved.startswith("socks5h://")
    print(f"[17] 持久化: file={os.path.basename(PROXY_FILE) if ok else '缺'} "
          f"内容={saved} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"proxy not persisted: exists={os.path.exists(PROXY_FILE)} {saved!r}")

    GW2 = GW_PORT + 1
    env2 = gw_env()
    env2.update({"PORT": str(GW2), "PROXY": "",
                 "STATE_FILE": os.path.join(TMP, "state2.json"),
                 "REQ_FILE": os.path.join(TMP, "req2.jsonl")})
    start([os.path.join(HERE, "server.py"), str(GW2)], env2)
    assert wait(f"http://127.0.0.1:{GW2}/health"), "gw2 not ready"
    st, d = jcall(GW2, "/admin/proxy")
    p2 = d.get("proxy") or {}
    st2, txt = call(GW2, "/v1/models", token=KEY)
    ok = st == 200 and p2.get("kind") == "socks5h" and st2 == 200
    print(f"[18] 重启后仍生效: kind={p2.get('kind')} models={st2} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"proxy.json not loaded at startup: {d} {st2} {txt[:100]}")

    # ---- /health 和 /admin/proxy 都不能漏密码
    st, d = set_proxy(f"socks5://u1:p%40ss@127.0.0.1:{SOCKS_PORT + 10}")
    _, health = call(GW_PORT, "/health")
    _, prx = call(GW_PORT, "/admin/proxy")
    ok = "p@ss" not in health and "p%40ss" not in health and "p@ss" not in prx
    print(f"[19] 密码不外泄: health={'***' in health} -> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append("password leaked in /health or /admin/proxy")

    # ---- 空字符串 = 回直连
    st, d = set_proxy("", test=True)
    st2, txt = models()
    ok = (st == 200 and (d.get("proxy") or {}).get("kind") == "direct"
          and st2 == 200)
    print(f"[20] 回直连: kind={(d.get('proxy') or {}).get('kind')} models={st2} "
          f"-> {'OK' if ok else 'FAIL'}")
    if not ok:
        fails.append(f"reset to direct failed: {d} {st2} {txt[:100]}")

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
        for s in SRVRS:
            try:
                s.close()
            except Exception:
                pass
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