# -*- coding: utf-8 -*-
"""网站登录密码：PBKDF2 哈希落盘 + HMAC 签名 cookie（无状态会话，重启不掉登录）。

- 没有 auth.json 时不校验（本地自用），页面会提示「未设置密码」
- 设置密码后 /  和 /api/* 都要登录；/v1/* 走对外 key，不受影响
- cookie 名 tr_session，值 "exp.hmac"，secret 存 auth.json，改密码不会踢掉其他会话以外的东西
"""
import base64
import hashlib
import hmac
import io
import json
import os
import secrets
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR") or HERE
AUTH_FILE = os.environ.get("AUTH_FILE") or os.path.join(DATA_DIR, "auth.json")
COOKIE_NAME = "tr_session"
SESSION_TTL = 7 * 86400
REFRESH_AT = 6 * 86400          # 剩余少于这个就续期
PBKDF2_ITER = 260000
MIN_LEN = 6

_lock = threading.Lock()
_cache = {"mtime": -1.0, "data": {}}

# 登录失败限流（内存，进程内有效）
_fails = {"n": 0, "until": 0.0}
MAX_FAILS = 5
LOCK_SECONDS = 60


# ------------------------------------------------------------------ 存储
def _load():
    try:
        st = os.stat(AUTH_FILE)
    except Exception:
        return {}
    with _lock:
        if _cache["mtime"] == st.st_mtime:
            return _cache["data"]
    try:
        with io.open(AUTH_FILE, encoding="utf-8") as f:
            d = json.load(f)
        if not isinstance(d, dict):
            d = {}
    except Exception:
        d = {}
    with _lock:
        _cache["mtime"] = st.st_mtime
        _cache["data"] = d
    return d


def _save(d):
    tmp = AUTH_FILE + ".tmp"
    with io.open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, AUTH_FILE)
    try:
        st = os.stat(AUTH_FILE)
        with _lock:
            _cache["mtime"] = st.st_mtime
            _cache["data"] = d
    except Exception:
        pass


# ------------------------------------------------------------------ 哈希
def _hash(password, salt=None, iters=PBKDF2_ITER):
    salt = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"),
                             bytes.fromhex(salt), iters)
    return f"pbkdf2_sha256${iters}${salt}${base64.b64encode(dk).decode()}"


def _verify(password, stored):
    try:
        algo, iters, salt, b64 = (stored or "").split("$")
        if algo != "pbkdf2_sha256":
            return False
        dk = hashlib.pbkdf2_hmac("sha256", (password or "").encode("utf-8"),
                                 bytes.fromhex(salt), int(iters))
        return hmac.compare_digest(base64.b64encode(dk).decode(), b64)
    except Exception:
        return False


# ------------------------------------------------------------------ 对外接口
def enabled():
    return bool(_load().get("hash"))


def updated_at():
    return _load().get("updated_at")


def set_password(new, old=None, require_old=True):
    """设置或修改密码。返回 (ok, msg)。没有旧密码时 old 传 None 即可。"""
    d = _load()
    if d.get("hash") and require_old and not _verify(old or "", d["hash"]):
        return False, "原密码不对"
    new = (new or "").strip()
    if len(new) < MIN_LEN:
        return False, f"密码至少 {MIN_LEN} 位"
    d["hash"] = _hash(new)
    d["secret"] = d.get("secret") or secrets.token_hex(32)
    d["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    _save(d)
    note_ok()
    return True, "ok"


def clear_password():
    """关掉密码（恢复不校验）。"""
    d = _load()
    d.pop("hash", None)
    d.pop("secret", None)
    d["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    _save(d)


def check_password(password):
    d = _load()
    if not d.get("hash"):
        return True
    return _verify(password or "", d["hash"])


# ------------------------------------------------------------------ 会话
def _secret():
    d = _load()
    s = d.get("secret")
    if not s:
        s = secrets.token_hex(32)
        d["secret"] = s
        _save(d)
    return s


def make_session(ttl=SESSION_TTL):
    exp = int(time.time()) + int(ttl)
    mac = hmac.new(_secret().encode(), str(exp).encode(), hashlib.sha256).hexdigest()[:32]
    return f"{exp}.{mac}"


def verify_session(value):
    """返回 (ok, exp)。签名不对或过期都算失败。"""
    if not value or "." not in value:
        return False, 0
    exp_s, mac = value.split(".", 1)
    try:
        exp = int(exp_s)
    except Exception:
        return False, 0
    want = hmac.new(_secret().encode(), exp_s.encode(), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(want, mac):
        return False, 0
    if exp < time.time():
        return False, 0
    return True, exp


def needs_refresh(exp):
    return (exp - time.time()) < REFRESH_AT


# ------------------------------------------------------------------ 失败限流
def too_many():
    return time.time() < _fails["until"]


def left_seconds():
    return max(0, int(_fails["until"] - time.time()))


def note_fail():
    _fails["n"] += 1
    if _fails["n"] >= MAX_FAILS:
        _fails["n"] = 0
        _fails["until"] = time.time() + LOCK_SECONDS


def note_ok():
    _fails["n"] = 0
    _fails["until"] = 0.0


def status():
    return {"enabled": enabled(), "updated_at": updated_at(),
            "cookie": COOKIE_NAME, "ttl": SESSION_TTL, "min_len": MIN_LEN}
