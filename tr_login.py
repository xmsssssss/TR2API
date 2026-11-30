#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""用「邮箱 + 密码」重新登录 tokenrouter，换出新的 ck —— 不用 ck 也能续期。

前端走的就是这条（`LoginModal` 里扣出来的原文）：

    mutation builderLogin($account, $password, $deviceId, $loginMethod: LoginMethod, $verificationCode)
    -> { result status data { token isNewUser language } }

实测（2026-11-29，账号 b57jhgrty7eb@mailnesia.com）：

    1. 首次 `loginMethod:"PASSWORD"` + 新 deviceId
       -> result=NEED_LOGIN_VERIFICATION status=1005 "Email verification is required."
       服务端不会自己发码，要自己调 mutationSendEmailVerificationCode(purpose:"LOGIN")
    2. 带上邮箱验证码再调一次 -> result=SUCCESS，拿到 JWT
    3. **同一个 deviceId 之后再登录，光密码就够，不再要验证码**
       （换个 deviceId 立刻又要验证 —— 所以 deviceId 必须按账号固定并落盘）

这就是「密码登录续期」成立的原因：deviceId 是一次性信任凭证，密码是长期凭证。
所以把 deviceId 存进账号记录里，它跟着账号一起导出/导入，丢了就得重新收一次邮箱码。

用法
    from tr_login import login_full, refresh_ck
    jwt, raw, dev = login_full(email, password)          # 自动处理「要不要验证码」
    ck = refresh_ck(rec)                                 # 直接给 accounts.py 用

命令行
    python tr_login.py <email> [password]     # 走一遍，打印新 ck
    python tr_login.py --dead                # 扫 keys.json 里 ck 已死的账号批量刷新
"""
import json
import os
import sys
import time
import uuid

import mailapi
import tokenrouter_register as tr

HERE = os.path.dirname(os.path.abspath(__file__))
KEYS_FILE = os.environ.get("KEYS_FILE") or os.path.join(HERE, "keys.json")
DEV_FILE = os.environ.get("LOGIN_DEV_FILE") or os.path.join(HERE, "login_devices.json")

LOGIN = """
mutation builderLogin($account: String, $password: String, $deviceId: String,
                      $loginMethod: LoginMethod, $verificationCode: String) {
  builderLogin(account: $account, password: $password, deviceId: $deviceId,
               loginMethod: $loginMethod, verificationCode: $verificationCode) {
    result
    status
    data
  }
}
"""


# ------------------------------------------------------------------ deviceId
def _load_dev():
    try:
        with open(DEV_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _save_dev(d):
    try:
        tmp = DEV_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
        os.replace(tmp, DEV_FILE)
    except Exception:
        pass


def device_id(email, keep=None, fresh=False):
    """按账号固定一个 deviceId。keep 优先（账号记录里存的），否则查缓存，最后才新建。"""
    key = (email or "").strip().lower()
    if keep:
        d = _load_dev()
        if d.get(key) != keep:
            d[key] = keep
            _save_dev(d)
        return keep
    d = _load_dev()
    if fresh or not d.get(key):
        d[key] = str(uuid.uuid4())
        _save_dev(d)
    return d[key]


# ------------------------------------------------------------------ 登录
def _node(r):
    node = ((r.get("data") or {}).get("builderLogin")) or {}
    data = node.get("data")
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except Exception:
            pass
    return node, (data if isinstance(data, dict) else {})


def login(email, password, code=None, dev=None):
    """调一次 builderLogin。返回 (jwt|None, {"node","data","errors","variables"})。"""
    variables = {
        "account": email,
        "password": password,
        "deviceId": dev or device_id(email),
        "loginMethod": "PASSWORD",
        "verificationCode": code or None,
    }
    r = tr.gql(LOGIN, variables)
    node, data = _node(r)
    return (data.get("token") or None), {"node": node, "data": data,
                                         "errors": r.get("errors"),
                                         "variables": variables}


def login_email_code(email, code):
    """只凭邮箱验证码登录（不需要密码，老路径）。"""
    r = tr.gql('mutation($a:String,$v:String){builderLogin(loginMethod:EMAIL_CODE,account:$a,'
               'verificationCode:$v){result status data}}', {"a": email, "v": code})
    node, data = _node(r)
    return (data.get("token") or None), {"node": node, "data": data, "errors": r.get("errors")}


def need_code(raw):
    node = (raw or {}).get("node") or {}
    return node.get("result") == "NEED_LOGIN_VERIFICATION" or node.get("status") == 1005


# 登录接口的「不是密码错」的临时性错误。这些绝不能当成密码错，
# 否则会把好号误判成废号，也会白白去发一遍邮箱验证码。
_THROTTLE_MARKS = (
    "too many accounts attempted",
    "too many attempts",
    "too many requests",
    "try again later",
    "rate limit",
    "频繁",
    "稍后再试",
)


class LoginThrottled(RuntimeError):
    """登录接口按 IP 限流（Too many accounts attempted from this IP）。换出口再试就有救。"""


def is_throttled(raw=None, text=None):
    """判断这次失败是不是限流（而不是密码错/号废了）。"""
    blob = ""
    if raw:
        blob += json.dumps(raw.get("errors") or [], ensure_ascii=False)
        blob += str((raw.get("data") or {}).get("message") or "")
        blob += str((raw.get("node") or {}).get("result") or "")
    if text:
        blob += str(text)
    low = blob.lower()
    return any(m in low for m in _THROTTLE_MARKS)


def message(raw):
    node = (raw or {}).get("node") or {}
    data = (raw or {}).get("data") or {}
    if data.get("message"):
        return str(data["message"])
    if (raw or {}).get("errors"):
        return str(raw["errors"][0].get("message"))
    return f"result={node.get('result')} status={node.get('status')}"


def send_login_code(email):
    """自己发 LOGIN 验证码（builderLogin 不会自动发）。"""
    r = tr.send_email_code(email, "LOGIN")
    node = (r.get("data") or {}).get("mutationSendEmailVerificationCode")
    if not node:
        msg = ((r.get("errors") or [{}])[0].get("message") or str(r))[:160]
        raise RuntimeError(f"登录验证码发不出去：{msg}")
    return node


def login_full(email, password, keep_dev=None, timeout=180, log=print, allow_email_code=True):
    """先试「纯密码」（靠已信任的 deviceId），不行才发邮箱码。

    返回 (jwt, raw, device_id)。失败抛 RuntimeError。
    """
    dev = device_id(email, keep=keep_dev)
    log(f"    密码登录 {email}  deviceId={dev[:8]}…")
    tok, raw = login(email, password, dev=dev)
    if tok:
        log("    纯密码登录成功（deviceId 已受信，没要验证码）")
        return tok, raw, dev

    # 限流是关键分支：这时候既不是密码错、也不是号废了，发邮箱码也一样登不进去，
    # 所以必须立刻抛 LoginThrottled 让上层换出口，绝不能往下走到发码。
    if is_throttled(raw):
        raise LoginThrottled(f"登录被限流：{message(raw)}")

    if not need_code(raw):
        raise RuntimeError(f"密码登录失败：{message(raw)}")
    if not allow_email_code:
        raise RuntimeError("需要邮箱验证码，但当前不允许走邮箱")

    log(f"    需要邮箱验证码（{message(raw)}），自己发码")
    seen = {m.get("id") for m in mailapi.messages(email)}
    send_login_code(email)
    code, _mid = mailapi.wait_code(email, seen, timeout=timeout)
    if not code:
        raise RuntimeError(f"{timeout}s 没收到登录验证码（邮箱多半已回收）")
    log(f"    收到验证码 {code}，带码再登")
    tok, raw = login(email, password, code=code, dev=dev)
    if not tok:
        log(f"    密码+码 失败（{message(raw)}），退回纯邮箱码登录")
        tok, raw = login_email_code(email, code)
    if not tok:
        raise RuntimeError(f"验证码登录失败：{message(raw)}")
    log("    登录成功，deviceId 现在受信，下次续期只凭密码即可")
    return tok, raw, dev


# ------------------------------------------------------------------ 换 ck
def uid_from_jwt(jwt):
    import base64
    try:
        p = jwt.split(".")[1]
        p += "=" * (-len(p) % 4)
        d = json.loads(base64.urlsafe_b64decode(p))
        return str(d.get("userId") or d.get("pbdUserId") or d.get("id") or "")
    except Exception:
        return ""


def jwt_exp(jwt):
    import base64
    try:
        p = jwt.split(".")[1]
        p += "=" * (-len(p) % 4)
        return int(json.loads(base64.urlsafe_b64decode(p)).get("exp") or 0)
    except Exception:
        return 0


def console_for(jwt, user_id=None):
    """JWT -> (Console, auth 头, ck)。"""
    con = tr.Console()
    uid = str(user_id or uid_from_jwt(jwt))
    auth, sess = con.login(jwt, uid)
    return con, auth, con.dump_ck(jwt, sess.get("id") or uid)


def refresh_ck(rec, log=print, timeout=180):
    """给一条账号记录换新 ck。成功会把 device_id 写回 rec。"""
    email = rec.get("email") or ""
    pw = rec.get("password") or ""
    if not email or not pw:
        raise RuntimeError("记录里没邮箱或密码")
    tok, raw, dev = login_full(email, pw, keep_dev=rec.get("device_id"),
                               timeout=timeout, log=log)
    con, auth, ck = console_for(tok, rec.get("user_id") or rec.get("token_id"))
    rec["device_id"] = dev
    rec["ck"] = ck
    return ck, con, auth


# ------------------------------------------------------------------ CLI
def _load_keys():
    with open(KEYS_FILE, encoding="utf-8") as f:
        d = json.load(f)
    return d, (d.get("keys") if isinstance(d, dict) else d)


def _save_keys(d, items):
    if isinstance(d, dict):
        d["keys"] = items
    else:
        d = items
    tmp = KEYS_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, KEYS_FILE)


def main(argv):
    if len(argv) < 2:
        print(__doc__)
        return 2
    if argv[1] == "--dead":
        d, items = _load_keys()
        dead = [r for r in items if r.get("ck") and not tr.Console.ck_alive(r["ck"])]
        no_ck = [r for r in items if not (r.get("ck") or {}).get("jwt")]
        print(f"ck 已过期 {len(dead)} 个，无 ck {len(no_ck)} 个，共 {len(items)} 条")
        ok = fail = 0
        for rec in dead + no_ck:
            print(f"\n>>> {rec.get('email')}")
            try:
                refresh_ck(rec, log=lambda *a: print("   ", *a))
                ok += 1
            except Exception as e:
                fail += 1
                print(f"    失败: {type(e).__name__}: {str(e)[:160]}")
        if ok:
            _save_keys(d, items)
            print(f"\n已写回 {KEYS_FILE}：成功 {ok}，失败 {fail}")
        else:
            print(f"\n没有成功的（失败 {fail}），未写文件")
        return 0 if fail == 0 else 1

    email = argv[1]
    pw = argv[2] if len(argv) > 2 else None
    if not pw:
        _d, items = _load_keys()
        hit = next((r for r in items if (r.get("email") or "").lower() == email.lower()), None)
        if not hit:
            print("keys.json 里没有这个邮箱，也没给密码")
            return 1
        pw = hit.get("password")
    try:
        tok, raw, dev = login_full(email, pw, log=lambda *a: print("   ", *a))
    except Exception as e:
        print(f"登录失败: {type(e).__name__}: {e}")
        return 1
    con, auth, ck = console_for(tok)
    st, r = con.call("GET", tr.BACKEND + "/api/token/?p=1&size=10", None, auth)
    items = ((r or {}).get("data") or {}).get("items") or []
    print(f"    /api/token/ HTTP {st}，{len(items)} 把 key")
    print(f"    ck: jwt={ck['jwt'][:24]}… exp={time.strftime('%Y-%m-%d %H:%M', time.localtime(jwt_exp(tok)))}")
    print(f"    deviceId={dev}（存进账号记录，下次就免验证码）")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
