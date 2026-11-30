#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TokenRouter (tokenrouter.com) 全自动注册 + 取 API Key

流程
  1. temp-mail.io 生成一次性邮箱
  2. 破解 go-captcha 滑动验证（缺口阴影检测），发送注册验证码
  3. 从 temp-mail 收件箱取验证码
  4. 破解 cap.js 工作量证明 + instrumentation 环境指纹，换取 captchaToken
  5. GraphQL emailRegister 注册 -> 得到 PBD 会话 JWT
  6. GraphQL mutationAuthCode + /api/user/pbd-login 换控制台会话
  7. POST /backend-api/api/token/ 创建密钥（创建响应里直接带明文 key）
  8. 用 key 请求 /v1/models 验证

依赖：numpy, Pillow, node（仅用于跑 instrumentation 算术尾部）
用法：
  python tokenrouter_register.py                # 自动生成邮箱+密码
  python tokenrouter_register.py 邮箱 密码       # 指定邮箱密码
"""

import base64
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zlib

import numpy as np
from PIL import Image, ImageFilter

# 从别的目录 exec 这个文件时(sys.path 里没有本项目)也能找到同目录的模块
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)
import mailapi

# ------------------------------------------------------------------ 常量
SITE = "https://www.tokenrouter.com"
PBD_GQL = "https://api-backend.palebluedot.ai/graphql"
GO_CAPTCHA = "https://api-backend.palebluedot.ai/gocaptcha/api/go-captcha-data/slide-basic"
CAP_BASE = "https://tokenrouter-backend-api.tokenrouter.com/backend-api/recaptcha/5da026e190/"
BACKEND = "https://tokenrouter-backend-api.tokenrouter.com/backend-api"
API_HOST = "https://api.tokenrouter.com"
TM_API = "https://api.internal.temp-mail.io/api/v3"

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

HDR = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": SITE,
    "Referer": SITE + "/",
    "User-Agent": UA,
    "sec-ch-ua": '"Chromium";v="131", "Not_A Brand";v="24"',
    "sec-fetch-site": "cross-site",
    "sec-fetch-mode": "cors",
    "sec-fetch-dest": "empty",
}
TM_HDR = {"Accept": "application/json", "Content-Type": "application/json",
          "Origin": "https://temp-mail.io", "Referer": "https://temp-mail.io/",
          "User-Agent": UA}

INSTR_JS = r"""
const fs = require('fs');
const src = fs.readFileSync(process.argv[2], 'utf8');
function makeNode() {
  const n = {
    text: '', children: [], parentNode: null, style: {},
    appendChild(c) { c.parentNode = n; n.children.push(c); return c; },
    removeChild(c) { const i = n.children.indexOf(c); if (i >= 0) n.children.splice(i, 1); c.parentNode = null; return c; },
    setAttribute() {}, addEventListener() {}, removeEventListener() {}, dispatchEvent() { return true; },
  };
  Object.defineProperty(n, 'innerText', {
    get() { return n.text + n.children.map((c) => c.innerText).join(''); },
    set(v) { n.text = String(v); n.children.length = 0; },
  });
  Object.defineProperty(n, 'textContent', {
    get() { return n.innerText; }, set(v) { n.innerText = v; },
  });
  Object.defineProperty(n, 'lastElementChild', {
    get() { return n.children.length ? n.children[n.children.length - 1] : null; },
  });
  return n;
}
const documentShim = { body: makeNode(), createElement: () => makeNode(), defaultView: null };
const navigatorShim = { userAgent: process.argv[3] || 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0.0.0' };
const blockRe = /var\s+[\w$]+\s*=\s*-?\d+\s*;\s*var\s+[\w$]+\s*=\s*-?\d+\s*;\s*var\s+[\w$]+\s*=\s*-?\d+\s*;\s*var\s+[\w$]+\s*=\s*-?\d+\s*;/;
const block = blockRe.exec(src);
if (!block) throw new Error('no 4-var block found');
const startIdx = block.index;
const retIdx = src.lastIndexOf('return ');
const endIdx = src.indexOf(';', retIdx);
const tail = src.slice(startIdx, endIdx + 1);
const nonceMatch = src.match(/nonce:"([0-9a-f]+)"/);
const fn = new Function('document', 'navigator', 'window', tail);
console.log(JSON.stringify({ nonce: nonceMatch ? nonceMatch[1] : null, state: fn(documentShim, navigatorShim, {}) }));
"""


# ------------------------------------------------------------------ 工具
class TransportError(RuntimeError):
    """本地网络/代理层故障（SSL EOF、超时、连接重置），与业务无关，可重试。"""


def http(url, data=None, headers=None, tries=4, timeout=60):
    headers = dict(headers or HDR)
    body = None if data is None else json.dumps(data).encode()
    last = None
    for i in range(tries):
        req = urllib.request.Request(url, data=body, headers=headers,
                                     method="POST" if body is not None else "GET")
        try:
            return json.loads(urllib.request.urlopen(req, timeout=timeout).read().decode())
        except urllib.error.HTTPError as e:
            raw = e.read().decode(errors="replace")
            try:
                return json.loads(raw)
            except Exception:
                return {"http": e.code, "body": raw[:400]}
        except Exception as e:
            last = e
            if i < tries - 1:
                time.sleep(1.5)
    raise TransportError(f"网络故障 {url.split('/')[2] if '//' in url else url}: {last}")


def gql(query, variables, extra=None):
    h = dict(HDR)
    h.update(extra or {})
    return http(PBD_GQL, {"query": query, "variables": variables}, h)


def log(*a):
    print(*a, flush=True)


def egress_cidr():
    """当前出口 IP 的 /24 网段（后端只允许 /24 及更窄的 allow_ips 才能设永不过期）"""
    for url in ("https://api.ipify.org", "https://ifconfig.me/ip", "https://icanhazip.com"):
        try:
            ip = urllib.request.urlopen(url, timeout=15).read().decode().strip().split()[0]
            parts = ip.split(".")
            if len(parts) == 4:
                return ".".join(parts[:3]) + ".0/24"
        except Exception:
            continue
    return ""


# ------------------------------------------------------------------ 临时邮箱
# 后端实现全在 mailapi.py。
# temp-mail.io 的 API 还活着,但域名已被 tokenrouter 拉黑:
#   "This email domain is not supported. Please sign up with a common email provider..."
# mailapi 会按顺序试 temp-mail.org → tempmail.plus → mailnesia → guerrillamail,
# 并记住被拉黑的域名(mail_sessions.json),不再浪费发码配额。
def new_mailbox(provider=None):
    """建一个临时邮箱。返回 (email, token)。"""
    try:
        box = mailapi.new_mailbox(provider=provider)
    except mailapi.MailError as e:
        raise RuntimeError(f"临时邮箱建箱失败:{e}")
    return box.email, box.token


def mailbox_messages(email):
    """旧签名保留:补上 created_at / body_text 这些老字段名。"""
    out = []
    for m in mailapi.messages(email):
        out.append({
            "id": m.get("id"),
            "subject": m.get("subject") or "",
            "body_text": m.get("text") or "",
            "from": m.get("from") or "",
            "created_at": m.get("ts") or "",
        })
    return out


def wait_code(email, seen_ids=(), timeout=180):
    return mailapi.wait_code(email, seen_ids, timeout=timeout)


DOMAIN_REJECTED = "domain is not supported"
IP_THROTTLED = "Too many accounts attempted from this IP"


def acquire_and_send(prefer=None, purpose="REGISTER", tries=8, provider=None, log=log):
    """建箱 + 发注册码,域名被拉黑就换后端/换域名重试。

    返回 (Mailbox, seen_ids, resp)。发码这一步只做一次 —— 它同时充当
    「这个域名 tokenrouter 收不收」的探针,重复发只会白烧 IP 配额。
    IP 限流会原样抛 RuntimeError,交给上层换出口重试。
    """
    blocked_dom, last = set(), ""
    for i in range(tries):
        if prefer:
            box = mailapi.Mailbox(prefer)
        else:
            try:
                box = mailapi.new_mailbox(provider=provider, exclude=blocked_dom)
            except mailapi.MailError as e:
                raise RuntimeError(f"临时邮箱建箱失败:{e}")
        seen = {m.get("id") for m in mailapi.messages(box.email)}
        r = send_email_code(box.email, purpose)
        if (r.get("data") or {}).get("mutationSendEmailVerificationCode"):
            log(f"[*] 邮箱 {box.email}({box.provider or '指定'}) 验证码已发送")
            return box, seen, r
        msg = ((r.get("errors") or [{}])[0].get("message") or str(r))
        if DOMAIN_REJECTED in msg.lower():
            mailapi.mark_blocked(box.email)
            blocked_dom.add(box.domain)
            log(f"[!] {box.email} 域名被 tokenrouter 拉黑,换后端({i + 1}/{tries})")
            if prefer:
                raise RuntimeError(f"邮箱域名被拒:{prefer}")
            continue
        if IP_THROTTLED in msg:
            raise RuntimeError(msg)
        last = msg
        log(f"[!] 发码失败({msg[:140]}),重试 {i + 1}/{tries}")
    raise RuntimeError(f"发码失败:{last or '未知'}")



# ------------------------------------------------------------------ go-captcha
def _img(b64):
    if b64.startswith("data:"):
        b64 = b64.split(",", 1)[1]
    return Image.open(io.BytesIO(base64.b64decode(b64)))


def solve_go_captcha(data):
    """返回 'x,y'。y 直接用服务端 tile_y；x 用「缺口比周围更暗」的残差+形状掩码搜索。"""
    bg = np.asarray(_img(data["image_base64"]).convert("L")).astype(np.float32)
    tile = _img(data["tile_base64"])
    alpha = np.asarray(tile.split()[-1]).astype(np.float32) / 255.0
    mask = alpha > 0.5
    blur = np.asarray(
        Image.fromarray(np.clip(bg, 0, 255).astype(np.uint8)).filter(ImageFilter.BoxBlur(16))
    ).astype(np.float32)
    residual = blur - bg
    h, w = bg.shape
    th, tw = alpha.shape
    ty = int(data["tile_y"])
    best = (-1e9, 0, ty)
    for y in range(max(0, ty - 8), min(h - th, ty + 8) + 1):
        for x in range(60, w - tw - 1):
            s = float(residual[y:y + th, x:x + tw][mask].mean())
            if s > best[0]:
                best = (s, x, y)
    return f"{best[1]},{best[2]}"


SEND_CODE = (
    "mutation($email:String!,$captchaKey:String!,$captchaPoint:String!,$purpose:EmailVerificationPurpose!)"
    "{mutationSendEmailVerificationCode(email:$email,captchaKey:$captchaKey,captchaPoint:$captchaPoint,"
    "purpose:$purpose){result data}}"
)


def send_email_code(email, purpose="REGISTER"):
    # r 必须先占位：取 captcha 失败时会 continue，三次都没拿到 key 的话
    # 循环结束时 r 从未赋值，末尾 return r 就会抛 UnboundLocalError，
    # 把「取验证码失败」这个真实原因整个盖掉（曾经就这样连挂 155 个号）。
    r = None
    last = ""
    for attempt in range(3):
        try:
            d = http(GO_CAPTCHA)
        except Exception as e:
            last = f"取 captcha 异常：{e}"
            log(f"[!] {last}，重试 {attempt + 1}/3")
            time.sleep(2)
            continue
        if "captcha_key" not in d:
            # 接口限流/维护时会回 {"http":429,...} 这种没有 captcha_key 的体
            last = f"取 captcha 失败：{str(d)[:160]}"
            log(f"[!] {last}，重试 {attempt + 1}/3")
            time.sleep(2 + attempt * 2)
            continue
        point = solve_go_captcha(d)
        r = gql(SEND_CODE, {"email": email, "captchaKey": d["captcha_key"],
                            "captchaPoint": point, "purpose": purpose})
        node = (r.get("data") or {}).get("mutationSendEmailVerificationCode")
        if node:
            return r
        msg = ((r.get("errors") or [{}])[0].get("message") or "")
        # 这两类是确定性的，重试只会白烧 IP 配额和 captcha 解题时间
        if "Too many accounts" in msg or "domain is not supported" in msg.lower():
            return r
        last = msg or str(r)
        log(f"[!] 发码失败({last})，重试 {attempt + 1}/3")
        time.sleep(2)
    if r is None:
        # 一次都没发出去（连 captcha 都没拿到），明确说是哪一步，别再冒 UnboundLocalError
        raise RuntimeError(f"取验证码失败（{last or '未知'}）")
    return r


# ------------------------------------------------------------------ cap.js PoW
M32 = 0xFFFFFFFF


def _fnv1a(s):
    y = 2166136261
    for ch in s:
        y ^= ord(ch)
        y = (y + ((y << 1) + (y << 4) + (y << 7) + (y << 8) + (y << 24))) & M32
    return y


def cap_n(s, length):
    st = _fnv1a(s)
    out = ""
    while len(out) < length:
        st ^= (st << 13) & M32
        st &= M32
        st ^= st >> 17
        st ^= (st << 5) & M32
        st &= M32
        out += format(st, "08x")
    return out[:length]


def _sha(s):
    return hashlib.sha256(s.encode()).hexdigest()


def _node_bin():
    cands = [os.environ.get("NODE_BIN"), shutil.which("node"),
             r"C:\Users\cj\.dsh\dsh-runtimes\dsh-primary-runtime\dependencies\node\bin\node.exe"]
    for cand in cands:
        if cand and os.path.exists(cand):
            return cand
    raise RuntimeError("找不到 node 可执行文件，请设置 NODE_BIN")


def _instr_state(blob_b64):
    raw = zlib.decompress(base64.b64decode(blob_b64), -15)
    with tempfile.TemporaryDirectory() as td:
        js = os.path.join(td, "instr.js")
        runner = os.path.join(td, "run.js")
        with open(js, "wb") as f:
            f.write(raw)
        with open(runner, "w", encoding="utf-8") as f:
            f.write(INSTR_JS)
        out = subprocess.run([_node_bin(), runner, js, UA], capture_output=True, text=True)
        if out.returncode != 0:
            raise RuntimeError(f"instrumentation 解析失败: {out.stderr[:300]}")
        return json.loads(out.stdout)


def solve_cap():
    ch = http(CAP_BASE + "challenge", {})
    if "token" not in ch:
        return None
    tok, chal = ch["token"], ch["challenge"]
    c, s, d = chal["c"], chal["s"], chal["d"]
    instr = None
    if ch.get("instrumentation"):
        info = _instr_state(ch["instrumentation"])
        instr = {"i": info["nonce"], "state": info["state"], "ts": int(time.time() * 1000)}
    solutions = []
    for i in range(1, c + 1):
        salt = cap_n(f"{tok}{i}", s)
        target = cap_n(f"{tok}{i}d", d)
        k = 0
        while not _sha(salt + str(k)).startswith(target):
            k += 1
        solutions.append(k)
    payload = {"token": tok, "solutions": solutions}
    if instr:
        payload["instr"] = instr
    res = http(CAP_BASE + "redeem", payload)
    return res.get("token") if res.get("success") else None


# ------------------------------------------------------------------ 注册
REGISTER = (
    "mutation($email:String!,$password:String!,$verificationCode:String!,$captchaToken:String!)"
    "{emailRegister(email:$email,password:$password,verificationCode:$verificationCode,"
    "captchaToken:$captchaToken){result status data}}"
)


def register(box, password, seen=None):
    """box: mailapi.Mailbox。验证码在 acquire_and_send 里已经发出去了。

    seen 必须是「发码之前」拍的信箱快照 —— 传 None 表示不跳过任何信，
    宁可从旧信里再捞一次，也不要因为快照晚了把新邮件漏掉。
    """
    email = box.email
    seen = set(seen or ())
    log(f"[*] 等 {email} 的验证码...")
    code, mid = wait_code(email, seen)
    if not code:
        return None, {"stage": "wait_code", "email": email}
    log(f"[*] 收到验证码 {code}")
    cap = solve_cap()
    if not cap:
        return None, {"stage": "cap", "email": email}
    log("[*] cap 验证通过")
    r = gql(REGISTER, {"email": email, "password": password,
                       "verificationCode": code, "captchaToken": cap})
    data = ((r.get("data") or {}).get("emailRegister") or {}).get("data") or {}
    return data.get("token"), r


# ------------------------------------------------------------------ 控制台 + Key
class Console:
    def __init__(self):
        import http.cookiejar
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))

    def call(self, method, url, payload=None, auth=None):
        h = {k: v for k, v in HDR.items() if k != "sec-fetch-site"}
        h["Referer"] = SITE + "/console/token"
        h["Cache-Control"] = "no-store"
        h.update(auth or {})
        body = json.dumps(payload).encode() if payload is not None else None
        last = None
        for attempt in range(3):
            req = urllib.request.Request(url, data=body, headers=h, method=method)
            self.jar.add_cookie_header(req)
            try:
                resp = self.opener.open(req, timeout=60)
                return resp.status, json.loads(resp.read().decode())
            except urllib.error.HTTPError as e:
                raw = e.read().decode(errors="replace")
                try:
                    return e.code, json.loads(raw)
                except Exception:
                    return e.code, {"raw": raw[:300]}
            except Exception as e:
                # SSL EOF / 连接重置：换节点或网络抖动，重试
                last = e
                if attempt < 2:
                    time.sleep(1.5 + attempt)
                    continue
        raise TransportError(f"控制台请求失败 {url.split('/')[-1]}: {last}")

    def login(self, jwt, pbd_user_id):
        st, ac = self.call("POST", PBD_GQL,
                           {"query": "mutation AuthCode { mutationAuthCode { result data } }",
                            "variables": {}, "operationName": "AuthCode"},
                           {"Authorization": "Bearer " + jwt, "userid": pbd_user_id})
        code = (((ac.get("data") or {}).get("mutationAuthCode") or {}).get("data") or {}).get("code")
        if not code:
            raise RuntimeError(f"AuthCode 失败: {ac}")
        st, lb = self.call("POST", BACKEND + "/api/user/pbd-login",
                           {"token": "", "userId": "", "code": code})
        d = lb.get("data") or {}
        if not d.get("cliToken"):
            raise RuntimeError(f"pbd-login 失败: {lb}")
        # 控制台鉴权：Authorization 直接放裸 JWT（不要 Bearer 前缀）+ TokenRouter-User + session cookie
        return {"Authorization": jwt, "TokenRouter-User": str(d["id"])}, d

    # --- ck：把会话存下来，之后不用再过邮箱验证码就能复用
    def dump_ck(self, jwt, user_id):
        """导出可复用的会话凭证。JWT 有效期约 7 天。"""
        return {
            "jwt": jwt,
            "user_id": str(user_id),
            "cookies": [{"name": c.name, "value": c.value,
                         "domain": c.domain, "path": c.path}
                        for c in self.jar],
            "saved_at": int(time.time()),
        }

    def load_ck(self, ck):
        """从 dump_ck 的结果恢复会话，返回可直接用于 call() 的 auth 头。"""
        import http.cookiejar as cookiejar
        for c in ck.get("cookies") or []:
            self.jar.set_cookie(cookiejar.Cookie(
                0, c["name"], c["value"], None, False,
                c.get("domain") or "", True, False,
                c.get("path") or "/", True, False, None, False, None, None, {}))
        return {"Authorization": ck["jwt"], "TokenRouter-User": str(ck["user_id"])}

    def delete_key(self, auth, token_id):
        """删掉一把旧 key（续期后清理，避免账号下 token 堆积）。注意结尾的斜杠是必须的。"""
        st, r = self.call("DELETE", f"{BACKEND}/api/token/{token_id}/", None, auth)
        return bool(r.get("success")), r

    @staticmethod
    def ck_alive(ck, slack=600):
        """ck 里的 JWT 是否还没过期（留 slack 秒余量）。"""
        try:
            payload = ck["jwt"].split(".")[1]
            payload += "=" * (-len(payload) % 4)
            exp = json.loads(base64.urlsafe_b64decode(payload)).get("exp") or 0
            return exp - slack > time.time()
        except Exception:
            return False

    def create_key(self, auth, name=None, permanent=True, days=30, allow_cidr=None):
        """建密钥。permanent=True 时 expired_time=-1；后端要求此时 allow_ips 必须是 /24 及更窄的网段。"""
        name = name or f"auto-{int(time.time())}"
        allow_ips = ""
        expired = int(time.time()) + days * 86400
        if permanent:
            cidr = allow_cidr or egress_cidr()
            if cidr:
                allow_ips = cidr
                expired = -1
        payload = {
            "name": name,
            "remain_quota": 0,
            "expired_time": expired,
            "unlimited_quota": True,
            "model_limits_enabled": False,
            "model_limits": "",
            "allow_ips": allow_ips,
            "group": "",
            "cross_group_retry": False,
        }
        st, r = self.call("POST", BACKEND + "/api/token/", payload, auth)
        d = r.get("data") or {}
        if not r.get("success") or not d.get("key"):
            raise RuntimeError(f"创建密钥失败: {r}")
        d["_allow_ips"] = allow_ips
        d["_expired_time"] = expired
        return d


def verify_key(key):
    for prefix in ("sk-", ""):
        for attempt in range(3):
            req = urllib.request.Request(API_HOST + "/v1/models",
                                         headers={"Authorization": f"Bearer {prefix}{key}",
                                                  "Accept": "application/json"})
            try:
                resp = urllib.request.urlopen(req, timeout=40)
                body = json.loads(resp.read().decode())
                models = body.get("data") or []
                if models:
                    return True, len(models)
                break
            except urllib.error.HTTPError:
                break
            except Exception:
                if attempt < 2:
                    time.sleep(1.5)
                    continue
                break
    return False, 0


# ------------------------------------------------------------------ main
def main():
    email = sys.argv[1] if len(sys.argv) > 1 else None
    password = sys.argv[2] if len(sys.argv) > 2 else "Tr0ub4dor&3xyz"
    if email:
        box = mailapi.Mailbox(email)
        try:
            box, seen, _r = acquire_and_send(prefer=email)
        except RuntimeError as e:
            log(f"[x] {e}")
            return 1
    else:
        try:
            box, seen, _r = acquire_and_send()
        except RuntimeError as e:
            log(f"[x] {e}")
            return 1
        email = box.email
    log(f"[*] 邮箱: {email}({box.provider or '指定'})")
    log(f"[*] 密码: {password}")

    jwt, raw = register(box, password, seen)
    if not jwt:
        log("[x] 注册失败:", json.dumps(raw, ensure_ascii=False)[:400])
        return 1
    log("[*] 注册成功")

    me = gql("query($id:String!){queryUserInfo(id:$id){id email userName}}", {"id": ""},
             {"Authorization": "Bearer " + jwt})
    pbd_uid = ""
    try:
        import base64 as b64
        payload = jwt.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        pbd_uid = json.loads(b64.urlsafe_b64decode(payload)).get("userId", "")
    except Exception:
        pass

    con = Console()
    auth, sess = con.login(jwt, pbd_uid)
    log(f"[*] 控制台会话 OK (id={sess['id']})")

    d = con.create_key(auth, permanent=True)
    key = d["key"]
    log(f"[*] API Key: {key}  (expired_time={d.get('_expired_time')}, allow_ips={d.get('_allow_ips') or '-'})")

    ok, n = verify_key(key)
    log(f"[*] 校验 /v1/models: {'OK, 模型数 ' + str(n) if ok else '失败'}")

    out = {
        "email": email,
        "password": password,
        "api_key": key,
        "key_masked": d.get("key_mask"),
        "token_id": d.get("id"),
        "expired_time": d.get("_expired_time"),
        "permanent": d.get("_expired_time") == -1,
        "allow_ips": d.get("_allow_ips") or "",
        "base_url": API_HOST + "/v1",
        "verified": ok,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    with open("tokenrouter_key.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
