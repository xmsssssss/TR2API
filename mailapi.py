#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""免费临时邮箱 · 多后端接入

背景
  tokenrouter 把一次性邮箱域名加了黑名单,原来用的 temp-mail.io 全域名被拒:
      This email domain is not supported. Please sign up with a common email provider
  ../../ 这条报错本身可以当「域名是否被拉黑」的免费探针用(见 _domainprobe.py)。

实测可用(2026-11-29 用 tokenrouter 域名黑名单报错当 oracle 全量复测)
  temp_mail_org   web2.temp-mail.org   7 个域名全过, 建箱 ~1s, 收信 ~8s, 需 token
  tempmail_plus   mailto.plus          自由命名, 收信 ~13s,    只凭地址可读
  mailnesia       mailnesia.com        自由命名, 收信 ~4s 最快, 只凭地址可读

不可用
  guerrilla       api.guerrillamail.com 只发 guerrillamailblock.com, 该域名已被拉黑
  temp-mail.io    全线被拉黑(tanpony/gmeenramy/bwmyga/lnovic/ooynib/ruutukf/olipii)
  mail.tm         euploading.com 被拉黑
  maildrop.cc     发码通过,150s 未收到
  ethereal.email  发码通过,120s 未收到
  dropmail.me     legacy_token_disabled
  tempmail.lol    2026-11-26 起建箱必须注册账号

设计要点
  1. 只凭邮箱地址就能读信的后端(mailnesia / tempmail_plus)放在续期兜底位:
     accounts.py 续期时手里只有地址,没有建箱时的 token。
  2. 建箱上下文落盘 mail_sessions.json,重启/迁移后仍可读。
  3. 域名黑名单记忆化:被拒过的域名不再浪费发码配额,记录 30 天。
  4. 后端故障(429/连接失败)冷却 10 分钟,自动切下一个。

用法
  from mailapi import new_mailbox, messages, wait_code, mark_blocked
  box = new_mailbox()                 # -> Mailbox(email, provider, token, ctx)
  msgs = messages(box.email)          # -> [{'id','subject','text','html','from','ts'}]
  code, mid = wait_code(box.email, seen)   # 沿用旧签名

  python mailapi.py status            # 看后端/域名/会话状态
  python mailapi.py test              # 每个后端真建一个箱验证
"""
import json
import os
import random
import re
import string
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR") or HERE
STATE_FILE = os.environ.get("MAIL_STATE_FILE") or os.path.join(DATA_DIR, "mail_sessions.json")

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

BLOCK_TTL = 30 * 86400      # 域名被拉黑的记忆时长
DOWN_TTL = 600              # 后端故障冷却
SESSION_TTL = 45 * 86400    # 建箱记录保留(比 key 续期周期长即可)
CODE_RE = re.compile(r"\b(\d{6,8})\b")
BODY_CODE_RE = re.compile(r"(?:code|verification)[^0-9]{0,20}?(\d{6,8})", re.I)

# 默认尝试顺序。想固定后端就设 MAIL_PROVIDER=mailnesia
# mailnesia 排头: 只凭地址可读、建箱零请求、实测收信最快, 且没遇到限流;
# temp_mail_org 虽然域名多但建箱接口 429 很凶, 放后面当域名池用。
ORDER = (os.environ.get("MAIL_ORDER") or
         "mailnesia,tempmail_plus,temp_mail_org,guerrilla").split(",")
ORDER = [x.strip() for x in ORDER if x.strip()]


class MailError(RuntimeError):
    """后端建箱/读取失败。"""


# ------------------------------------------------------------------ HTTP
def _req(url, data=None, headers=None, method=None, timeout=30):
    h = {"User-Agent": UA, "Accept": "application/json, text/plain, */*"}
    h.update(headers or {})
    body = None
    if data is not None:
        if isinstance(data, (bytes, bytearray)):
            body = bytes(data)
        elif isinstance(data, str):
            body = data.encode()
        else:
            body = json.dumps(data).encode()
            h.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=body, headers=h,
                                 method=method or ("POST" if body is not None else "GET"))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode(errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")
    except Exception as e:
        return 0, f"{type(e).__name__}: {e}"


def _rnd(n=10):
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(n))


def _strip_html(s):
    if not s:
        return ""
    s = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", s)
    s = re.sub(r"(?s)<[^>]+>", " ", s)
    for a, b in (("&nbsp;", " "), ("&amp;", "&"), ("&lt;", "<"), ("&gt;", ">"),
                 ("&quot;", '"'), ("&#39;", "'")):
        s = s.replace(a, b)
    return re.sub(r"[ \t\r\f\v]+", " ", s).strip()


# ------------------------------------------------------------------ 后端
class Provider:
    name = ""
    label = ""
    domains = ()        # 已知域名, 用于「全部被拉黑就别建了」
    address_only = False   # 只凭地址就能读信

    def create(self, avoid=()):
        """-> (email, token, ctx)

        avoid: 已被 tokenrouter 拉黑的域名, 建箱时尽量躲开,免得白耗一次发码配额。
        """
        raise NotImplementedError

    def read(self, email, token, ctx):
        raise NotImplementedError

    def __repr__(self):
        return f"<{self.name}>"


class TempMailOrg(Provider):
    """web2.temp-mail.org —— 域名池最大(7 个), 但要 token 才读得动"""
    name = "temp_mail_org"
    label = "temp-mail.org"
    domains = ("aluminico.com", "bankours.com", "dcodesign.com", "epaiy.com",
               "gotypes.com", "jobkeeping.com", "linuzer.com")
    API = "https://web2.temp-mail.org"
    H = {"Origin": "https://temp-mail.org", "Referer": "https://temp-mail.org/"}

    def create(self, avoid=()):
        # API 随机发域名, 抽到拉黑的就重抽, 最多 5 次
        bad = {d.lower() for d in avoid}
        last = ""
        for _ in range(5):
            st, b = _req(self.API + "/mailbox", {}, self.H)
            try:
                d = json.loads(b)
            except Exception:
                raise MailError(f"http={st} {b[:160]}")
            if "mailbox" not in d:
                raise MailError(f"http={st} {b[:160]}")
            addr = d["mailbox"]
            last = addr
            if addr.split("@")[-1].lower() not in bad:
                return addr, d.get("token"), {"token": d.get("token")}
        raise MailError(f"抽到 5 次都是拉黑域名: {last}")

    def read(self, email, token, ctx):
        tok = token or (ctx or {}).get("token")
        if not tok:
            return []
        st, b = _req(self.API + "/messages", headers=dict(self.H, Authorization="Bearer " + tok))
        if st != 200:
            return []
        try:
            arr = json.loads(b)
        except Exception:
            return []
        if isinstance(arr, dict):
            arr = arr.get("messages") or []
        out = []
        for m in arr or []:
            body = m.get("body") or ""
            out.append({"id": m.get("_id") or m.get("id"),
                        "subject": m.get("subject") or "",
                        "from": m.get("from") or "",
                        "text": _strip_html(body) or (m.get("bodyPreview") or ""),
                        "html": body,
                        "ts": m.get("createdAt") or ""})
        return out


class TempMailPlus(Provider):
    """tempmail.plus —— 自由命名, 只凭地址可读"""
    name = "tempmail_plus"
    label = "tempmail.plus"
    domains = ("mailto.plus",)
    address_only = True
    BASE = "https://tempmail.plus"
    H = {"Referer": "https://tempmail.plus/"}

    def create(self, avoid=()):
        addr = _rnd(12) + "@" + self.domains[0]
        st, b = _req(f"{self.BASE}/api/mails?email={addr}&first_id=0&epin=", headers=self.H)
        if st != 200 or "result" not in b:
            raise MailError(f"http={st} {b[:160]}")
        return addr, None, {}

    def read(self, email, token, ctx):
        st, b = _req(f"{self.BASE}/api/mails?email={email}&first_id=0&epin=", headers=self.H)
        if st != 200:
            return []
        try:
            lst = json.loads(b).get("mail_list") or []
        except Exception:
            return []
        out = []
        for m in lst:
            mid = m.get("mail_id") or m.get("id")
            if mid is None:
                continue
            text = ""
            st2, b2 = _req(f"{self.BASE}/api/mails/{mid}?email={email}&epin=", headers=self.H)
            if st2 == 200:
                try:
                    text = json.loads(b2).get("text") or ""
                except Exception:
                    text = ""
            out.append({"id": str(mid),
                        "subject": m.get("subject") or "",
                        "from": m.get("from_mail") or "",
                        "text": _strip_html(text),
                        "html": text,
                        "ts": m.get("time") or ""})
        return out


class Mailnesia(Provider):
    """mailnesia.com —— 自由命名, 只凭地址可读, 实测最快"""
    name = "mailnesia"
    label = "mailnesia.com"
    domains = ("mailnesia.com",)
    address_only = True

    def create(self, avoid=()):
        return _rnd(12) + "@" + self.domains[0], None, {}

    def read(self, email, token, ctx):
        name = email.split("@")[0]
        st, b = _req(f"https://mailnesia.com/mailbox/{name}")
        if st != 200:
            return []
        body = re.search(r"(?is)<tbody[^>]*>(.*?)</tbody>", b)
        if not body:
            return []
        out = []
        for row in re.findall(r"(?is)<tr[^>]*>(.*?)</tr>", body.group(1)):
            link = re.search(r'href="(/mailbox/[^"]+/([0-9a-zA-Z]+))"[^>]*>(.*?)</a>', row, re.S)
            if not link:
                continue
            mid = link.group(2)
            subj = _strip_html(link.group(3))
            if not subj or subj.lower().startswith("delete"):
                continue
            cells = [_strip_html(c) for c in re.findall(r"(?is)<td[^>]*>(.*?)</td>", row)]
            text = ""
            if not CODE_RE.search(subj):
                # 标题里没有验证码才去翻详情页, 省一次请求
                st2, b2 = _req("https://mailnesia.com" + link.group(1))
                if st2 == 200:
                    text = _strip_html(b2)
            out.append({"id": mid, "subject": subj,
                        "from": cells[1] if len(cells) > 1 else "",
                        "text": text or subj, "html": "",
                        "ts": cells[0] if cells else ""})
        return out


class Guerrilla(Provider):
    """guerrillamail —— 需要 sid, 只在别的都不行时用

    2026-11 实测: 6 个前端域名(api./www.sharklasers.com/guerrillamail.info/grr.la)
    的 ajax.php 一律只发 @guerrillamailblock.com, `site=` 参数不生效(换个值仍是
    guerrillamailblock, 给错值还会 400)。所以能发的域名就是这一个, 它被拉黑即整条后端
    作废 —— 不写进 domains 的话会白试 3 轮再降级。
    """
    name = "guerrilla"
    label = "guerrillamail"
    domains = ("guerrillamailblock.com",)
    API = "https://api.guerrillamail.com/ajax.php"
    agent = UA.replace(" ", "+").replace("/", "%2F")

    def create(self, avoid=()):
        bad = {d.lower() for d in avoid}
        if self.domains[0].lower() in bad:
            raise MailError(f"{self.domains[0]} 已拉黑, 后端无域可用")
        st, b = _req(f"{self.API}?f=get_email_address&lang=en&ip=127.0.0.1"
                     f"&agent={self.agent}")
        try:
            d = json.loads(b)
        except Exception:
            raise MailError(f"http={st} {b[:160]}")
        addr = d.get("email_addr") or ""
        if not addr:
            raise MailError(f"http={st} {b[:160]}")
        if addr.split("@")[-1].lower() in bad:
            raise MailError(f"发到拉黑域名 {addr}")
        return addr, d.get("sid_token"), {"sid": d.get("sid_token")}

    def read(self, email, token, ctx):
        sid = token or (ctx or {}).get("sid")
        if not sid:
            return []
        st, b = _req(f"{self.API}?f=check_email&seq=0&sid_token={sid}")
        try:
            lst = json.loads(b).get("list") or []
        except Exception:
            return []
        out = []
        for m in lst:
            mid = m.get("mail_id")
            st2, b2 = _req(f"{self.API}?f=fetch_email&email_id={mid}&sid_token={sid}")
            try:
                d = json.loads(b2)
            except Exception:
                d = {}
            html = d.get("mail_body") or ""
            out.append({"id": str(mid), "subject": d.get("mail_subject") or "",
                        "from": d.get("mail_from") or "",
                        "text": _strip_html(html), "html": html, "ts": ""})
        return out


PROVIDERS = {p.name: p for p in
             (TempMailOrg(), TempMailPlus(), Mailnesia(), Guerrilla())}

# 域名 → 后端 (没落盘上下文时靠域名猜)
_DOMAIN_OWNER = {d: p.name for p in PROVIDERS.values() for d in p.domains}


# ------------------------------------------------------------------ 状态
def _load():
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            d.setdefault("sessions", {})
            d.setdefault("blocked", {})
            d.setdefault("down", {})
            return d
    except Exception:
        pass
    return {"sessions": {}, "blocked": {}, "down": {}}


def _save(d):
    try:
        os.makedirs(os.path.dirname(STATE_FILE) or ".", exist_ok=True)
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=2)
        os.replace(tmp, STATE_FILE)
    except Exception:
        pass


def mark_blocked(email):
    """tokenrouter 拒绝了这个域名 —— 记下来, 以后不再浪费发码配额。"""
    dom = (email or "").split("@")[-1].lower()
    if not dom:
        return
    d = _load()
    d["blocked"][dom] = int(time.time())
    _save(d)


def is_blocked_domain(dom):
    return (dom or "").lower() in set(blocked_domains())


def blocked_domains():
    """还在黑名单有效期内的域名。超过 BLOCK_TTL 的自动失效。"""
    d = _load()
    blocked = d.get("blocked") or {}
    now = time.time()
    alive = {k: v for k, v in blocked.items() if now - (v or 0) <= BLOCK_TTL}
    if len(alive) != len(blocked):
        d["blocked"] = alive
        _save(d)
    return sorted(alive)


def _down(name):
    rec = (_load().get("down") or {}).get(name) or {}
    return float(rec.get("until") or 0) > time.time()


def _mark_down(name, reason):
    d = _load()
    d.setdefault("down", {})[name] = {"until": time.time() + DOWN_TTL,
                                      "reason": str(reason)[:200],
                                      "at": int(time.time())}
    _save(d)


def _mark_up(name):
    d = _load()
    if (d.get("down") or {}).pop(name, None) is not None:
        _save(d)


def _remember(email, provider, token, ctx):
    d = _load()
    d.setdefault("sessions", {})[email] = {"provider": provider, "token": token,
                                           "ctx": ctx or {}, "at": int(time.time())}
    # 顺手清过期记录
    now = time.time()
    d["sessions"] = {k: v for k, v in d["sessions"].items()
                     if now - (v.get("at") or 0) <= SESSION_TTL}
    _save(d)


def forget(email):
    d = _load()
    if (d.get("sessions") or {}).pop(email, None) is not None:
        _save(d)


# ------------------------------------------------------------------ 工厂
class Mailbox:
    """一个已建好的邮箱。ctx 落盘后重启仍可读。"""

    def __init__(self, email, provider, token=None, ctx=None):
        self.email = email
        self.provider = provider
        self.token = token
        self.ctx = ctx or {}

    @property
    def domain(self):
        return self.email.split("@")[-1]

    def messages(self):
        return messages(self.email)

    def __repr__(self):
        return f"<Mailbox {self.email} via {self.provider}>"

    def dict(self):
        return {"email": self.email, "provider": self.provider, "domain": self.domain}


def resolve(email):
    """按地址找到能读它的后端 —— 落了盘用记录, 否则按域名猜。"""
    email = (email or "").strip()
    if not email or "@" not in email:
        return None, {"token": None, "ctx": {}}
    sess = (_load().get("sessions") or {}).get(email) or {}
    name = sess.get("provider")
    if name in PROVIDERS:
        return PROVIDERS[name], {"token": sess.get("token"), "ctx": sess.get("ctx")}
    dom = email.split("@")[-1].lower()
    name = _DOMAIN_OWNER.get(dom)
    if name:
        return PROVIDERS[name], {"token": None, "ctx": {}}
    # 兜底:扫一遍所有 address_only 后端, 谁有信算谁
    for p in PROVIDERS.values():
        if p.address_only:
            return p, {"token": None, "ctx": {}}
    return None, {"token": None, "ctx": {}}


def new_mailbox(provider=None, exclude=(), strict=False):
    """建一个 tokenrouter 应该接受的邮箱。被拉黑的域名自动跳过。

    provider: 指定后端名 (temp_mail_org / tempmail_plus / mailnesia / guerrilla)
    exclude:  额外要跳过的域名
    strict:   True 时只用 provider 指定的后端, 不往后备降级
    """
    want = provider or os.environ.get("MAIL_PROVIDER") or ""
    chain = list(ORDER)
    if want in PROVIDERS and strict:
        chain = [want]
    elif want in PROVIDERS:
        # 指定后端只是「优先」, 挂了照样降级, 否则一次 429 就让注册躺平
        chain = [want] + [x for x in ORDER if x != want]
    skip_dom = {d.lower() for d in (exclude or ())}
    blocked = set(blocked_domains()) | skip_dom
    errs = []

    for name in chain:
        p = PROVIDERS.get(name)
        if not p:
            continue
        if _down(name):
            errs.append(f"{name}: 冷却中")
            continue
        if p.domains and all(d.lower() in blocked for d in p.domains):
            errs.append(f"{name}: 域名全被拉黑")
            continue
        for _ in range(3):
            try:
                email, token, ctx = p.create(avoid=blocked)
            except MailError as e:
                s = str(e)
                errs.append(f"{name}: {e}")
                if "429" in s or "Too Many" in s.lower() or "TooMany" in s:
                    _mark_down(name, e)      # 真限流: 冷却 10 分钟换下一家
                    break
                if "拉黑" in s or "无域可用" in s:
                    break                    # 域名没了, 重试没意义
                time.sleep(0.8)
                continue
            except Exception as e:
                # 代码/解析问题不该把后端拉去冷却 10 分钟, 只记一笔换下一家
                errs.append(f"{name}: {type(e).__name__}: {e}")
                break
            _mark_up(name)
            dom = email.split("@")[-1].lower()
            if dom in blocked:
                errs.append(f"{name}: {dom} 已拉黑")
                continue
            _remember(email, name, token, ctx)
            return Mailbox(email, name, token, ctx)
    raise MailError("没有可用的临时邮箱后端: " + " | ".join(errs[-6:]))


# ------------------------------------------------------------------ 读信
def messages(email):
    """读某个邮箱的邮件。任何后端出问题都返回 []，不抛（沿用旧行为）。"""
    p, meta = resolve(email)
    if not p:
        return []
    try:
        raw = p.read(email, meta.get("token"), meta.get("ctx"))
    except Exception:
        return []
    # address_only 后端读不到时，再试一次落盘的后端（地址可能被迁移过）
    if not raw:
        sess = (_load().get("sessions") or {}).get((email or "").strip())
        if sess and sess.get("provider") in PROVIDERS:
            alt = PROVIDERS[sess["provider"]]
            if alt is not p:
                try:
                    raw = alt.read(email, sess.get("token"), sess.get("ctx"))
                except Exception:
                    raw = []
    return raw or []


def wait_code(email, seen_ids=(), timeout=180, interval=3):
    """等验证码。先看标题，再在正文里找 'code: 123456'。

    返回 (code, mail_id)，超时返回 (None, None)。
    """
    seen = set(seen_ids or ())
    end = time.time() + timeout
    while time.time() < end:
        for m in messages(email):
            if m.get("id") in seen:
                continue
            seen.add(m.get("id"))
            subj = m.get("subject") or ""
            hit = CODE_RE.search(subj)
            if hit:
                return hit.group(1), m.get("id")
            hit = BODY_CODE_RE.search(m.get("text") or "")
            if hit:
                return hit.group(1), m.get("id")
        time.sleep(interval)
    return None, None


# ------------------------------------------------------------------ 诊断
def status():
    d = _load()
    down = d.get("down") or {}
    now = time.time()
    provs = []
    for name in ORDER + [k for k in PROVIDERS if k not in ORDER]:
        p = PROVIDERS.get(name)
        if not p:
            continue
        rec = down.get(name) or {}
        left = int(rec.get("until", 0) - now)
        provs.append({
            "name": name,
            "label": p.label,
            "address_only": p.address_only,
            "domains": list(p.domains),
            "blocked_domains": [x for x in p.domains if x.lower() in
                                {k for k in blocked_domains()}],
            "cooling_down": left if left > 0 else 0,
            "last_error": rec.get("reason") if left > 0 else None,
        })
    return {
        "state_file": STATE_FILE,
        "order": ORDER,
        "forced": os.environ.get("MAIL_PROVIDER") or None,
        "providers": provs,
        "sessions": len(d.get("sessions") or {}),
        "blocked_domains": blocked_domains(),
    }


# ------------------------------------------------------------------ CLI
def _domain_table():
    """所有能拿来注册的邮箱域名 + 当前状态。"""
    d = _load()
    blocked = set(d.get("blocked") or {})
    rows = []
    for name in ORDER + [k for k in PROVIDERS if k not in ORDER]:
        p = PROVIDERS.get(name)
        if not p:
            continue
        for dom in p.domains:
            rows.append((dom, name, p.address_only, dom.lower() in blocked))
    if not rows:
        return "(没有已配置的后端)"
    w = max(len(r[0]) for r in rows)
    out = [f"{'#':>2}  {'域名':<{w}}  {'后端':<14}  {'读信方式':<8}  状态"]
    out.append("-" * (34 + w))
    ok = 0
    for i, (dom, prov, addr_only, bad) in enumerate(rows, 1):
        state = "已拉黑" if bad else "可用"
        ok += 0 if bad else 1
        out.append(f"{i:>2}  {dom:<{w}}  {prov:<14}  "
                   f"{'仅地址' if addr_only else '需token':<8}  {state}")
    out.append(f"\n可用 {ok} / {len(rows)}  状态文件: {STATE_FILE}")
    out.append(f"顺序: {' -> '.join(ORDER)}   (MAIL_ORDER 可改)")
    return "\n".join(out)


def _main(argv):
    cmd = argv[1] if len(argv) > 1 else "status"
    if cmd == "status":
        print(json.dumps(status(), ensure_ascii=False, indent=2))
        return 0
    if cmd == "test":
        names = argv[2:] or list(ORDER)
        for name in names:
            try:
                box = new_mailbox(provider=name)
                msgs = box.messages()
                fb = "" if box.provider == name else f"  (降级到 {box.provider})"
                print(f"[OK  ] {name:14s} {box.email}  inbox={len(msgs)}{fb}")
            except Exception as e:
                print(f"[FAIL] {name:14s} {type(e).__name__}: {str(e)[:180]}")
        return 0
    if cmd == "read" and len(argv) > 2:
        email = argv[2]
        print(f"# {email}")
        for m in messages(email):
            print(f"- [{m.get('id')}] {m.get('subject')}")
            print(f"  {_strip_html(m.get('text'))[:300]}")
        return 0
    if cmd == "unblock" and len(argv) > 2:
        d = _load()
        for dom in argv[2:]:
            d.get("blocked", {}).pop(dom.lower(), None)
        _save(d)
        print("已解除:", argv[2:])
        return 0
    if cmd == "block" and len(argv) > 2:
        d = _load()
        for dom in argv[2:]:
            d["blocked"][dom.lower()] = int(time.time())
        _save(d)
        print("已拉黑:", argv[2:])
        return 0
    if cmd == "up":
        d = _load()
        names = argv[2:] or list(d.get("down") or {})
        for n in names:
            (d.get("down") or {}).pop(n, None)
        _save(d)
        print("已解除冷却:", names or "(无)")
        return 0
    if cmd == "domains":
        print(_domain_table())
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    import sys
    sys.exit(_main(sys.argv))
