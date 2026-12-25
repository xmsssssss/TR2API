#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TokenRouter 前端注册平台（本地 Web UI）

  python webui/server.py            # 默认 http://127.0.0.1:8787
  python webui/server.py 9000       # 指定端口

后端复用 tokenrouter_register.py 的整套流程：
temp-mail 开箱 → go-captcha 滑动破解 → 收码 → cap.js PoW+指纹 → 注册
→ 控制台会话 → 创建密钥（可永久）→ 验证 → 落库 keys.json
"""
import importlib.util
import json
import os
import queue
import random
import re
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
# 数据目录：容器里指到挂载卷，代码目录保持只读
DATA_DIR = os.environ.get("DATA_DIR") or ROOT
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except Exception:
    pass
KEYS_FILE = os.environ.get("KEYS_FILE") or os.path.join(DATA_DIR, "keys.json")
MAIN_KEY_FILE = os.environ.get("MAIN_KEY_FILE") or os.path.join(DATA_DIR, "tokenrouter_key.json")
INDEX_FILE = os.path.join(HERE, "index.html")
LOGIN_FILE = os.path.join(HERE, "login.html")
STATS_FILE = os.environ.get("STATS_FILE") or os.path.join(DATA_DIR, "stats.json")
MAX_ATTEMPTS = 5000      # 统计账本保留的最近尝试条数
MAX_BATCH = 500          # 单批最多排多少个注册任务
MAX_TASKS = 2000         # 内存中保留的任务快照上限（只裁已结束的，防大批量之后内存只涨不降）

spec = importlib.util.spec_from_file_location("tr", os.path.join(ROOT, "tokenrouter_register.py"))
tr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tr)

spec_rot = importlib.util.spec_from_file_location("tr_rotate", os.path.join(ROOT, "tr_rotate.py"))
rot = importlib.util.module_from_spec(spec_rot)
spec_rot.loader.exec_module(rot)

spec_acc = importlib.util.spec_from_file_location("tr_accounts", os.path.join(ROOT, "accounts.py"))
acc = importlib.util.module_from_spec(spec_acc)
spec_acc.loader.exec_module(acc)

spec_auth = importlib.util.spec_from_file_location("tr_auth", os.path.join(HERE, "auth.py"))
auth = importlib.util.module_from_spec(spec_auth)
spec_auth.loader.exec_module(auth)

spec_login = importlib.util.spec_from_file_location("tr_login", os.path.join(ROOT, "tr_login.py"))
tr_login = importlib.util.module_from_spec(spec_login)
spec_login.loader.exec_module(tr_login)

spec_tr = importlib.util.spec_from_file_location("tr_transfer", os.path.join(HERE, "transfer.py"))
trans = importlib.util.module_from_spec(spec_tr)
spec_tr.loader.exec_module(trans)

# 续期策略：ck（JWT）只有 7 天，所以每 RENEW_BEFORE 天（默认 6）就用 ck 换一把新的
# RENEW_DAYS 天 key。周期必须小于 7 天，否则 ck 过期就只能重新过邮箱验证码。
RENEW_BEFORE = float(os.environ.get("RENEW_BEFORE", "6"))
RENEW_DAYS = int(os.environ.get("RENEW_DAYS", "30"))
RENEW_INTERVAL = int(os.environ.get("RENEW_INTERVAL", "7200"))   # 2 小时扫一次
ON_RENEW = []      # app.py 注册回调（续完要热加载号池）
ON_KEY = []        # 注册出新 key 后的回调（同样要热加载号池）

STEP_DEFS = ["mail", "send", "code", "cap", "register", "console", "key", "verify"]

TASKS = {}
TASK_ORDER = []
QLOCK = threading.Lock()
WORK_Q = queue.Queue()


def trim_tasks(keep=None):
    """只裁剪已结束的任务，保证 TASKS / TASK_ORDER 不会无限增长。调用方不得持有 QLOCK。"""
    keep = MAX_TASKS if keep is None else keep
    with QLOCK:
        i, drop = 0, max(0, len(TASK_ORDER) - keep)
        while i < len(TASK_ORDER) and drop > 0:
            tid = TASK_ORDER[i]
            t = TASKS.get(tid) or {}
            if t.get("status") in ("done", "error", "stopped"):
                TASKS.pop(tid, None)
                TASK_ORDER.pop(i)
                drop -= 1
            else:
                i += 1


# ------------------------------------------------------------------ 任务辅助
def now_ts():
    return time.strftime("%H:%M:%S")


def log(task, text, level="info"):
    with QLOCK:
        task["logs"].append({"ts": now_ts(), "level": level, "text": str(text)})
        if len(task["logs"]) > 3000:
            del task["logs"][:1000]


def step(task, sid, state, detail=None):
    s = task["steps"].setdefault(sid, {"id": sid, "state": "idle", "detail": ""})
    s["state"] = state
    if detail is not None:
        s["detail"] = detail


def load_keys():
    try:
        with open(KEYS_FILE, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict) and isinstance(d.get("keys"), list):
            return d
    except Exception:
        pass
    return {"base_url": tr.API_HOST + "/v1", "note": "", "keys": []}


def save_keys(d):
    # 原子写 + 和 accounts 共用同一把锁。
    # 以前这里是裸的 open(...,"w") 截断重写，而 accounts.save_all 用的是
    # tmp+replace —— 两套写法操作同一份 keys.json：
    #   · 写到一半进程被杀 → keys.json 变成半截 JSON，432 把 key 一次丢光
    #   · 写到一半被别人读到 → load_keys 解析失败返回空表，号池瞬间清零
    lock = getattr(acc, "KEYS_LOCK", None)
    if lock is not None:
        with lock:
            _write_keys(d)
    else:
        _write_keys(d)


def _write_keys(d):
    tmp = f"{KEYS_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=2)
        os.replace(tmp, KEYS_FILE)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except Exception:
                pass


def record_key(res, password, batch=None):
    # 读-改-写整段加锁：注册线程改的是「读出来、插入、整个写回」，
    # 和 webui 的关闭账号 / 去重共用同一个文件，不锁就是后写覆盖先写。
    lock = getattr(acc, "KEYS_LOCK", None)
    if lock is not None:
        with lock:
            return _record_key(res, password, batch)
    return _record_key(res, password, batch)


def _record_key(res, password, batch=None):
    d = load_keys()
    d.setdefault("keys", [])
    # deviceId 已在注册流程里坐实（密码+邮箱码走过一次），这里只负责落盘。
    # 拿不到就退化成现生成一个 UUID —— 那种情况下续期会多要一次邮箱码。
    try:
        dev = res.get("device_id") or tr_login.device_id(res["email"])
    except Exception:
        dev = ""
    d["keys"].insert(0, {
        "label": "webui",
        "email": res["email"],
        "password": password,
        "batch": batch or res.get("batch") or "",
        "token_id": res["token_id"],
        "api_key": res["api_key"],
        "expired_time": res["expired_time"],
        "expires_at": res["expired_time"],
        "permanent": res["expired_time"] == -1,
        "allow_ips": res.get("allow_ips", ""),
        "verified": res.get("verified", False),
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "registered_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "renewals": 0,
        "ck": res.get("ck"),
        "device_id": dev,
    })
    save_keys(d)
    try:
        with open(MAIN_KEY_FILE, "w", encoding="utf-8") as f:
            json.dump(res, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


# ------------------------------------------------------------------ 统计账本
STEP_LABELS = {
    "mail": "准备邮箱", "send": "发送验证码", "code": "收取验证码",
    "cap": "cap 验证", "register": "提交注册", "console": "建立会话",
    "key": "创建密钥", "verify": "验证密钥",
}


def load_stats():
    try:
        with open(STATS_FILE, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        d = {}
    if not isinstance(d.get("attempts"), list):
        d["attempts"] = []
    if not isinstance(d.get("renew"), dict):
        d["renew"] = {"total": 0, "failed": 0, "last_at": None}
    if not d.get("since"):
        d["since"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    return d


def save_stats(d):
    tmp = f"{STATS_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=2)
        os.replace(tmp, STATS_FILE)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except Exception:
                pass


STATS_LOCK = threading.RLock()


def record_attempt(rec):
    # 读-改-写加锁：多个注册 worker 同时记一笔时会互相覆盖，
    # 表现为统计账本里少了成功的记录（而 key 明明已经落库）。
    with STATS_LOCK:
        d = load_stats()
        d["attempts"].append(rec)
        if len(d["attempts"]) > MAX_ATTEMPTS:
            del d["attempts"][: len(d["attempts"]) - MAX_ATTEMPTS]
        save_stats(d)


def first_err_step(task):
    for sid in STEP_DEFS:
        if (task["steps"].get(sid) or {}).get("state") == "err":
            return sid
    return ""


def mask_key(k):
    k = k or ""
    return (k[:6] + "…" + k[-4:]) if len(k) > 12 else k


def _finish_attempt(task, ok, cancelled=False):
    """一次注册跑完（成功 / 失败 / 被停）都记一条，供账号统计页汇总。"""
    if cancelled and not task.get("started_at"):
        return                      # 排队时就被停掉的，不算一次尝试
    t0 = task.get("started_at") or time.time()
    res = task.get("result") or {}
    rec = {
        "ts": int(t0),
        "at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t0)),
        "batch": task.get("batch"),
        "seq": int(task.get("seq") or 0),
        "email": task.get("email") or res.get("email") or "",
        "ok": bool(ok),
        "cancelled": bool(cancelled),
        "stage": "" if ok else first_err_step(task),
        "error": "" if ok else (("已手动停止" if cancelled else "") or (task.get("error") or ""))[:300],
        "seconds": round(time.time() - t0, 1),
        "gap": round(float(task.get("gap") or 0), 1),
        "token_id": res.get("token_id"),
        "key_mask": mask_key(res.get("api_key")),
    }
    try:
        record_attempt(rec)
    except Exception as e:
        print(f"[stats] 写统计失败: {e}", flush=True)
    if ok:
        for cb in ON_KEY:
            try:
                cb()
            except Exception:
                pass


def stats_summary():
    d = load_stats()
    all_atts = [a for a in (d.get("attempts") or []) if isinstance(a, dict)]
    # 被手动停止的不算成功也不算失败，单独计数
    atts = [a for a in all_atts if not a.get("cancelled")]
    cancelled_n = len(all_atts) - len(atts)
    now = time.time()
    day0 = time.mktime(time.strptime(time.strftime("%Y-%m-%d"), "%Y-%m-%d"))
    h24 = now - 86400

    def agg(items):
        s = sum(1 for a in items if a.get("ok"))
        return {"total": len(items), "success": s, "failed": len(items) - s}

    total = agg(atts)
    secs = sorted(a.get("seconds") or 0 for a in atts if a.get("ok") and a.get("seconds"))
    stage_cnt, reason_cnt = {}, {}
    for a in atts:
        if a.get("ok"):
            continue
        st = a.get("stage") or "unknown"
        stage_cnt[st] = stage_cnt.get(st, 0) + 1
        r = (a.get("error") or "").strip() or "未知错误"
        reason_cnt[r] = reason_cnt.get(r, 0) + 1

    a = acc.summary()
    keys = a.get("keys") or []
    renew_hist = d.get("renew") or {}
    return {
        "ok": True,
        "totals": total,
        "cancelled": cancelled_n,
        "backfilled": sum(1 for x in atts if x.get("backfill")),
        "today": agg([x for x in atts if (x.get("ts") or 0) >= day0]),
        "last24h": agg([x for x in atts if (x.get("ts") or 0) >= h24]),
        "success_rate": round(total["success"] * 100.0 / total["total"], 1) if total["total"] else 0.0,
        "avg_seconds": round(sum(secs) / len(secs), 1) if secs else 0,
        "p50_seconds": round(secs[len(secs) // 2], 1) if secs else 0,
        "running": sum(1 for t in TASKS.values() if t.get("status") == "running"),
        "queued": sum(1 for t in TASKS.values() if t.get("status") == "queued"),
        "stages": [{"stage": k, "label": STEP_LABELS.get(k, k), "count": v}
                   for k, v in sorted(stage_cnt.items(), key=lambda x: -x[1])],
        "reasons": [{"reason": k, "count": v}
                    for k, v in sorted(reason_cnt.items(), key=lambda x: -x[1])[:10]],
        "accounts": {
            "total": len(keys),
            "disabled": a.get("disabled") or 0,
            "active": len(keys) - (a.get("disabled") or 0),
            "history": a.get("history") or 0,
            "with_ck": sum(1 for k in keys if k.get("has_ck") and not k.get("disabled")),
            "due": sum(1 for k in keys if k.get("due")),
            "expiring7": sum(1 for k in keys if not k.get("disabled")
                             and k.get("days_left") is not None
                             and k["days_left"] <= 7),
        },
        "renew": {
            "total": renew_hist.get("total", 0),
            "failed": renew_hist.get("failed", 0),
            "last_at": renew_hist.get("last_at"),
            "running": RENEW_STATE["running"],
            "last_run": {"renewed": RENEW_STATE["renewed"],
                         "failed": len(RENEW_STATE["failed"]),
                         "at": RENEW_STATE["last_at"]},
        },
        "policy": {"before_days": RENEW_BEFORE, "days": RENEW_DAYS,
                   "interval": RENEW_INTERVAL},
        "recent": list(reversed(all_atts[-30:])),
        "since": d.get("since"),
        "accounts_detail": keys,
    }


# ------------------------------------------------------------------ 取消
class Cancelled(Exception):
    """用户手动停止任务。"""


def _ck(task, what=""):
    if task.get("cancel"):
        raise Cancelled(f"已停止{'（' + what + '前）' if what else ''}")


# ------------------------------------------------------------------ 单次注册
def do_one(task, opts, ctx=None):
    """可断点续跑：ctx 保存已通过的环节（邮箱 / 验证码 / jwt），换 IP 重试时直接复用。"""
    ctx = ctx if isinstance(ctx, dict) else {}
    email = ctx.get("email") or (opts.get("email") or "").strip()
    password = ctx.get("password") or (opts.get("password") or "").strip() or "Tr0ub4dor&3xyz"
    ctx["password"] = password
    # 默认 30 天 + 不绑 IP（全放行）。到期前由 accounts.renew_due() 自动换新 key。
    permanent = bool(opts.get("permanent", False))
    allow_cidr = (opts.get("allow_ips") or "").strip() or None
    if permanent and not allow_cidr:
        # 永久必须配 /24 白名单，这里把全部已知落地段都写进去
        allow_cidr = ",".join(rot.KNOWN_CIDRS)

    jwt = ctx.get("jwt")
    pbd_uid = ctx.get("uid") or ""

    if jwt:
        # 上一轮已经注册成功（比如卡在控制台/建 key），整段注册流程全部复用
        log(task, f"复用上一轮已注册的账号 {email}，跳过邮箱 / 验证码 / cap / 注册", "ok")
        for sid in ("mail", "send", "code", "cap", "register"):
            step(task, sid, "ok", "复用")
        step(task, "mail", "ok", email)
        task["email"] = email
    else:
        # 1) 邮箱 / 2) 发码 —— 这两步现在绑在一起：tokenrouter 会拒一次性邮箱域名，
        #    acquire_and_send 会换后端换域名重试，所以不能像以前那样各走各的。
        _ck(task, "准备邮箱")
        code = ctx.get("code")
        if code:
            step(task, "mail", "ok", email)
            step(task, "send", "ok", "复用")
            log(task, f"复用上一轮已收到的验证码 {code}，跳过发码 / 收码", "ok")
        else:
            step(task, "mail", "run")
            step(task, "send", "run")
            try:
                box, seen, _r = tr.acquire_and_send(
                    prefer=email or None,
                    log=lambda m, lv="info": log(task, m, lv))
            except RuntimeError as e:
                msg = str(e)[:200]
                step(task, "mail", "err", msg)
                step(task, "send", "err", msg)
                raise
            email = box.email
            log(task, f"{'指定' if box.provider is None else box.provider} 邮箱 {email}", "ok")
            step(task, "mail", "ok", email)
            log(task, "验证码邮件已发出", "ok")
            step(task, "send", "ok")
        ctx["email"] = email
        task["email"] = email

        # 3) 收码
        if not code:
            step(task, "code", "run")
            code = None
            end = time.time() + 180
            while time.time() < end:
                _ck(task, "等验证码")
                code, _mid = tr.wait_code(email, seen, timeout=15)
                if code:
                    break
            if not code:
                step(task, "code", "err", "180s 内未收到")
                raise RuntimeError("未收到验证码邮件")
            ctx["code"] = code
            log(task, f"验证码 {code}", "ok")
        step(task, "code", "ok", code)

        # 4) cap（token 可能一次性，换 IP 后重新解一次）
        _ck(task, "cap 验证")
        step(task, "cap", "run")
        t0 = time.time()
        cap = tr.solve_cap()
        if not cap:
            step(task, "cap", "err", "redeem 失败")
            raise RuntimeError("cap 验证失败")
        log(task, f"cap 通过（{time.time() - t0:.1f}s）", "ok")
        step(task, "cap", "ok")

        # 5) 注册
        _ck(task, "提交注册")
        step(task, "register", "run")
        r = tr.gql(tr.REGISTER, {"email": email, "password": password,
                                 "verificationCode": code, "captchaToken": cap})
        node = (r.get("data") or {}).get("emailRegister") or {}
        data = node.get("data") or {}
        jwt = data.get("token")
        if not jwt:
            msg = ((r.get("errors") or [{}])[0].get("message") or str(r))[:200]
            step(task, "register", "err", msg)
            raise RuntimeError(f"注册失败：{msg}")
        pbd_uid = data.get("userId") or ""
        ctx["jwt"] = jwt
        ctx["uid"] = pbd_uid
        log(task, f"注册成功 userId={pbd_uid}", "ok")
        step(task, "register", "ok", email)

        # 5.5) 绑定 deviceId —— 让这个号以后「只凭密码」就能续期
        #      emailRegister 是不带 deviceId 的，注册时生成的 UUID 服务端根本没见过，
        #      所以第一次用它登录必然要邮箱验证码。趁邮箱还能读信（mailnesia 几分钟就作废），
        #      立刻过一次「密码+邮箱码」把 deviceId 坐实；之后续期就再也不用碰邮箱了。
        #      这一步失败不影响 key 已经建好，只是以后续期要多走一次邮箱码。
        try:
            _ck(task, "绑定免验证码 deviceId")
            dev = tr_login.device_id(email)
            _tok, _raw, dev2 = tr_login.login_full(
                email, password, keep_dev=dev, timeout=120,
                log=lambda m: log(task, m, "info"))
            ctx["device_id"] = dev2 or dev
            log(task, "deviceId 已受信：以后续期只凭密码", "ok")
        except tr_login.LoginThrottled as e:
            # 限流不是这个号的问题，换出口再说；先把 deviceId 记下来，下次续期还能用
            ctx["device_id"] = tr_login.device_id(email)
            log(task, f"绑定 deviceId 被限流（{e}），稍后续期时会重试", "warn")
        except Exception as e:
            ctx["device_id"] = tr_login.device_id(email)
            log(task, f"绑定 deviceId 失败（{str(e)[:100]}），续期时会重试", "warn")

    # 6) 控制台会话 → 7) 建 key → 8) 验证
    #    这一段单独重试：账号已经建好了，不能因为一次 SSL 断流就白扔。
    k = None
    sess = {}
    ck = None
    for attempt in range(3):
        try:
            _ck(task, "建立控制台会话")
            step(task, "console", "run")
            con = tr.Console()
            auth, sess = con.login(jwt, pbd_uid)
            log(task, f"控制台会话 id={sess.get('id')}", "ok")
            step(task, "console", "ok", f"uid {sess.get('id')}")
            # 存 ck：之后续期不用再过邮箱验证码
            ck = con.dump_ck(jwt, sess.get("id"))

            _ck(task, "创建密钥")
            step(task, "key", "run")
            k = con.create_key(auth, permanent=permanent, allow_cidr=allow_cidr)
            log(task, f"key 已创建 token#{k.get('id')} expired_time={k.get('_expired_time')} "
                      f"allow_ips={k.get('_allow_ips') or '(全放行)'}", "ok")
            step(task, "key", "ok", f"token#{k.get('id')}")
            break
        except tr.TransportError as e:
            if attempt >= 2:
                raise
            log(task, f"控制台/建 key 遇到网络故障，重试 {attempt + 1}/2（{e}）", "warn")
            time.sleep(2 + attempt)

    # 8) 验证（刚建好的 key 上游有缓存延迟，多试几轮）
    step(task, "verify", "run")
    ok, n = False, 0
    for attempt in range(5):
        ok, n = tr.verify_key(k["key"])
        if ok:
            break
        time.sleep(2.5 + attempt)
    if ok:
        log(task, f"/v1/models OK {n} 个模型", "ok")
    else:
        log(task, "/v1/models 暂未通过（key 已创建，通常稍后自动生效）", "warn")
    step(task, "verify", "ok" if ok else "warn", f"{n} models")

    exp = k.get("_expired_time")
    if exp and exp > 0:
        log(task, f"到期 {time.strftime('%Y-%m-%d', time.localtime(exp))}"
                  f"（剩 {int((exp - time.time()) / 86400)} 天，到期前自动续）", "ok")
    res = {
        "email": email,
        "api_key": k["key"],
        "token_id": k.get("id"),
        "expired_time": exp,
        "expires_at": exp,
        "allow_ips": k.get("_allow_ips") or "",
        "base_url": tr.API_HOST + "/v1",
        "verified": ok,
        "model_count": n,
        "permanent": exp == -1,
        "ck": ck,
        "device_id": ctx.get("device_id") or "",
    }
    record_key(res, password, task.get("batch"))
    return res


# ------------------------------------------------------------------ 续期
RENEW_STATE = {"running": False, "last_at": None, "renewed": 0, "failed": []}
RENEW_LOCK = threading.Lock()


def renew_once(before_days=None, days=None, dry=False):
    try:
        renewed, failed = acc.renew_due(
            before_days=RENEW_BEFORE if before_days is None else float(before_days),
            days=RENEW_DAYS if days is None else int(days),
            log=lambda m: print(m, flush=True),
            dry=dry)
    finally:
        # 续期期间可能为了躲限流换过节点，跑完回到所有老 key 都认的节点
        try:
            rot.restore_home(log=lambda m: print(m, flush=True))
        except Exception:
            pass
    RENEW_STATE.update({"last_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
                        "renewed": renewed, "failed": failed})
    if not dry:
        try:
            with STATS_LOCK:
                d = load_stats()
                r = d.setdefault("renew", {"total": 0, "failed": 0})
                r["total"] = int(r.get("total") or 0) + int(renewed)
                r["failed"] = int(r.get("failed") or 0) + len(failed)
                r["last_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
                save_stats(d)
        except Exception:
            pass
    if renewed and not dry:
        for cb in ON_RENEW:
            try:
                cb()
            except Exception:
                pass
    return renewed, failed


def renew_loop():
    """后台定时扫：到期前 RENEW_BEFORE 天给账号新建一把 RENEW_DAYS 天的 key。"""
    time.sleep(20)
    while True:
        try:
            should_run = False
            with RENEW_LOCK:
                if not RENEW_STATE["running"]:
                    RENEW_STATE["running"] = True
                    should_run = True
            if should_run:
                try:
                    renewed, failed = renew_once()
                    if renewed or failed:
                        print(f"[renew] 续期 {renewed} 个 · 失败 {len(failed)}", flush=True)
                finally:
                    with RENEW_LOCK:
                        RENEW_STATE["running"] = False
        except Exception as e:
            print(f"[renew] 出错: {e}", flush=True)
        time.sleep(RENEW_INTERVAL)


def start_renew_loop():
    t = threading.Thread(target=renew_loop, daemon=True)
    t.start()
    return t


# ------------------------------------------------------------------ worker
def _reset_steps(task, keep_ok=False):
    """keep_ok=True 时保留上一轮已通过的环节（换 IP 重试不清进度）。"""
    old = task.get("steps") or {}
    task["steps"] = {}
    for sid in STEP_DEFS:
        s = old.get(sid) or {}
        if keep_ok and s.get("state") == "ok":
            task["steps"][sid] = s
        else:
            task["steps"][sid] = {"id": sid, "state": "idle", "detail": ""}


def _sleep_gap(task, secs):
    """批次内自定义间隔：分片睡，顺便把剩余秒数写进 task 供前端显示。"""
    end = time.time() + secs
    logged = 0
    while True:
        if task.get("cancel"):
            task["waiting"] = 0
            return
        left = end - time.time()
        if left <= 0:
            break
        task["waiting"] = int(left)
        done = secs - left
        if done - logged >= 20:
            logged = done
            log(task, f"间隔等待中，还剩 {int(left)}s")
        time.sleep(min(1.0, max(0.05, left)))
    task["waiting"] = 0


def worker():
    while True:
        tid = WORK_Q.get()
        task = TASKS.get(tid)
        if not task:
            continue
        # 排队时就被停掉的，直接跳过
        if task.get("cancel"):
            task["status"] = "stopped"
            task["waiting"] = 0
            log(task, "排队中被停止，跳过", "warn")
            continue

        task["status"] = "running"
        tr.log = lambda *a, _t=task: log(_t, " ".join(str(x) for x in a))
        tlog = lambda m: log(task, m)

        # 批次内自定义间隔：第 2 个起先等一段随机时间再开跑
        gap = float(task.get("gap") or 0)
        if gap > 0:
            log(task, f"自定义间隔：等 {gap:.0f}s 后开始（本批第 {int(task.get('seq') or 0) + 1} 个）")
            _sleep_gap(task, gap)

        task["started_at"] = time.time()
        seg = ""
        ok = False
        ctx = task.setdefault("ctx", {})
        try:
            for attempt in range(3):
                # 第 2 轮起保留已通过的环节，配合 ctx 从断点继续
                _reset_steps(task, keep_ok=(attempt > 0))
                if task.get("cancel"):
                    raise Cancelled("已停止")
                ip, seg, rotated = rot.ensure_clean(
                    log=tlog, should_stop=lambda: bool(task.get("cancel")))
                if seg and seg not in rot.KNOWN_CIDRS:
                    rot.KNOWN_CIDRS.insert(0, seg)
                log(task, f"出口 {ip or '?'}（{seg or '-'}）"
                          f"{' · 已轮换' if rotated else ''}", "ok")
                try:
                    res = do_one(task, task["opts"], ctx)
                except Cancelled:
                    raise
                except tr.TransportError as e:
                    if attempt < 2:
                        log(task, f"网络故障（{e}），重试 {attempt + 1}/2（保留已通过环节）", "warn")
                        time.sleep(3)
                        continue
                    raise
                except RuntimeError as e:
                    if rot.is_throttle_error(str(e)) and attempt < 2:
                        done = [k for k in ("mail", "code", "jwt") if ctx.get(k)]
                        log(task, f"该出口被限流，换 IP 后继续"
                                  f"{'（复用 ' + '/'.join(done) + '）' if done else ''}"
                                  f" 重试 {attempt + 1}/2", "warn")
                        if seg:
                            rot.mark_throttled(seg, str(e))
                        rot.rotate(log=tlog, should_stop=lambda: bool(task.get("cancel")))
                        continue
                    raise
                if seg:
                    rot.mark_good(seg)
                task["result"] = res
                task["status"] = "done"
                ok = True
                log(task, "全部完成", "ok")
                break
        except Cancelled as e:
            task["status"] = "stopped"
            task["error"] = str(e)
            log(task, f"{e}", "warn")
        except Exception as e:
            task["error"] = str(e)
            task["status"] = "error"
            log(task, f"失败：{e}", "err")
            log(task, traceback.format_exc().strip().splitlines()[-1], "err")
        finally:
            for s in task["steps"].values():
                if s["state"] == "run":
                    s["state"] = "err" if task["status"] == "error" else "idle"
            _finish_attempt(task, ok, cancelled=(not ok and task.get("cancel")))
            # 队列里还有任务就留在当前出口 —— 回家节点再出来要多扫一轮节点，白烧两三分钟
            if WORK_Q.empty():
                try:
                    rot.restore_home(log=tlog)
                except Exception:
                    pass
            else:
                log(task, "队列里还有任务，保持当前出口（不回归家节点）")


# ------------------------------------------------------------------ OpenAI 接口信息
MODELS_CACHE = {"at": 0.0, "ok": False, "count": 0, "error": ""}
MODELS_LOCK = threading.Lock()


def _gw():
    """一体化进程里 app.py 会把网关模块注册成 tr_gateway。"""
    return sys.modules.get("tr_gateway")


def data_dir_ok():
    """数据目录能不能写。

    Docker 里 ./data 如果被宿主机 root 占用，容器内的 uid 10001 写不了，
    设密码 / 存 key / 存统计全都会 500（早先版本更是直接断连接 → 502）。
    启动时打印一行，/api/health 也带着，别让人对着 502 猜。
    """
    try:
        p = os.path.join(DATA_DIR, ".write_test")
        with open(p, "w", encoding="utf-8") as f:
            f.write("ok")
        os.remove(p)
        return True, ""
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


def _data_paths():
    """导入导出要碰的文件，跟着 DATA_DIR 走。"""
    gw = _gw()
    return {
        "keys_file": KEYS_FILE,
        "stats_file": STATS_FILE,
        "tokens_file": getattr(gw, "TOKENS_FILE", None) if gw else None,
        "policy_file": getattr(gw, "POLICY_FILE", None) if gw else None,
        "ip_file": getattr(rot, "STATE_FILE", None),
        "egress_file": getattr(rot, "EGRESS_MAP", None),
        "mail_file": getattr(getattr(tr, "mailapi", None), "STATE_FILE", None),
    }


def _after_import():
    """导入完把内存里的号池 / 对外 key / 策略重新读一遍，不然要等重启。"""
    gw = _gw()
    if not gw:
        return
    for fn in ("reload_pool", "_load_tokens", "load_policy"):
        f = getattr(gw, fn, None)
        if not callable(f):
            continue
        try:
            if fn == "reload_pool":
                f(gw.POOL)
            else:
                f()
        except Exception:
            pass
    try:
        gw.MODELS_CACHE["at"] = 0.0
    except Exception:
        pass


def _local_base(handler):
    host = (handler.headers.get("Host") or "").strip()
    if not host:
        a = handler.server.server_address
        host = f"{a[0]}:{a[1]}"
    return f"http://{host}"


def _loopback_base(handler):
    """探自己用回环地址，不要用 Host 头。

    Host 头是浏览器访问用的公网地址。Docker 部署时容器拿它去请求自己的公网 IP，
    要绕出去再回来，撞上 hairpin NAT / 防火墙 / 云安全组就是
    `<urlopen error timed out>`；本地 127.0.0.1:8090 一切正常，所以本地测不出来。
    探测本身只关心「网关在我这进程里通不通」，走 127.0.0.1 才是对的目标。
    """
    try:
        port = handler.server.server_address[1]
    except Exception:
        port = 8090
    return f"http://127.0.0.1:{port}"


def probe_models(base, force=False):
    """走一遍自己的 /v1/models，拿到真实可用模型数（缓存 5 分钟，失败只缓存 15 秒）。"""
    now = time.time()
    with MODELS_LOCK:
        if not force and MODELS_CACHE["at"] and now - MODELS_CACHE["at"] < 300:
            return dict(MODELS_CACHE)
    gw = _gw()
    tok = ""
    if gw and getattr(gw, "TOKENS", None):
        tok = gw.TOKENS[0].get("token") or ""
    tok = tok or os.environ.get("GATEWAY_TOKEN") or "sk-local"
    req = urllib.request.Request(base + "/v1/models",
                                 headers={"Authorization": "Bearer " + tok})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10) as r:
            d = json.loads(r.read().decode("utf-8") or "{}")
        with MODELS_LOCK:
            MODELS_CACHE.update({"at": now, "ok": True,
                                 "count": len(d.get("data") or []), "error": ""})
            return dict(MODELS_CACHE)
    except Exception as e:
        with MODELS_LOCK:
            MODELS_CACHE.update({"at": now - 285, "ok": False, "count": 0,
                                 "error": str(e)[:200]})
            return dict(MODELS_CACHE)


def _filter_pool_rows(rows, state="all", q="", sort_by="default"):
    """对号池明细做筛选、搜索、排序，避免把几千条全量扔给前端卡死浏览器。"""
    st = (state or "all").strip().lower()
    kw = (q or "").strip().lower()
    out = []
    for s in rows:
        is_dead = bool(s.get("dead"))
        dr = s.get("dead_reason") or ("ip_blocked" if is_dead else "")
        is_cool = (not is_dead) and bool(s.get("cooling"))
        if st == "available" and (is_dead or is_cool):
            continue
        elif st == "cooling" and not is_cool:
            continue
        elif st == "dead" and not is_dead:
            continue
        elif st == "disabled" and not (is_dead and dr == "disabled"):
            continue
        elif st == "ip_blocked" and not (is_dead and dr != "disabled"):
            continue
        if kw:
            hay = f"{s.get('key') or ''} {s.get('last_error') or ''}".lower()
            if kw not in hay:
                continue
        out.append(s)
    if sort_by == "errors":
        out.sort(key=lambda x: (-(x.get("errors") or 0), -(x.get("requests") or 0)))
    elif sort_by == "requests":
        out.sort(key=lambda x: (-(x.get("requests") or 0), -(x.get("errors") or 0)))
    elif sort_by == "cooldown":
        out.sort(key=lambda x: (-(x.get("cooldown_left") or 0), -(x.get("errors") or 0)))
    return out


def openai_info(handler):
    base = _local_base(handler)
    gw = _gw()
    out = {"ok": True, "base_url": base + "/v1",
           "gateway_token_required": bool(gw and gw.TOKENS)}
    if not gw:
        out.update({"pool_loaded": False})
        return out
    qs = handler.path.split("?", 1)[1] if "?" in handler.path else ""
    qparams = urllib.parse.parse_qs(qs)
    def _qp(name, default=""):
        return (qparams.get(name) or [default])[0]
    try:
        pool_page = max(1, int(_qp("pool_page", "1")))
    except Exception:
        pool_page = 1
    try:
        pool_size = max(1, min(200, int(_qp("pool_size", "20"))))
    except Exception:
        pool_size = 20
    pool_state = _qp("pool_state", "all")
    pool_q = _qp("pool_q", "")
    pool_sort = _qp("pool_sort", "default")
    inc_pool = _qp("include_pool", "1").lower() not in ("0", "false", "no")

    st = gw.POOL.stats()
    all_rows = st.get("pool") or []
    filtered = _filter_pool_rows(all_rows, pool_state, pool_q, pool_sort) if inc_pool else []
    total_filtered = len(filtered)
    total_pages = max(1, (total_filtered + pool_size - 1) // pool_size)
    if pool_page > total_pages:
        pool_page = total_pages
    start = (pool_page - 1) * pool_size
    page_rows = filtered[start:start + pool_size] if inc_pool else []

    out.update({
        "pool_loaded": True,
        "upstream": gw.current_upstream(),
        "upstreams": gw.upstream_public(),
        "proxy": gw.proxy_public(),
        "tokens": gw.tokens_public(),
        "policy": gw.policy(),
        "usage": gw.REQLOG.summary(recent=1)["totals"],
        "keys": st["keys"], "available": st["available"], "cooling": st["cooling"],
        "inflight": st["inflight"], "limit_per_key": st["limit_per_key"],
        "cooldown_seconds": st["cooldown_seconds"],
        "total_requests": st["total_requests"], "ok_requests": st["ok"],
        "rate_limited": st["rate_limited"], "failed": st["failed"],
        "dead_keys": st.get("dead") or 0,
        "dead_disabled": st.get("dead_disabled") or 0,
        "dead_ip_blocked": st.get("dead_ip_blocked") or 0,
        "pool_total": len(all_rows),
        "pool_filtered": total_filtered if inc_pool else len(all_rows),
        "pool_page": pool_page,
        "pool_size": pool_size,
        "pool_pages": total_pages,
        "pool": [{"key": s.get("key"), "inflight": s.get("inflight") or 0,
                  "limit": s.get("limit") or 0,
                  "cooling": bool(s.get("cooling")),
                  "dead": bool(s.get("dead")),
                  "dead_reason": s.get("dead_reason") or "",
                  "dead_hits": s.get("dead_hits") or 0,
                  "cooldown_left": s.get("cooldown_left") or 0,
                  "cooldown_count": s.get("cooldown_count") or 0,
                  "requests": s.get("requests") or 0,
                  "errors": s.get("errors") or 0,
                  "last_error": (s.get("last_error") or "")[:160]}
                 for s in page_rows],
    })
    out["models"] = probe_models(_loopback_base(handler))
    return out


# ------------------------------------------------------------------ HTTP
class Handler(BaseHTTPRequestHandler):
    server_version = "TRRegUI/1.0"

    def log_message(self, fmt, *args):  # 静音访问日志
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8", headers=None):
        raw = body if isinstance(body, bytes) else str(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (headers or []):
            self.send_header(k, v)
        for k, v in getattr(self, "_cookies", []):
            self.send_header(k, v)
        self._cookies = []
        self.end_headers()
        self._responded = True
        try:
            self.wfile.write(raw)
        except Exception:
            pass

    def _fail(self, e):
        """把没兜住的异常变成能看懂的 500。

        原来异常会直接冒到 handle_one_request，连接被断开、不发任何响应 ——
        反代看到「后端没给响应就断」只能回 502，完全看不出哪里出错。
        典型场景：数据目录不可写（Docker 里 bind mount 被 root 占用）。
        """
        path = getattr(self, "path", "?")
        print(f"[!] {path} 处理失败: {type(e).__name__}: {e}", flush=True)
        print(traceback.format_exc().strip(), flush=True)
        if getattr(self, "_responded", False):
            return          # 已经开始回了（流式），不能再塞一个响应
        msg = f"{type(e).__name__}: {e}"
        if isinstance(e, PermissionError):
            msg += (f" —— 数据目录写不了。检查 {DATA_DIR} 的挂载和权限"
                    f"（容器内 uid 10001 要有写权限）")
        try:
            self._json({"ok": False, "error": msg, "path": path}, 500)
        except Exception:
            pass

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, ensure_ascii=False))

    def _snap(self, t, consume=False):
        with QLOCK:
            logs = list(t["logs"])
            if consume:
                t["logs"] = []
        snap = {
            "id": t["id"],
            "status": t["status"],
            "steps": list(t["steps"].values()),
            "logs": logs,
            "result": t["result"],
            "error": t["error"],
            "waiting": t.get("waiting") or 0,
            "gap": t.get("gap") or 0,
            "seq": t.get("seq") or 0,
            "email": t.get("email") or "",
            "cancel": bool(t.get("cancel")),
        }
        return snap

    # --- 登录
    def _cookie_value(self, name):
        for part in (self.headers.get("Cookie") or "").split(";"):
            k, _, v = part.strip().partition("=")
            if k == name:
                return v
        return ""

    def _set_session(self, value=None, clear=False):
        if clear:
            c = f"{auth.COOKIE_NAME}=; Max-Age=0; Path=/; HttpOnly; SameSite=Lax"
        else:
            v = value if value is not None else auth.make_session()
            c = (f"{auth.COOKIE_NAME}={v}; Max-Age={auth.SESSION_TTL}; "
                 f"Path=/; HttpOnly; SameSite=Lax")
        if not hasattr(self, "_cookies"):
            self._cookies = []
        self._cookies.append(("Set-Cookie", c))

    def _authed(self):
        ok, exp = auth.verify_session(self._cookie_value(auth.COOKIE_NAME))
        if ok and auth.needs_refresh(exp):
            self._set_session()          # 剩余不足 6 天，滑动续期
        return ok

    def _gate(self, path):
        """登录检查。返回 False 表示已经给出响应，调用方直接 return。"""
        if not auth.enabled():
            return True
        if path in ("/api/login", "/api/auth/status"):
            return True
        if path in ("/", "/index.html") or path.startswith("/api/"):
            if self._authed():
                return True
            if path in ("/", "/index.html"):
                try:
                    with open(LOGIN_FILE, "rb") as f:
                        self._send(200, f.read(), "text/html; charset=utf-8")
                except Exception as e:
                    self._send(500, f"login.html 读取失败: {e}",
                               "text/plain; charset=utf-8")
            else:
                self._json({"ok": False, "error": "未登录", "need_login": True}, 401)
            return False
        return True

    def do_GET(self):
        try:
            # 用类名限定调用：app.py 的 UnifiedHandler(web.Handler, gw.Handler)
            # 里 self._do_GET 会按 MRO 先命中本类，别指望 self. 能正确分派
            return Handler._do_GET(self)
        except Exception as e:
            return Handler._fail(self, e)

    def _do_GET(self):
        path = self.path.split("?")[0]
        if not self._gate(path):
            return
        if path in ("/", "/index.html"):
            try:
                with open(INDEX_FILE, "rb") as f:
                    return self._send(200, f.read(), "text/html; charset=utf-8")
            except Exception as e:
                return self._send(500, f"index.html 读取失败: {e}", "text/plain; charset=utf-8")
        if path == "/favicon.ico":
            return self._send(204, b"", "image/x-icon")
        if path == "/api/auth/status":
            st = auth.status()
            st["authed"] = (not st["enabled"]) or self._authed()
            return self._json({"ok": True, **st})
        if path == "/api/health":
            node = ""
            try:
                node = tr._node_bin()
            except Exception:
                node = ""
            writable, werr = data_dir_ok()
            return self._json({"ok": True, "node": bool(node),
                               "egress": tr.egress_cidr(),
                               "data_dir": DATA_DIR,
                               "data_dir_writable": writable,
                               "data_dir_error": werr})
        if path == "/api/ip":
            return self._json({"ok": True, "ip": rot.status()})
        if path == "/api/mail":
            # 临时邮箱后端状态：谁在用、哪些域名被 tokenrouter 拉黑了、谁在冷却
            try:
                return self._json({"ok": True, **tr.mailapi.status()})
            except Exception as e:
                return self._json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
        if path == "/api/accounts":
            s = acc.summary()
            s["renew"] = {"before_days": RENEW_BEFORE, "days": RENEW_DAYS,
                          "interval": RENEW_INTERVAL, "state": RENEW_STATE}
            return self._json({"ok": True, **s})
        if path == "/api/stats":
            try:
                return self._json(stats_summary())
            except Exception as e:
                return self._json({"ok": False, "error": str(e)}, 500)
        if path == "/api/openai":
            return self._json(openai_info(self))
        if path == "/api/gateway/token":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            return self._json({"ok": True, **gw.tokens_public()})
        if path == "/api/gateway/policy":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            ps = gw.policy_storage()
            return self._json({"ok": True, **gw.policy(),
                               "policy_file": ps["file"],
                               "policy_writable": ps["writable"],
                               "policy_problem": ps["reason"],
                               "policy_dir": ps.get("dir"),
                               "policy_dir_writable": ps.get("dir_writable"),
                               "policy_file_note": ps.get("note")})
        if path == "/api/gateway/requests":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            n = 100
            for kv in qs.split("&"):
                if kv.startswith("n="):
                    try:
                        n = max(1, min(500, int(kv[2:])))
                    except Exception:
                        pass
            return self._json(gw.REQLOG.summary(recent=n))
        if path == "/api/gateway/daily":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            q = urllib.parse.parse_qs(qs)
            try:
                return self._json(gw.DAILY.query(days=(q.get("days") or ["30"])[0]))
            except Exception as e:
                return self._json({"ok": False,
                                   "error": f"{type(e).__name__}: {e}"}, 500)
        if path == "/api/gateway/stats":
            # 趋势图用：直接调网关模块的 diag_stats（同一进程，不用绕 HTTP）。
            # 长窗口（>=1h）它会自动读分钟级 rollup，不受回读行数上限影响。
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            q = urllib.parse.parse_qs(qs)
            win = (q.get("window") or ["1h"])[0]
            try:
                buckets = max(1, min(60, int((q.get("buckets") or ["24"])[0])))
            except Exception:
                buckets = 24
            try:
                return self._json(gw.diag_stats(window=win, buckets=buckets))
            except Exception as e:
                return self._json({"ok": False,
                                   "error": f"{type(e).__name__}: {e}"}, 500)
        if path == "/api/keys":
            d = load_keys()
            return self._json({"ok": True, "keys": d.get("keys", [])})
        if path == "/api/export":
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            q = urllib.parse.parse_qs(qs)
            what = (q.get("what") or ["all"])[0]
            if what not in ("all", "keys", "stats", "gateway"):
                what = "all"
            secrets = (q.get("secrets") or ["1"])[0].lower() not in ("0", "false", "no", "off")
            batch = (q.get("batch") or [""])[0].strip()
            try:
                bundle = trans.build(secrets=secrets, what=what, batch=batch,
                                     **_data_paths())
            except Exception as e:
                return self._json({"ok": False, "error": str(e)}, 500)
            body = json.dumps(bundle, ensure_ascii=False, indent=1).encode("utf-8")
            tag = what if not batch else f"keys-{re.sub(r'[^0-9A-Za-z_-]', '', batch)[:24]}"
            fn = f"tokenrouter-{tag}-{time.strftime('%Y%m%d-%H%M%S')}.json"
            return self._send(200, body, "application/json; charset=utf-8",
                              headers=[("Content-Disposition",
                                        f'attachment; filename="{fn}"')])
        if path == "/api/batches":
            try:
                return self._json({"ok": True, "batches": acc.batches()})
            except Exception as e:
                return self._json({"ok": False, "error": str(e)}, 500)
        if path == "/api/task":
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            tid = ""
            for kv in qs.split("&"):
                if kv.startswith("id="):
                    tid = kv[3:]
            t = TASKS.get(tid)
            if not t:
                return self._json({"ok": False, "error": "任务不存在"}, 404)
            return self._json({"ok": True, "task": self._snap(t, consume=True)})
        if path == "/api/tasks":
            # 带 ids=a,b,c → 批量完整快照（一次请求，避免几十上百个 /api/task）
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            ids = []
            for kv in qs.split("&"):
                if kv.startswith("ids="):
                    raw_ids = urllib.parse.unquote(kv[4:])
                    ids = [x for x in raw_ids.split(",") if x]
            if ids:
                snaps = []
                for tid in ids[:MAX_BATCH]:
                    t = TASKS.get(tid)
                    if t:
                        snaps.append(self._snap(t, consume=True))
                return self._json({"ok": True, "tasks": snaps})
            out = []
            for tid in TASK_ORDER[-100:][::-1]:
                t = TASKS.get(tid) or {}
                out.append({"id": tid, "status": t.get("status"), "error": t.get("error"),
                            "result": (t.get("result") or {}).get("api_key")})
            return self._json({"ok": True, "tasks": out})
        return self._send(404, "not found", "text/plain; charset=utf-8")

    def do_POST(self):
        try:
            return Handler._do_POST(self)
        except Exception as e:
            return Handler._fail(self, e)

    def _do_POST(self):
        path = self.path.split("?")[0]
        try:
            length = int((self.headers.get("Content-Length") or "0").strip() or "0")
        except ValueError:
            self.close_connection = True      # 体没读完，留着这条连接会错位
            return self._json({"ok": False, "error": "invalid Content-Length"}, 400)
        if length < 0 or length > 64 * 1024 * 1024:
            self.close_connection = True
            return self._json({"ok": False, "error": "invalid Content-Length"}, 400)
        try:
            raw = self.rfile.read(length) if length else b"{}"
        except Exception:      # 客户端提前断开（例如页面被刷掉），不用记 traceback
            return
        try:
            body = json.loads(raw.decode("utf-8") or "{}")
        except Exception:
            body = {}
        if not self._gate(path):
            return
        if path == "/api/login":
            if auth.too_many():
                return self._json({"ok": False,
                                   "error": f"失败次数过多，{auth.left_seconds()} 秒后再试"}, 429)
            if not auth.check_password(body.get("password") or ""):
                auth.note_fail()
                return self._json({"ok": False, "error": "密码不对"}, 401)
            auth.note_ok()
            self._set_session()
            return self._json({"ok": True, "enabled": True})
        if path == "/api/auth/logout":
            self._set_session(clear=True)
            return self._json({"ok": True})
        if path == "/api/password":
            old = body.get("old")
            enabled = auth.enabled()
            ok, msg = auth.set_password(body.get("new") or "",
                                        (old or "") if enabled else None,
                                        require_old=enabled)
            if not ok:
                return self._json({"ok": False, "error": msg}, 400)
            self._set_session()
            return self._json({"ok": True, "enabled": True,
                               "updated_at": auth.updated_at()})
        if path == "/api/password/clear":
            if auth.enabled() and not auth.check_password(body.get("old") or ""):
                return self._json({"ok": False, "error": "密码不对"}, 401)
            auth.clear_password()
            self._set_session(clear=True)
            return self._json({"ok": True, "enabled": False})
        if path == "/api/register":
            try:
                count = max(1, min(MAX_BATCH, int(body.get("count") or 1)))
            except Exception:
                count = 1
            # 自定义中间延迟：批次内第 2 个账号起，随机等 [min, max] 秒
            def _num(v, dflt=0.0):
                try:
                    return max(0.0, min(3600.0, float(v)))
                except Exception:
                    return dflt

            dmin = _num(body.get("delay_min"), 0.0)
            dmax = _num(body.get("delay_max"), dmin)
            if dmax < dmin:
                dmin, dmax = dmax, dmin
            batch = f"b{int(time.time() * 1000)}"
            ids = []
            with QLOCK:
                for i in range(count):
                    tid = f"t{int(time.time() * 1000)}{len(TASKS) % 1000}"
                    gap = 0.0 if i == 0 else round(random.uniform(dmin, dmax), 1)
                    task = {
                        "id": tid,
                        "status": "queued",
                        "steps": {},
                        "logs": [],
                        "result": None,
                        "error": None,
                        "batch": batch,
                        "seq": i,
                        "gap": gap,
                        "waiting": 0,
                        "email": "",
                        "opts": {
                            "email": (body.get("email") or "").strip() if count == 1 else "",
                            "password": body.get("password") or "",
                            "permanent": bool(body.get("permanent", False)),
                            "allow_ips": body.get("allow_ips") or "",
                        },
                    }
                    TASKS[tid] = task
                    TASK_ORDER.append(tid)
                    WORK_Q.put(tid)
                    ids.append(tid)
            trim_tasks()
            return self._json({"ok": True, "task_id": ids[0], "task_ids": ids,
                               "count": count, "batch": batch, "delay": [dmin, dmax]})
        if path == "/api/stop":
            tid = (body.get("id") or "").strip()
            bid = (body.get("batch") or "").strip()
            allf = bool(body.get("all"))
            if not (tid or bid or allf):
                return self._json({"ok": False, "error": "需要 id / batch / all"}, 400)
            n = 0
            with QLOCK:
                for t in TASKS.values():
                    if t.get("status") in ("done", "error", "stopped"):
                        continue
                    if allf or (tid and t["id"] == tid) or (bid and t.get("batch") == bid):
                        t["cancel"] = True
                        n += 1
            return self._json({"ok": True, "stopped": n, "batch": bid or None,
                               "all": allf, "id": tid or None})
        if path == "/api/account/disable":
            email = (body.get("email") or "").strip()
            if not email:
                return self._json({"ok": False, "error": "需要 email"}, 400)
            on = bool(body.get("disabled", True))
            n = acc.set_disabled(email, on)
            if not n:
                return self._json({"ok": False, "error": "账号不存在"}, 404)
            for cb in ON_KEY:          # 热加载号池：关掉的 key 立刻退出池子
                try:
                    cb()
                except Exception:
                    pass
            gw = _gw()
            pool = gw.POOL.stats() if gw else {}
            return self._json({"ok": True, "email": email, "disabled": on,
                               "updated": n, "pool_keys": pool.get("keys"),
                               "pool_available": pool.get("available")})
        if path == "/api/gateway/token":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            action = (body.get("action") or "add").strip().lower()
            try:
                if action == "add":
                    gw.add_token(note=body.get("note") or "", token=body.get("token") or "",
                                 cache_ratio=body.get("cache_ratio"))
                elif action in ("ratio", "set-ratio", "cache_ratio"):
                    rec = gw.set_token_ratio((body.get("token") or "").strip(),
                                             body.get("cache_ratio", body.get("ratio")))
                    if rec is None:
                        return self._json({"ok": False, "error": "key 不存在"}, 404)
                elif action == "remove":
                    if not gw.remove_token((body.get("token") or "").strip()):
                        return self._json({"ok": False, "error": "key 不存在"}, 404)
                elif action == "clear":
                    gw.clear_tokens()
                else:
                    return self._json({"ok": False, "error": f"未知操作 {action}"}, 400)
            except ValueError as e:
                return self._json({"ok": False, "error": str(e)}, 400)
            return self._json({"ok": True, **gw.tokens_public()})
        if path == "/api/gateway/proxy":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            if body.get("test_only"):
                raw = body.get("proxy")
                if raw is not None and str(raw).strip():
                    cfg = gw.parse_proxy(str(raw).strip())
                    if cfg["kind"] == "invalid":
                        return self._json({"ok": False, "error": cfg["error"],
                                           "proxy": gw.proxy_public()}, 400)
                else:
                    cfg = gw.proxy_cfg()
                test_res = gw._diag_upstream_probe(timeout=8, cfg=cfg)
                return self._json({"ok": True, "test_only": True,
                                   "proxy": gw.proxy_public(), "test": test_res})
            if "proxy" not in body:
                return self._json({"ok": False,
                                   "error": "缺少 proxy 字段；空字符串表示直连"}, 400)
            try:
                ok, info = gw.set_proxy(str(body.get("proxy") or ""))
            except Exception as e:
                return self._json({"ok": False, "error": f"{type(e).__name__}: {e}"}, 500)
            if not ok:
                return self._json(info, 400)
            if body.get("test"):
                info["test"] = gw._diag_upstream_probe(timeout=8)
            # 出口换了，模型探测结果也可能变
            MODELS_CACHE.update({"at": 0.0})
            return self._json(info)
        if path == "/api/gateway/upstream":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            action = str(body.get("action") or "").strip().lower()
            if action == "test" or body.get("test_only"):
                ok, info = gw.probe_upstreams(apply_best=bool(body.get("apply", True)))
                MODELS_CACHE.update({"at": 0.0})
                return self._json(info, 200 if ok else 409)
            has_cfg = any(k in body for k in ("urls", "mode", "manual_url", "interval", "probe_model"))
            if has_cfg:
                ok, info = gw.save_upstream_config(
                    urls=body.get("urls") if "urls" in body else None,
                    mode=body.get("mode") if "mode" in body else None,
                    manual_url=body.get("manual_url") if "manual_url" in body else None,
                    interval=body.get("interval") if "interval" in body else None,
                    probe_model=body.get("probe_model") if "probe_model" in body else None,
                )
                if not ok:
                    return self._json(info, 400)
                if body.get("test"):
                    tok, tinfo = gw.probe_upstreams(apply_best=True)
                    if tok:
                        info = tinfo
                    else:
                        info["test_error"] = tinfo.get("error")
                MODELS_CACHE.update({"at": 0.0})
                return self._json(info)
            if body.get("test"):
                ok, info = gw.probe_upstreams(apply_best=True)
                MODELS_CACHE.update({"at": 0.0})
                return self._json(info, 200 if ok else 409)
            return self._json({"ok": True, "upstream": gw.upstream_public()})
        if path == "/api/gateway/test-key":
            # 手动测试对外 key 或号池 key：先取一个可用模型，再发 chat/completions（内容 "hi"）
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            kind = (body.get("kind") or "token").strip().lower()  # "token" | "pool"
            target_key = (body.get("key") or body.get("token") or "").strip()
            model = (body.get("model") or "").strip()
            t0 = time.time()
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            if kind == "pool":
                # 直接用指定的号池 key 打上游，避免影响其他 key 或误判池子调度
                hit = None
                for s in gw.POOL.states:
                    if target_key and target_key in (s.key, s.masked):
                        hit = s
                        break
                if hit is None:
                    return self._json({"ok": False, "error": "号池中未找到该 key"}, 404)
                parsed = urllib.parse.urlsplit(gw.current_upstream())
                host = parsed.hostname
                port = parsed.port or (443 if parsed.scheme == "https" else 80)
                prefix = parsed.path.rstrip("/")
                conn = None
                try:
                    if not model:
                        conn = gw.make_conn(parsed.scheme, host, port, timeout=15)
                        conn.request("GET", prefix + "/v1/models",
                                     headers={"Authorization": f"Bearer {hit.key}",
                                              "Accept": "application/json"})
                        mr = conn.getresponse()
                        mraw = mr.read()
                        conn.close()
                        conn = None
                        if mr.status != 200:
                            msg = gw.err_message(mraw) or f"HTTP {mr.status}"
                            return self._json({"ok": False, "status": mr.status, "model": "",
                                               "ms": int((time.time() - t0) * 1000),
                                               "error": msg})
                        md = json.loads(mraw.decode("utf-8", "replace") or "{}")
                        items = [m.get("id") for m in (md.get("data") or [])
                                 if isinstance(m, dict) and m.get("id")]
                        pol = gw.policy()
                        if pol.get("free_only"):
                            pats = pol.get("pattern") or ["free"]
                            free_items = [x for x in items if any(p in x.lower() for p in pats)]
                            model = free_items[0] if free_items else (items[0] if items else "")
                        else:
                            model = items[0] if items else ""
                    if not model:
                        return self._json({"ok": False, "status": 0, "model": "",
                                           "ms": int((time.time() - t0) * 1000),
                                           "error": "未找到可用模型"})
                    payload = json.dumps({
                        "model": model,
                        "messages": [{"role": "user", "content": "hi"}],
                        "max_tokens": 16,
                    }).encode("utf-8")
                    conn = gw.make_conn(parsed.scheme, host, port, timeout=30)
                    conn.request("POST", prefix + "/v1/chat/completions", body=payload,
                                 headers={"Authorization": f"Bearer {hit.key}",
                                          "Content-Type": "application/json",
                                          "Accept": "application/json"})
                    cr = conn.getresponse()
                    craw = cr.read()
                    ms = int((time.time() - t0) * 1000)
                    if cr.status == 200:
                        cd = json.loads(craw.decode("utf-8", "replace") or "{}")
                        reply = ""
                        ch = cd.get("choices") or []
                        if ch and isinstance(ch[0], dict):
                            msg = ch[0].get("message") or {}
                            reply = str(msg.get("content") or msg.get("reasoning_content") or "").strip()[:120]
                        return self._json({"ok": True, "status": 200, "model": model,
                                           "ms": ms, "reply": reply})
                    msg = gw.err_message(craw) or f"HTTP {cr.status}"
                    return self._json({"ok": False, "status": cr.status, "model": model,
                                       "ms": ms, "error": msg})
                except Exception as e:
                    return self._json({"ok": False, "status": 0, "model": model,
                                       "ms": int((time.time() - t0) * 1000),
                                       "error": f"{type(e).__name__}: {e}"})
                finally:
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass
            # kind == "token": 走本机回环 /v1/chat/completions，完整验证对外 key + 网关链路
            base = _loopback_base(self)
            tok = target_key
            if not tok and getattr(gw, "TOKENS", None):
                tok = gw.TOKENS[0].get("token") or ""
            hdrs = {"Content-Type": "application/json"}
            if tok:
                hdrs["Authorization"] = f"Bearer {tok}"
            try:
                if not model:
                    mr = urllib.request.Request(base + "/v1/models", headers=hdrs)
                    with opener.open(mr, timeout=15) as r:
                        md = json.loads(r.read().decode("utf-8", "replace") or "{}")
                    items = [m.get("id") for m in (md.get("data") or [])
                             if isinstance(m, dict) and m.get("id")]
                    model = items[0] if items else ""
                if not model:
                    return self._json({"ok": False, "status": 0, "model": "",
                                       "ms": int((time.time() - t0) * 1000),
                                       "error": "未获取到可用模型"})
                payload = json.dumps({
                    "model": model,
                    "messages": [{"role": "user", "content": "hi"}],
                    "max_tokens": 16,
                }).encode("utf-8")
                req = urllib.request.Request(base + "/v1/chat/completions",
                                             data=payload, method="POST", headers=hdrs)
                with opener.open(req, timeout=30) as r:
                    raw = r.read()
                    cd = json.loads(raw.decode("utf-8", "replace") or "{}")
                ms = int((time.time() - t0) * 1000)
                reply = ""
                ch = cd.get("choices") or []
                if ch and isinstance(ch[0], dict):
                    msg = ch[0].get("message") or {}
                    reply = str(msg.get("content") or msg.get("reasoning_content") or "").strip()[:120]
                return self._json({"ok": True, "status": 200, "model": model,
                                   "ms": ms, "reply": reply})
            except urllib.error.HTTPError as e:
                raw = e.read()
                msg = gw.err_message(raw) or f"HTTP {e.code}"
                return self._json({"ok": False, "status": e.code, "model": model,
                                   "ms": int((time.time() - t0) * 1000), "error": msg})
            except Exception as e:
                return self._json({"ok": False, "status": 0, "model": model,
                                   "ms": int((time.time() - t0) * 1000),
                                   "error": f"{type(e).__name__}: {e}"})
        if path == "/api/gateway/revive":
            # 死号放回：出口 IP 换了之后，页面上一键把被拉黑的 key 重新放回池子
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            target = (body.get("key") or "").strip()
            hit = None
            if target:
                for s in gw.POOL.states:
                    if target in (s.key, s.masked):
                        hit = s
                        break
                if hit is None:
                    return self._json({"ok": False, "error": "key 不存在"}, 404)
            targets = [hit] if hit else gw.POOL.states
            n = sum(1 for s in targets if s.dead or s.dead_hits)
            for s in targets:
                gw.POOL.revive(s)
            gw.POOL._save_state()
            return self._json({"ok": True, "revived": n,
                               "dead_keys": gw.POOL.stats().get("dead", 0)})
        if path == "/api/gateway/policy":
            gw = _gw()
            if not gw:
                return self._json({"ok": False, "error": "网关未加载"}, 500)
            fo = body.get("free_only")
            eh_en = body.get("early_heartbeat_enabled")
            tc_en = body.get("ttft_clamp_enabled")
            try:
                # 缓存口径固定「按上游命中缩放」，这里只传默认比例；
                # 每条对外 key 的比例走 /api/gateway/token 的 ratio 动作。
                p = gw.save_policy(free_only=(None if fo is None else bool(fo)),
                                   pattern=body.get("pattern"),
                                   cache_ratio=body.get("cache_ratio"),
                                   early_heartbeat_enabled=(None if eh_en is None else bool(eh_en)),
                                   early_heartbeat_min=body.get("early_heartbeat_min"),
                                   early_heartbeat_max=body.get("early_heartbeat_max"),
                                   ttft_clamp_enabled=(None if tc_en is None else bool(tc_en)),
                                   ttft_clamp_min=body.get("ttft_clamp_min"),
                                   ttft_clamp_max=body.get("ttft_clamp_max"))
            except ValueError as e:
                return self._json({"ok": False, "error": str(e)}, 400)
            except gw.PolicyWriteError as e:
                # 磁盘写不进去（目录不存在 / 只读挂载 / 权限）时必须报错，
                # 不能像以前那样 200 + ok:true 把旧值当成功返回。
                return self._json({"ok": False, "error": str(e),
                                   "policy_file": gw.POLICY_FILE,
                                   "policy": e.applied}, 500)
            MODELS_CACHE.update({"at": 0.0})      # 策略变了，模型数要重新探
            ps = gw.policy_storage()
            return self._json({"ok": True, **p,
                               "policy_file": ps["file"],
                               "policy_writable": ps["writable"],
                               "policy_problem": ps["reason"],
                               "policy_dir": ps.get("dir"),
                               "policy_dir_writable": ps.get("dir_writable"),
                               "policy_file_note": ps.get("note")})
        if path == "/api/renew":
            before = body.get("before", RENEW_BEFORE)
            days = body.get("days", RENEW_DAYS)
            dry = bool(body.get("dry"))
            with RENEW_LOCK:
                if RENEW_STATE["running"]:
                    return self._json({"ok": True, "started": False, "reason": "已在运行"})
                RENEW_STATE["running"] = True

            def run():
                try:
                    renew_once(before, days, dry)
                finally:
                    with RENEW_LOCK:
                        RENEW_STATE["running"] = False

            threading.Thread(target=run, daemon=True).start()
            return self._json({"ok": True, "started": True, "before": before, "days": days})
        if path == "/api/capture-ck":
            def run_ck():
                try:
                    done, failed = acc.capture_ck(log=lambda m: print(m, flush=True))
                    print(f"[ck] 补 {done} 个 · 失败 {len(failed)}", flush=True)
                except Exception as e:
                    print(f"[ck] 出错: {e}", flush=True)

            threading.Thread(target=run_ck, daemon=True).start()
            return self._json({"ok": True, "started": True})
        if path == "/api/import":
            bundle = body.get("bundle") if isinstance(body.get("bundle"), dict) else body
            mode = str(body.get("mode") or "merge").lower()
            if mode not in ("append", "merge", "replace"):
                mode = "merge"
            # 额外增加 = append；去重是独立开关，可以和任何模式叠加
            dedupe = bool(body.get("dedupe"))
            what = str(body.get("what") or "all")
            if what not in ("all", "keys", "stats", "gateway"):
                what = "all"
            if not isinstance(bundle, dict) or not (
                    isinstance(bundle.get("keys"), list)
                    or isinstance(bundle.get("stats"), dict)
                    or isinstance(bundle.get("gateway"), dict)):
                return self._json({"ok": False,
                                   "error": "文件里没有可导入的 keys / stats / gateway"},
                                  400)
            preview = trans.summary(bundle)
            preview["mode"] = mode
            preview["dedupe"] = dedupe
            if body.get("dry_run"):
                return self._json({"ok": True, "preview": preview})
            try:
                lock = getattr(acc, "KEYS_LOCK", None)
                if lock is not None:
                    lock.acquire()
                try:
                    with STATS_LOCK:
                        res = trans.apply(bundle, mode=mode, what=what, dedupe=dedupe,
                                          **_data_paths())
                finally:
                    if lock is not None:
                        lock.release()
            except Exception as e:
                return self._json({"ok": False, "error": str(e)}, 400)
            _after_import()
            return self._json({"ok": True, **res})
        if path == "/api/dedupe":
            # 对本地整表去重（按 email，没有 email 退回 api_key）
            try:
                # 整表重写：必须和注册线程互斥，否则会把这段时间新注册的 key 抹掉
                lock = getattr(acc, "KEYS_LOCK", None)
                if lock is not None:
                    lock.acquire()
                try:
                    d = load_keys()
                    before = len(d.get("keys") or [])
                    d["keys"] = trans.dedupe_keys(d.get("keys"))
                    save_keys(d)
                finally:
                    if lock is not None:
                        lock.release()
                tok = None
                gw = _gw()
                tf = getattr(gw, "TOKENS_FILE", None) if gw else None
                if tf:
                    t = trans._read_json(tf, {}) or {}
                    items = t.get("tokens") if isinstance(t, dict) else t
                    if isinstance(items, list):
                        merged, st = trans.merge_tokens({"tokens": []}, items)
                        newt = ({**t, "tokens": merged["tokens"]}
                                if isinstance(t, dict) else merged)
                        trans._write_json(tf, newt)
                        tok = st
                _after_import()
                return self._json({"ok": True,
                                   "keys": {"before": before,
                                            "after": len(d["keys"]),
                                            "removed": before - len(d["keys"])},
                                   "tokens": tok})
            except Exception as e:
                return self._json({"ok": False,
                                   "error": f"{type(e).__name__}: {e}"}, 500)
        return self._json({"ok": False, "error": "unknown endpoint"}, 404)


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8787
    host = os.environ.get("HOST", "127.0.0.1")
    threading.Thread(target=worker, daemon=True).start()
    srv = ThreadingHTTPServer((host, port), Handler)
    print(f"[*] TokenRouter 注册平台: http://{host}:{port}", flush=True)
    print(f"[*] 出口网段: {tr.egress_cidr() or '-'}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n[*] 已停止", flush=True)


if __name__ == "__main__":
    main()
