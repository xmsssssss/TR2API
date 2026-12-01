#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""账号存储 + 会话复用 + 自动续 key。

存储分层（都在 keys.json 里）
  keys[]      当前在用的 key（号池只读这个）
  history[]   已被替换掉的旧 key，留档
  每条记录带 ck：{jwt, user_id, cookies, saved_at} —— 控制台会话，JWT 约 7 天有效

续期逻辑
  key 30 天到期前 N 天，用 ck 免验证码登录 → 新建一把 30 天 key（全放行）
  → 新记录进 keys[]，旧记录挪进 history[] 并标记 superseded

ck 失效时的两条兜底（按顺序试）
  1. 密码登录：builderLogin(account,password,deviceId,"PASSWORD")。deviceId 首次要过一次
     邮箱验证码，之后同一个 deviceId 只凭密码就够 —— 所以 deviceId 存在记录的 device_id 字段里，
     跟账号一起导出/导入，丢了就得再收一次邮箱码。见 tr_login.py
  2. 纯邮箱验证码登录：EMAIL_CODE，只要邮箱能读信就行（不依赖密码）
"""
import base64
import importlib.util
import json
import os
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# tr_login 里是按名字 import tokenrouter_register 的，必须让同目录在 sys.path 上
if HERE not in sys.path:
    sys.path.insert(0, HERE)
# DATA_DIR 让容器里能把数据单独挂一个卷（代码只读，数据可写）
DATA_DIR = os.environ.get("DATA_DIR") or HERE
KEYS_FILE = os.environ.get("KEYS_FILE") or os.path.join(DATA_DIR, "keys.json")

spec = importlib.util.spec_from_file_location("tr", os.path.join(HERE, "tokenrouter_register.py"))
tr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tr)

spec_l = importlib.util.spec_from_file_location("tr_login", os.path.join(HERE, "tr_login.py"))
tr_login = importlib.util.module_from_spec(spec_l)
spec_l.loader.exec_module(tr_login)

spec_r = importlib.util.spec_from_file_location("rot", os.path.join(HERE, "tr_rotate.py"))
rot = importlib.util.module_from_spec(spec_r)
spec_r.loader.exec_module(rot)

DEFAULT_DAYS = 30
# ck（控制台会话）的 JWT 只有 7 天，过了就必须重新过邮箱验证码。
# 而 temp-mail 免费版邮件只存 1 天 —— 所以「等 key 快到期再续」根本等不到 ck。
# 正确做法：把续期周期压到 ck 寿命以内，每 6 天用 ck 换一把新的 30 天 key。
DEFAULT_BEFORE = 6
DAY = 86400


# ------------------------------------------------------------------ 存储
# keys.json 的「读 → 改 → 写」必须成串。
#   注册线程在不停往 keys.json 里加新 key，而 webui 的关闭账号 / 整表去重、
#   续期循环、补 ck 都会「读一份 → 改 → 整个写回」。save_all 的原子替换只保证
#   文件不写坏，管不住 lost update：后写的那一方会拿旧快照把中间新增的 key 抹掉。
# 实测两个线程各写 60 条，最后只剩 60 条。
KEYS_LOCK = threading.RLock()


class _KeysTxn:
    """with keys_txn() as d: 改 d —— 出块时在锁内整体写回。"""

    def __enter__(self):
        KEYS_LOCK.acquire()
        self.d = load_all()
        return self.d

    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                save_all(self.d)
        finally:
            KEYS_LOCK.release()
        return False


def keys_txn():
    return _KeysTxn()


def load_all():
    with KEYS_LOCK:
        try:
            with open(KEYS_FILE, encoding="utf-8") as f:
                d = json.load(f)
        except Exception:
            d = {}
    if not isinstance(d.get("keys"), list):
        d["keys"] = []
    if not isinstance(d.get("history"), list):
        d["history"] = []
    return d


def save_all(d):
    # tmp 名带上 pid + 线程 id：以前所有写入者共用一个 keys.json.tmp，
    # Windows 上两个线程同时 replace 会直接 PermissionError（WinError 32），
    # 那次保存就整个失败了。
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


def _same_rec(a, b):
    ta, tb = a.get("token_id"), b.get("token_id")
    if ta and tb:
        return str(ta) == str(tb)
    return (a.get("email") or "").lower() == (b.get("email") or "").lower()


def commit_rec(rec):
    """把「单条记录 rec 的改动」合并回文件：锁内重新读，只换掉那一行。

    长循环（续期 / 补 ck）的 d 是循环开头加载的快照，跑一遍几十分钟；
    期间注册线程会往 keys.json 追加新 key。直接 save_all(那份旧快照) 会把
    这期间新增的 key 全部抹掉，所以每次落地都重新读一遍，只改自己这条。
    """
    with KEYS_LOCK:
        d = load_all()
        for i, r in enumerate(d["keys"]):
            if _same_rec(r, rec):
                d["keys"][i] = rec
                save_all(d)
                return True
        return False


def commit_renew(old_rec, new_rec):
    """续期落地：旧记录挪进 history，新记录进 keys。锁内重读，不覆盖别人的新增。"""
    with KEYS_LOCK:
        d = load_all()
        d["keys"] = [r for r in d["keys"] if not _same_rec(r, old_rec)]
        old_rec["superseded"] = True
        old_rec["superseded_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
        old_rec["replaced_by"] = new_rec["token_id"]
        d["history"].insert(0, old_rec)
        d["keys"].append(new_rec)
        save_all(d)


def remove_rec(rec):
    with KEYS_LOCK:
        d = load_all()
        before = len(d["keys"])
        d["keys"] = [r for r in d["keys"] if not _same_rec(r, rec)]
        if len(d["keys"]) != before:
            save_all(d)


# ------------------------------------------------------------------ 关闭 / 启用
def is_disabled(rec):
    return bool((rec or {}).get("disabled"))


def set_disabled(email, on=True):
    """关闭或启用一个账号。关闭后：不参与续期扫描、不进网关号池、不进"待续期"统计。
    记录本身留在 keys.json 里（key 也留着），随时可以再启用。返回命中的条数。"""
    hit = 0
    # 锁内读-改-写：这个操作要重写整份 9MB 的 keys.json，如果和注册线程
    # 刚追加的新 key 撞上，会把那些新 key 一起覆盖掉。
    with keys_txn() as d:
        for rec in d["keys"]:
            if (rec.get("email") or "").lower() == (email or "").lower():
                if on:
                    rec["disabled"] = True
                    rec["disabled_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
                else:
                    rec.pop("disabled", None)
                    rec.pop("disabled_at", None)
                hit += 1
    return hit


def disabled_emails():
    return {(r.get("email") or "").lower() for r in load_all()["keys"] if is_disabled(r)}


# ------------------------------------------------------------------ 时间
def expires_at(rec):
    """记录的到期时间戳。expired_time=-1 视为永久，返回 0。"""
    for k in ("expires_at", "expired_time"):
        v = rec.get(k)
        if isinstance(v, int):
            return 0 if v == -1 else v
    return 0


def days_left(rec):
    e = expires_at(rec)
    if e == 0:
        return None          # 永久
    return (e - time.time()) / DAY


def ck_exp(rec):
    """ck 里 JWT 的过期时间戳（0 = 没有 ck）。"""
    try:
        p = (rec.get("ck") or {}).get("jwt")
        if not p:
            return 0
        body = p.split(".")[1]
        body += "=" * (-len(body) % 4)
        return int(json.loads(base64.urlsafe_b64decode(body)).get("exp") or 0)
    except Exception:
        return 0


def ck_days_left(rec):
    e = ck_exp(rec)
    return None if not e else (e - time.time()) / DAY


def is_due(rec, before_days=DEFAULT_BEFORE):
    """key 剩余天数 或 ck 剩余天数 任一低于阈值就该续（ck 先死，所以通常由 ck 触发）。"""
    if is_disabled(rec):
        return False
    lefts = [x for x in (days_left(rec), ck_days_left(rec)) if x is not None]
    if not lefts:
        return False
    return min(lefts) <= before_days


# ------------------------------------------------------------------ 会话
def _ck_valid(rec):
    ck = rec.get("ck") or {}
    return bool(ck.get("jwt")) and tr.Console.ck_alive(ck)


def login_by_code(email, log=print):
    """邮箱验证码登录（ck 失效时的兜底）。"""
    seen = {m.get("id") for m in tr.mailbox_messages(email)}
    r = tr.send_email_code(email, "LOGIN")
    if not (r.get("data") or {}).get("mutationSendEmailVerificationCode"):
        msg = ((r.get("errors") or [{}])[0].get("message") or str(r))[:160]
        raise RuntimeError(f"发码失败：{msg}")
    log(f"    已发登录验证码到 {email}，等邮件…")
    code, _ = tr.wait_code(email, seen, timeout=180)
    if not code:
        raise RuntimeError("180s 内没收到验证码（邮箱可能已被回收）")
    lr = tr.gql('mutation($a:String,$v:String){builderLogin(loginMethod:EMAIL_CODE,account:$a,'
                'verificationCode:$v){result status data}}', {"a": email, "v": code})
    d = ((lr.get("data") or {}).get("builderLogin") or {}).get("data") or {}
    if not d.get("token"):
        msg = ((lr.get("errors") or [{}])[0].get("message") or str(lr))[:160]
        raise RuntimeError(f"登录失败：{msg}")
    con = tr.Console()
    auth, sess = con.login(d["token"], d.get("userId") or "")
    return con, auth, sess, d["token"]


def session_for(rec, log=print):
    """拿一个可用的控制台会话。

    顺序：ck 复用 → 密码登录（deviceId 已受信就免验证码） → 纯邮箱验证码登录。
    成功都会把新 ck（和 device_id）写回 rec。
    """
    if _ck_valid(rec):
        try:
            con = tr.Console()
            auth = con.load_ck(rec["ck"])
            st, lst = con.call("GET", f"{tr.BACKEND}/api/token/?p=1&size=100", auth=auth)
            if lst.get("success"):
                log("    用 ck 复用会话成功")
                return con, auth
            log(f"    ck 失效（{lst.get('message') or st}），改走密码登录")
        except Exception as e:
            log(f"    ck 复用异常（{e}），改走密码登录")

    # 1) 密码登录：deviceId 受过信就只凭密码，不用邮箱
    if rec.get("password"):
        try:
            _ck, con, auth = tr_login.refresh_ck(rec, log=log)
            log(f"    密码登录成功，已刷新 ck（deviceId={str(rec.get('device_id'))[:8]}…）")
            return con, auth
        except tr_login.LoginThrottled:
            # 限流跟这个号没关系，换号也一样登不进；交给上层换出口重来。
            raise
        except Exception as e:
            log(f"    密码登录不行（{str(e)[:120]}），改走纯邮箱验证码")

    # 2) 纯邮箱验证码
    con, auth, sess, jwt = login_by_code(rec["email"], log=log)
    rec["ck"] = con.dump_ck(jwt, sess["id"])
    if not rec.get("device_id"):
        rec["device_id"] = tr_login.device_id(rec["email"])
    log(f"    验证码登录成功，已刷新 ck（控制台 id={sess['id']}）")
    return con, auth


# ------------------------------------------------------------------ 续期
def renew_one(rec, days=DEFAULT_DAYS, log=print, label=None, delete_old=True):
    """给这个账号新建一把 key，返回新记录。旧 key 可选删除（避免 token 堆积）。"""
    log(f"  账号 {rec['email']}")
    con, auth = session_for(rec, log=log)
    k = con.create_key(auth, permanent=False, days=days,
                       name=f"auto-{time.strftime('%Y%m%d-%H%M')}")
    ok, n = tr.verify_key(k["key"])
    log(f"    新 key token#{k['id']} 到期 {time.strftime('%Y-%m-%d', time.localtime(k['_expired_time']))}"
        f" · /v1/models {'OK ' + str(n) if ok else 'FAIL'}")
    if delete_old and rec.get("token_id"):
        try:
            dok, dr = con.delete_key(auth, rec["token_id"])
            log(f"    旧 key token#{rec['token_id']} {'已删除' if dok else '删除失败（留着等它自己过期）'}")
        except Exception as e:
            log(f"    旧 key 删除异常：{e}")
    new = {
        "label": label or rec.get("label") or "webui",
        "email": rec["email"],
        "password": rec.get("password") or "Tr0ub4dor&3xyz",
        # 续期不改变「这个号是哪一批注册的」——批次跟着账号走，否则按批次导出会漏掉续过的号
        "batch": rec.get("batch") or "",
        "token_id": k["id"],
        "api_key": k["key"],
        "expired_time": k["_expired_time"],
        "expires_at": k["_expired_time"],
        "permanent": False,
        "allow_ips": k.get("_allow_ips") or "",
        "verified": ok,
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "registered_at": rec.get("registered_at") or rec.get("created_at"),
        "renewals": int(rec.get("renewals") or 0) + 1,
        "ck": rec.get("ck"),
        # deviceId 跟着账号走：留着它下次续期就只要密码，不重新收邮箱验证码
        "device_id": rec.get("device_id") or tr_login.device_id(rec["email"]),
        "renewed_from": rec.get("token_id"),
    }
    return new


def renew_due(before_days=DEFAULT_BEFORE, days=DEFAULT_DAYS, log=print, dry=False):
    """扫一遍，把快到期的账号续上。返回 (续了几个, 失败列表)。"""
    d = load_all()
    renewed, failed = 0, []
    for rec in list(d["keys"]):
        if is_disabled(rec):
            log(f"[-] {rec['email']} 已关闭，跳过续期")
            continue
        if not is_due(rec, before_days):
            continue
        kl, cl = days_left(rec), ck_days_left(rec)
        ktxt = "永久" if kl is None else f"{kl:.1f} 天"
        ctxt = "无" if cl is None else f"{cl:.1f} 天"
        log(f"[*] {rec['email']} key 剩 {ktxt} / ck 剩 {ctxt}，开始续期")
        if dry:
            log("    （dry-run，不实际创建）")
            continue
        seg = None
        try:
            ip, seg, _ = rot.ensure_clean(log=log)
            log(f"    出口 {ip or '?'}")
            new = renew_one(rec, days=days, log=log)
            # 不用 save_all(d)：d 是循环开头那份快照，跑一次要几十分钟，
            # 拿它整个写回会把期间注册线程新增的 key 全抹掉。
            commit_renew(rec, new)
            renewed += 1
        except tr_login.LoginThrottled as e:
            # 限流是出口的锅，不是账号的锅：记一笔就换节点，别把号标成失败，
            # 更不要继续拿同一个 IP 去撞下一个号（越撞锁越久）。
            log(f"    [!] {e}")
            log("    换出口后重试剩余账号")
            failed.append({"email": rec["email"], "error": str(e), "throttled": True})
            try:
                rot.rotate(log=log)
            except Exception as re:
                log(f"    换出口也失败了：{re}")
            time.sleep(8)
            continue
        except Exception as e:
            msg = str(e)
            log(f"    [x] 续期失败：{msg}")
            # seg 只有在 ensure_clean 成功之后才有值，以前这里直接引用会抛
            # UnboundLocalError，把真实原因（限流/超时/密码错）整个盖掉。
            if seg and rot.is_throttle_error(msg):
                rot.mark_throttled(seg, msg)
                rot.rotate(log=log)
            failed.append({"email": rec["email"], "error": msg})
        time.sleep(1.5)
    return renewed, failed


def capture_ck(log=print):
    """给还没有 ck 的账号补一份会话（趁邮箱还活着）。"""
    d = load_all()
    done, failed = 0, []
    for rec in d["keys"]:
        if is_disabled(rec):
            continue
        if _ck_valid(rec):
            continue
        log(f"[*] 补 ck: {rec['email']}")
        seg = None
        try:
            rot.ensure_clean(log=log)
            con, auth = session_for(rec, log=log)
            # 只落地这一条，不写整份快照（原因同 renew_due 里的 commit_renew）
            if commit_rec(rec):
                done += 1
        except tr_login.LoginThrottled as e:
            log(f"    [!] {e} · 换出口")
            failed.append({"email": rec["email"], "error": str(e), "throttled": True})
            try:
                rot.rotate(log=log)
            except Exception as re:
                log(f"    换出口也失败了：{re}")
            time.sleep(8)
            continue
        except Exception as e:
            log(f"    [x] {e}")
            failed.append({"email": rec["email"], "error": str(e)})
        time.sleep(1.5)
    return done, failed


def summary():
    d = load_all()
    out = []
    for rec in d["keys"]:
        left = days_left(rec)
        ckleft = ck_days_left(rec)
        out.append({
            "email": rec["email"],
            "label": rec.get("label"),
            "batch": rec.get("batch") or "",
            "token_id": rec.get("token_id"),
            "created_at": rec.get("created_at"),
            "key_mask": (rec.get("api_key") or "")[:6] + "…" + (rec.get("api_key") or "")[-4:],
            "expires_at": expires_at(rec),
            "days_left": None if left is None else round(left, 2),
            "ck_days_left": None if ckleft is None else round(ckleft, 2),
            "has_ck": _ck_valid(rec),
            "ck_saved_at": (rec.get("ck") or {}).get("saved_at"),
            "due": is_due(rec),
            "disabled": is_disabled(rec),
            "disabled_at": rec.get("disabled_at"),
        })
    return {"keys": out, "history": len(d.get("history") or []),
            "disabled": sum(1 for k in out if k["disabled"]),
            "before_days": DEFAULT_BEFORE, "days": DEFAULT_DAYS}


# ------------------------------------------------------------------ 注册批次
STATS_FILE = os.environ.get("STATS_FILE") or os.path.join(DATA_DIR, "stats.json")


def _attempt_map():
    """email → 首次成功注册的尝试记录 {batch, at}。

    批次号和时间线只有 stats.json 里有；keys.json 靠这个补 ——
    续期会重写 created_at，所以「注册时间」必须单独存 registered_at。
    """
    try:
        with open(STATS_FILE, encoding="utf-8") as f:
            st = json.load(f)
    except Exception:
        return {}
    out = {}
    for a in st.get("attempts") or []:
        if not a.get("ok"):
            continue
        e = (a.get("email") or "").strip().lower()
        if not e or e in out:
            continue
        out[e] = {"batch": a.get("batch") or "",
                  "at": (a.get("at") or "").replace(" ", "T")}
    return out


def _batch_map():
    """email → batch。批次号只在 stats.json 的尝试记录里，keys.json 靠这个补。"""
    return {e: v["batch"] for e, v in _attempt_map().items() if v.get("batch")}


def _merge_backfill(updated):
    """backfill 落地：锁内重读当前文件，按 email 只合并补出来的那几个字段。

    不直接 save_all(updated)：那份是扫描开始时的快照，整份写回会盖掉
    扫描期间注册线程追加的新 key。
    """
    patch = {}
    for r in updated.get("keys") or []:
        e = (r.get("email") or "").strip().lower()
        if not e:
            continue
        fields = {k: r[k] for k in ("batch", "registered_at", "renewals") if k in r}
        if fields:
            patch[e] = fields
    if not patch:
        return
    with KEYS_LOCK:
        d = load_all()
        for r in d["keys"]:
            e = (r.get("email") or "").strip().lower()
            if e in patch:
                r.update(patch[e])
        save_all(d)


def backfill_batch(dry=False):
    """给老记录补 batch / registered_at / renewals。

    优先按 email 从 stats.json 的尝试记录里找；找不到的按 created_at 归到
    `d<YYYYMMDD>` 这种按天批次，至少能按日期导出。
    返回各项计数。
    """
    d = load_all()
    amap = _attempt_map()
    n_batch = n_date = n_time = n_ren = n_skip = 0
    for rec in d["keys"]:
        e = (rec.get("email") or "").strip().lower()
        hit = amap.get(e) or {}
        if not rec.get("batch"):
            b = hit.get("batch")
            if b:
                rec["batch"] = b
                n_batch += 1
            else:
                day = (rec.get("created_at") or "")[:10].replace("-", "")
                if day:
                    rec["batch"] = f"d{day}"
                    n_date += 1
        else:
            n_skip += 1
        if not rec.get("registered_at") and hit.get("at"):
            rec["registered_at"] = hit["at"]
            n_time += 1
        if rec.get("renewed_from") and not rec.get("renewals"):
            rec["renewals"] = 1
            n_ren += 1
    if not dry:
        _merge_backfill(d)
    return {"batch_by_stats": n_batch, "batch_by_date": n_date,
            "registered_at": n_time, "renewals": n_ren,
            "already_tagged": n_skip, "dry": dry}


def batches():
    """按批次聚合，给导出用。"""
    d = load_all()
    m = _batch_map()
    out = {}
    for rec in d["keys"]:
        b = rec.get("batch") or m.get((rec.get("email") or "").lower()) or "(未标记)"
        it = out.setdefault(b, {"batch": b, "count": 0, "disabled": 0, "renewed": 0,
                                "first_at": None, "last_at": None})
        it["count"] += 1
        if is_disabled(rec):
            it["disabled"] += 1
        if int(rec.get("renewals") or 0) > 0:
            it["renewed"] += 1
        # first_at 用「注册时间」，续期不会把批次的时间线拉乱
        first = rec.get("registered_at") or rec.get("created_at") or ""
        ts = rec.get("created_at") or ""
        if first and (not it["first_at"] or first < it["first_at"]):
            it["first_at"] = first
        if ts and (not it["last_at"] or ts > it["last_at"]):
            it["last_at"] = ts
    rows = sorted(out.values(), key=lambda x: (x["first_at"] or "", x["batch"]), reverse=True)
    return rows


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "status":
        print(json.dumps(summary(), ensure_ascii=False, indent=2))
    elif cmd == "capture":
        print(capture_ck())
    elif cmd == "renew":
        print(renew_due())
    elif cmd == "backfill-batch":
        print(json.dumps(backfill_batch(dry="--dry" in sys.argv), ensure_ascii=False, indent=2))
    elif cmd == "batches":
        print(json.dumps(batches(), ensure_ascii=False, indent=2))
    else:
        print(__doc__)
