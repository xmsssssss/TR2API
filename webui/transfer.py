#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""账号 / key / 统计 / 网关配置的导入导出。

导出是一份自包含 JSON（`format=tokenrouter-export`），导入按 email 去重合并
（没有 email 时退回 api_key）。合并只覆盖导入包里出现的字段，本地独有的
`disabled` / `disabled_at` 会保留 —— 否则一次导入就把关掉的号重新放回号池。

脱敏导出（secrets=False）会删掉 api_key / password / ck / token 这些字段并记进
`_redacted`。这种包再导入时只补元信息，不会把已有的 key 抹掉。

用法:
  from transfer import build, apply
  bundle = build(KEYS_FILE, STATS_FILE, TOKENS_FILE, POLICY_FILE)
  stat   = apply(bundle, KEYS_FILE, STATS_FILE, TOKENS_FILE, POLICY_FILE)
"""
import json
import os
import threading
import time

FORMAT = "tokenrouter-export"
VERSION = 1
SECRET_FIELDS = ("api_key", "password", "ck", "token", "access_token", "refresh_token")


def _read_json(path, default=None):
    if not path:
        return default
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _write_json(path, obj):
    """先写临时文件再 rename，导入中途崩掉不会留下半个 keys.json。"""
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except Exception:
                pass


def _key_identity(r):
    e = (r.get("email") or "").strip().lower()
    if e:
        return "email:" + e
    k = (r.get("api_key") or "").strip()
    if k:
        return "key:" + k
    return ""


# ------------------------------------------------------------------ 导出
def build(keys_file=None, stats_file=None, tokens_file=None, policy_file=None,
          ip_file=None, egress_file=None, mail_file=None, secrets=True, what="all",
          batch=""):
    """打包成一份可迁移的 JSON。

    what: all | keys | stats | gateway
    secrets: False 时删掉 api_key/password/ck/token，只留账号骨架
    batch: 只导出这个注册批次（what=all 时自动收窄成 keys，避免把别的批次统计也带上）
    """
    batch = (batch or "").strip()
    if batch:
        what = "keys"
    out = {
        "format": FORMAT,
        "version": VERSION,
        "exported_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "secrets": bool(secrets),
        "what": what,
    }
    if what in ("all", "keys"):
        d = _read_json(keys_file, {}) or {}
        ks = []
        picked = 0
        for r in d.get("keys") or []:
            if not isinstance(r, dict):
                continue
            if batch and (r.get("batch") or "") != batch:
                continue
            picked += 1
            r = dict(r)
            if not secrets:
                cut = [f for f in SECRET_FIELDS if f in r]
                for f in cut:
                    r.pop(f, None)
                if cut:
                    r["_redacted"] = cut
            ks.append(r)
        out["keys"] = ks
        out["base_url"] = d.get("base_url")
        out["note"] = d.get("note")
        if batch:
            out["batch"] = batch
        out["counts"] = {"keys": len(ks)}
        if batch and not picked:
            raise ValueError(f"没有 batch={batch} 的账号")
    if what in ("all", "stats") and stats_file:
        st = _read_json(stats_file, {}) or {}
        out["stats"] = st
        out.setdefault("counts", {})["attempts"] = len(st.get("attempts") or [])
    if what in ("all", "gateway"):
        gw = {}
        t = _read_json(tokens_file, {}) or {}
        items = t.get("tokens") if isinstance(t, dict) else t
        if isinstance(items, list):
            keep = []
            for it in items:
                if not isinstance(it, dict):
                    continue
                it = dict(it)
                if not secrets:
                    it.pop("token", None)
                    it["_redacted"] = ["token"]
                keep.append(it)
            gw["tokens"] = keep
        pol = _read_json(policy_file, None)
        if isinstance(pol, dict):
            gw["policy"] = pol
        if gw:
            out["gateway"] = gw
    if what == "all":
        # 换 IP 记账跟着走，迁到新机器不用重新踩一遍被封的网段
        ips = _read_json(ip_file, None)
        if isinstance(ips, dict):
            out["ip_state"] = ips
        eg = _read_json(egress_file, None)
        if isinstance(eg, dict):
            out["egress_map"] = eg
        # 临时邮箱建箱记录：不跟着走的话，迁机器后老账号续期读不到信
        ms = _read_json(mail_file, None)
        if isinstance(ms, dict):
            ms = dict(ms)
            if not secrets:
                sess = {}
                for k, v in (ms.get("sessions") or {}).items():
                    v = dict(v or {})
                    v.pop("token", None)
                    if isinstance(v.get("ctx"), dict):
                        v["ctx"] = {a: b for a, b in v["ctx"].items() if a != "token"}
                    sess[k] = v
                ms["sessions"] = sess
                ms["_redacted"] = ["sessions.*.token"]
            out["mail_sessions"] = ms
    return out


# ------------------------------------------------------------------ 合并
def merge_keys(local, incoming, mode="merge"):
    """返回 (新列表, 统计)。

    mode:
      append  只加本地没有的，已存在的绝不改动（"额外增加"）
      merge   已存在的合并字段（本地 disabled 保留），新的追加
      replace 整表替换成导入包里的
    """
    local = [r for r in (local or []) if isinstance(r, dict)]
    incoming = [r for r in (incoming or []) if isinstance(r, dict)]
    st = {"added": 0, "updated": 0, "skipped": 0, "existing": 0, "dup_in_file": 0}
    if mode == "replace":
        out = dedupe_keys(incoming)
        st["added"] = len(out)
        st["skipped"] = len(incoming) - len(out)
        return out, st
    idx = {}
    for i, r in enumerate(local):
        k = _key_identity(r)
        if k and k not in idx:
            idx[k] = i
    new_items, seen_new = [], set()
    for r in incoming:
        k = _key_identity(r)
        if not k:
            st["skipped"] += 1
            continue
        if k in idx:
            st["existing"] += 1
            if mode == "append":
                st["skipped"] += 1      # 额外增加模式：已有的一个字段都不碰
                continue
            cur = local[idx[k]]
            # 本地独有的关闭状态不能被导入包冲掉
            keep = {f: cur[f] for f in ("disabled", "disabled_at")
                    if f in cur and f not in r}
            # deviceId 是本机受信的登录凭证，导入包里没有/为空时保留本地的
            if cur.get("device_id") and not r.get("device_id"):
                keep["device_id"] = cur["device_id"]
            merged = {**cur, **r, **keep}
            if merged == cur:
                st["skipped"] += 1
            else:
                local[idx[k]] = merged
                st["updated"] += 1
        elif k in seen_new:
            st["dup_in_file"] += 1      # 导入文件内部自己重复了
            st["skipped"] += 1
        else:
            new_items.append(r)
            seen_new.add(k)
            st["added"] += 1
    return new_items + local, st


def dedupe_keys(items):
    """按 email（没有就 api_key）去重。同一个人重复出现时合并字段，
    取 created_at 最新的那条做基准，disabled 状态以「任一为真」为准。
    既没有 email 也没有 api_key 的废记录直接丢掉。"""
    items = [r for r in (items or []) if isinstance(r, dict)]
    by, order = {}, []
    for r in items:
        k = _key_identity(r)
        if not k:
            continue
        if k not in by:
            by[k] = dict(r)
            order.append(k)
            continue
        cur = by[k]
        a, b = cur.get("created_at") or "", r.get("created_at") or ""
        base, extra = (r, cur) if b > a else (cur, r)
        merged = {**extra, **base}
        for f, v in merged.items():
            if v in (None, "", [], {}):
                for src in (cur, r):
                    if src.get(f) not in (None, "", [], {}):
                        merged[f] = src[f]
                        break
        if cur.get("disabled") or r.get("disabled"):
            merged["disabled"] = True
            merged["disabled_at"] = (cur.get("disabled_at") or r.get("disabled_at"))
        by[k] = merged
    return [by[k] for k in order]


def merge_stats(local, incoming, cap=5000):
    """attempts 按 (ts, email, batch) 去重后按时间排序；renew 计数取较大值。"""
    local = local if isinstance(local, dict) else {}
    incoming = incoming if isinstance(incoming, dict) else {}
    seen, out = set(), []
    for r in list(local.get("attempts") or []) + list(incoming.get("attempts") or []):
        if not isinstance(r, dict):
            continue
        k = (r.get("ts"), (r.get("email") or "").lower(), r.get("batch"))
        if k in seen:
            continue
        seen.add(k)
        out.append(r)
    out.sort(key=lambda r: r.get("ts") or 0)
    out = out[-cap:]
    lr = local.get("renew") or {}
    ir = incoming.get("renew") or {}
    renew = {
        "total": max(int(lr.get("total") or 0), int(ir.get("total") or 0)),
        "failed": max(int(lr.get("failed") or 0), int(ir.get("failed") or 0)),
        "last_at": max(str(lr.get("last_at") or ""), str(ir.get("last_at") or "")),
    }
    since = min([x for x in (local.get("since"), incoming.get("since")) if x] or [""])
    st = {"added": len(out) - len(local.get("attempts") or []),
          "total": len(out)}
    return {"attempts": out, "renew": renew, "since": since}, st


def merge_tokens(local, incoming):
    """按 token 字符串去重；本地已有的保留 uses / last_used 较大值。"""
    def norm(d):
        items = d.get("tokens") if isinstance(d, dict) else d
        return [x for x in (items or []) if isinstance(x, dict)]

    loc, inc = norm(local), norm(incoming)
    by = {}
    order = []
    for r in loc:
        t = (r.get("token") or "").strip()
        if not t:
            continue
        if t not in by:
            by[t] = dict(r)
            order.append(t)
        else:
            by[t].update({k: v for k, v in r.items() if k not in by[t]})
    st = {"added": 0, "updated": 0, "skipped": 0}
    for r in inc:
        t = (r.get("token") or "").strip()
        if not t:
            st["skipped"] += 1
            continue
        if t in by:
            cur = by[t]
            merged = {**cur, **r,
                      "uses": max(int(cur.get("uses") or 0), int(r.get("uses") or 0)),
                      "last_used": max(str(cur.get("last_used") or ""),
                                       str(r.get("last_used") or "")) or None}
            if merged == cur:
                st["skipped"] += 1
            else:
                by[t] = merged
                st["updated"] += 1
        else:
            by[t] = dict(r)
            order.append(t)
            st["added"] += 1
    return {"tokens": [by[t] for t in order]}, st


def apply(bundle, keys_file=None, stats_file=None, tokens_file=None, policy_file=None,
          ip_file=None, egress_file=None, mail_file=None, mode="merge", what="all",
          dedupe=False):
    """把导出包写回本地。返回每个部分的统计。

    mode: append（只额外增加新的）| merge（合并更新）| replace（整表替换）
    dedupe: 导入后再对本地整表按 email/api_key 去重一遍
    """
    if not isinstance(bundle, dict):
        raise ValueError("不是合法的导出文件")
    if bundle.get("format") not in (None, FORMAT):
        raise ValueError(f"文件格式不匹配：{bundle.get('format')}")
    mode = str(mode).lower()
    if mode not in ("append", "merge", "replace"):
        mode = "merge"
    res = {"ok": True, "mode": mode, "dedupe": bool(dedupe), "keys": None,
           "stats": None, "gateway": None, "ip_state": False, "egress_map": False,
           "mail_sessions": False}

    if what in ("all", "keys") and keys_file and isinstance(bundle.get("keys"), list):
        d = _read_json(keys_file, {}) or {}
        if not isinstance(d, dict):
            d = {}
        merged, st = merge_keys(d.get("keys"), bundle["keys"], mode)
        before = len(merged)
        if dedupe or mode == "replace":
            merged = dedupe_keys(merged)
            st["deduped"] = before - len(merged)
        d["keys"] = merged
        if bundle.get("base_url"):
            d["base_url"] = bundle["base_url"]
        if bundle.get("note"):
            d["note"] = bundle["note"]
        d.setdefault("base_url", "")
        d.setdefault("history", [])
        _write_json(keys_file, d)
        res["keys"] = st
        res["keys"]["total"] = len(merged)

    if what in ("all", "stats") and stats_file and isinstance(bundle.get("stats"), dict):
        d = _read_json(stats_file, {}) or {}
        merged, st = merge_stats(d, bundle["stats"])
        _write_json(stats_file, merged)
        res["stats"] = st

    if what in ("all", "gateway") and isinstance(bundle.get("gateway"), dict):
        g = bundle["gateway"]
        out = {}
        if tokens_file and isinstance(g.get("tokens"), list):
            d = _read_json(tokens_file, {}) or {}
            merged, st = merge_tokens(d, g["tokens"])
            _write_json(tokens_file, merged)
            out["tokens"] = st
        if policy_file and isinstance(g.get("policy"), dict):
            _write_json(policy_file, g["policy"])
            out["policy"] = g["policy"]
        res["gateway"] = out or None

    if what == "all" and mode == "merge":
        if ip_file and isinstance(bundle.get("ip_state"), dict):
            d = _read_json(ip_file, {}) or {}
            for sec in ("ips", "dead"):
                if isinstance(bundle["ip_state"].get(sec), dict):
                    d.setdefault(sec, {}).update(bundle["ip_state"][sec])
            _write_json(ip_file, d)
            res["ip_state"] = True
        if egress_file and isinstance(bundle.get("egress_map"), dict):
            d = _read_json(egress_file, {}) or {}
            for cidr, names in bundle["egress_map"].items():
                cur = d.setdefault(cidr, [])
                for n in names or []:
                    if n not in cur:
                        cur.append(n)
            _write_json(egress_file, d)
            res["egress_map"] = True
        if mail_file and isinstance(bundle.get("mail_sessions"), dict):
            d = _read_json(mail_file, {}) or {}
            merged = merge_mail(d, bundle["mail_sessions"])
            _write_json(mail_file, merged)
            res["mail_sessions"] = len(merged.get("sessions") or {})

    return res


def merge_mail(local, incoming):
    """临时邮箱建箱记录：会话按地址并集（本地已有的优先，别冲掉 token），
    已拉黑域名并集，后端冷却各取较晚的那个。"""
    local = local if isinstance(local, dict) else {}
    incoming = incoming if isinstance(incoming, dict) else {}
    out = {"sessions": dict(local.get("sessions") or {}),
           "blocked": dict(local.get("blocked") or {}),
           "down": dict(local.get("down") or {})}
    for k, v in (incoming.get("sessions") or {}).items():
        if k not in out["sessions"] and isinstance(v, dict):
            out["sessions"][k] = v
    for k, v in (incoming.get("blocked") or {}).items():
        out["blocked"][k] = min(int(out["blocked"].get(k) or v), int(v))
    for k, v in (incoming.get("down") or {}).items():
        cur = out["down"].get(k) or {}
        if float((v or {}).get("until") or 0) > float(cur.get("until") or 0):
            out["down"][k] = v
    return out


def summary(bundle):
    """导入前的预览：有多少新号、多少会更新。"""
    if not isinstance(bundle, dict):
        return {}
    ks = [r for r in (bundle.get("keys") or []) if isinstance(r, dict)]
    return {
        "format": bundle.get("format"),
        "version": bundle.get("version"),
        "exported_at": bundle.get("exported_at"),
        "secrets": bundle.get("secrets"),
        "keys": len(ks),
        "with_ck": sum(1 for r in ks if r.get("ck")),
        "disabled": sum(1 for r in ks if r.get("disabled")),
        "attempts": len((bundle.get("stats") or {}).get("attempts") or []),
        "tokens": len((bundle.get("gateway") or {}).get("tokens") or []),
        "has_ip_state": isinstance(bundle.get("ip_state"), dict),
        "mail_sessions": len((bundle.get("mail_sessions") or {}).get("sessions") or {}),
    }
