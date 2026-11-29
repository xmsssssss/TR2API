# -*- coding: utf-8 -*-
"""把 keys.json 里有、stats.json 账本里没有的账号回填成「成功尝试」。

背景：账号统计的账本（stats.json）是 2026-11-28 18:08 才上线的。
在那之前注册的账号只存在于 keys.json，于是出现
  「账号统计 32/32」 vs 「已生成密钥 47」
对不上 —— 差的 15 个就是账本上线前的老账号。

这个脚本把它们补进账本（标记 backfill=true，seconds=0，不计入平均耗时），
可重复执行，不会重复写入。

用法：
  python backfill_stats.py          # 写入
  python backfill_stats.py --dry    # 只看会补多少条
"""
import io
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
KEYS_FILE = os.path.join(ROOT, "keys.json")
STATS_FILE = os.path.join(ROOT, "stats.json")


def load(path, dflt):
    try:
        with io.open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return dflt


def mask_key(k):
    k = k or ""
    return (k[:6] + "…" + k[-4:]) if len(k) > 12 else k


def parse_at(s):
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return time.mktime(time.strptime(s or "", fmt))
        except Exception:
            pass
    return 0.0


def main(dry=False):
    K = load(KEYS_FILE, {})
    S = load(STATS_FILE, {"attempts": []})
    keys = K.get("keys") or []
    atts = [a for a in (S.get("attempts") or []) if isinstance(a, dict)]

    have = {(a.get("email") or "").strip().lower() for a in atts if a.get("ok")}
    add = []
    for k in keys:
        e = (k.get("email") or "").strip()
        if not e or e.lower() in have:
            continue
        have.add(e.lower())
        t = parse_at(k.get("created_at"))
        if not t:
            t = float(k.get("expires_at") or time.time()) - 30 * 86400
        add.append({
            "ts": int(t),
            "at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)),
            "batch": "backfill",
            "seq": 0,
            "email": e,
            "ok": True,
            "cancelled": False,
            "stage": "",
            "error": "",
            "seconds": 0,
            "gap": 0,
            "token_id": k.get("token_id"),
            "key_mask": mask_key(k.get("api_key")),
            "backfill": True,
        })

    print("keys.json      : %d 个账号" % len(keys))
    print("账本已记录成功 : %d 个" % len([a for a in atts if a.get("ok")]))
    print("需要回填       : %d 个" % len(add))
    if not add:
        print("已经对齐，无需操作。")
        return 0
    for r in sorted(add, key=lambda x: x["ts"]):
        print("  + %-34s %s" % (r["email"], r["at"]))
    if dry:
        print("\n--dry 模式，未写入。")
        return 0

    merged = atts + add
    merged.sort(key=lambda x: (x.get("ts") or 0, x.get("seq") or 0))
    S["attempts"] = merged
    S["since"] = time.strftime("%Y-%m-%dT%H:%M:%S",
                               time.localtime(merged[0].get("ts") or time.time()))
    with io.open(STATS_FILE, "w", encoding="utf-8") as f:
        json.dump(S, f, ensure_ascii=False, indent=1)
    print("\n已写入 stats.json：账本 %d 条，since=%s" % (len(merged), S["since"]))
    return 0


if __name__ == "__main__":
    sys.exit(main(dry="--dry" in sys.argv))
