#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把 Excel / CSV 里的「账号 + key」直接导进 TR2API，不用手点网页。

网页的「导入 JSON」要三步：先有 JSON、再选文件、再确认。agent 手上通常是一张表
（邮箱 / 密码 / api_key / ck），每次转 JSON 都容易把列名、空行、重复行搞错。
这个脚本把「读表 → 归一化 → 校验 → 导入 → 报告」一次做完：

    # 只看会加几条，不落盘
    python import_sheet.py accounts.xlsx --dry-run

    # 真导（默认 append：只加新账号，已有账号一个字段都不动）
    python import_sheet.py accounts.xlsx --password '站点密码'

    # 只生成 bundle，拿去网页拖（不联网）
    python import_sheet.py accounts.xlsx --out bundle.json

    # 机器上没有网页服务、只能碰文件（容器里 /data/keys.json）
    python import_sheet.py accounts.xlsx --offline --keys-file /data/keys.json \
           --token sk-tr-xxxx        # 导完顺手 POST /admin/reload

支持 .xlsx / .xlsm / .csv / .tsv（xlsx 用标准库的 zipfile 解，不依赖 pandas/openpyxl）。
表头认中英文、顺序随便：

    邮箱/账号/email/mail  密码/password/pwd  api_key/密钥/key/token  ck/cookie/session
    deviceId/device_id    disabled/状态/关闭  batch/批次              note/备注

三条硬规矩：

1. 一行里既没有 email 也没有 api_key → 跳过（记进 skipped，不静默吞掉）；
2. `sk-tr-` 开头的是**对外 key**，不是上游 key —— 导进号池只会在上游 401，
   白费一轮排查，所以直接报错退出，要硬塞得显式加 --allow-gateway-key；
3. 文件内部重复按 email（没 email 就 api_key）先合并，再交给服务端 merge_keys，
   append 模式下服务端只加新的。
"""
import argparse
import csv
import io
import json
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile
import xml.etree.ElementTree as ET

HERE = os.path.dirname(os.path.abspath(__file__))
FORMAT = "tokenrouter-export"
VERSION = 1
GW_PREFIX = "sk-tr-"


def out(*a):
    print(*a, flush=True)


# ------------------------------------------------------------------ 表头映射
ALIASES = {
    "email": ("email", "e-mail", "mail", "账号", "账户", "电子邮件", "邮箱", "邮箱地址",
              "username", "user", "用户名", "login"),
    "password": ("password", "pass", "passwd", "pwd", "密码", "口令"),
    "api_key": ("api_key", "apikey", "key", "token", "密钥", "上游key", "sk", "key值",
                "apikey值", "密钥值"),
    "ck": ("ck", "cookie", "cookies", "session", "会话", "ck值", "cookie值"),
    "device_id": ("device_id", "deviceid", "device", "设备id", "设备", "设备号"),
    "disabled": ("disabled", "关闭", "禁用", "停用", "状态", "status"),
    "batch": ("batch", "批次", "批次号"),
    "note": ("note", "备注", "remark", "memo", "说明"),
    "created_at": ("created_at", "created", "注册时间", "创建时间", "时间", "date"),
}
_NOISE = (" ", "_", "-", "（", "）", "(", ")", "：", ":", "*", "\u3000", ".", "/")


def norm_head(s):
    t = (s or "").strip().lower()
    for ch in _NOISE:
        t = t.replace(ch, "")
    return t


_HEAD_INDEX = {}
for _f, _names in ALIASES.items():
    for _n in _names:
        _HEAD_INDEX.setdefault(norm_head(_n), _f)


def head_field(cell):
    return _HEAD_INDEX.get(norm_head(cell))


# ------------------------------------------------------------------ 读表
def _col_index(ref):
    """'AB12' → 27（0 基）。取不到列字母返回 -1。"""
    letters = ""
    for ch in ref:
        if ch.isalpha():
            letters += ch.upper()
        else:
            break
    if not letters:
        return -1
    n = 0
    for ch in letters:
        n = n * 26 + (ord(ch) - 64)
    return n - 1


def _xlsx_rows(path, sheet=None):
    NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    RNS = "{http://schemas.openxmlformats.org/package/2006/relationships}"
    RID = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
    with zipfile.ZipFile(path) as z:
        names = set(z.namelist())
        shared = []
        if "xl/sharedStrings.xml" in names:
            root = ET.fromstring(z.read("xl/sharedStrings.xml"))
            for si in root.findall(NS + "si"):
                shared.append("".join(t.text or "" for t in si.iter(NS + "t")))
        rels, sheets = {}, []
        if "xl/workbook.xml" in names:
            wb = ET.fromstring(z.read("xl/workbook.xml"))
            if "xl/_rels/workbook.xml.rels" in names:
                rr = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
                for r in rr.findall(RNS + "Relationship"):
                    rels[r.get("Id")] = r.get("Target") or ""
            for s in wb.iter(NS + "sheet"):
                sheets.append((s.get("name") or "", rels.get(s.get(RID) or "", "")))
        if not sheets:
            sheets = [(n, n) for n in sorted(x for x in names
                                             if x.startswith("xl/worksheets/sheet"))]
        pick = ""
        for nm, tgt in sheets:
            if sheet and nm != sheet:
                continue
            p = (tgt or "").lstrip("/")
            if p and not p.startswith("xl/"):
                p = "xl/" + p
            if p in names:
                pick = p
                break
        if not pick and not sheet:
            for nm, _t in sheets:
                p = (nm if nm.startswith("xl/") else "xl/worksheets/" + nm)
                if p in names:
                    pick = p
                    break
        if not pick:
            raise SystemExit(f"[!] 这个文件里找不到工作表{f'「{sheet}」' if sheet else ''}"
                             f"（有：{', '.join(n for n, _ in sheets) or '无'}）")
        rows = []
        root = ET.fromstring(z.read(pick))
        for row in root.iter(NS + "row"):
            cells, maxi = {}, -1
            for c in row.findall(NS + "c"):
                col = _col_index(c.get("r") or "")
                t = c.get("t")
                if t == "inlineStr":
                    v = "".join(x.text or "" for x in c.iter(NS + "t"))
                else:
                    vv = c.find(NS + "v")
                    raw = vv.text if vv is not None and vv.text is not None else ""
                    if t == "s":
                        try:
                            v = shared[int(raw)]
                        except Exception:
                            v = ""
                    elif t == "b":
                        v = "1" if raw.strip() == "1" else "0"
                    else:
                        v = raw
                v = (v or "").strip()
                if v.endswith(".0") and v[:-2].isdigit():
                    v = v[:-2]           # Excel 把纯数字 key/id 存成 123456.0
                if col < 0:
                    col = maxi + 1
                maxi = max(maxi, col)
                cells[col] = v
            if cells:
                rows.append([cells.get(i, "") for i in range(maxi + 1)])
        return rows


def _text_rows(path):
    raw = open(path, "rb").read()
    for enc in ("utf-8-sig", "utf-8", "gb18030"):
        try:
            txt = raw.decode(enc)
            break
        except Exception:
            continue
    else:
        raise SystemExit("[!] 这个文件既不是 UTF-8 也不是 GBK，读不出来")
    head = txt.splitlines()[0] if txt.splitlines() else ""
    delim = "\t" if (head.count("\t") > head.count(",")) else ","
    rows = []
    for r in csv.reader(io.StringIO(txt), delimiter=delim):
        rows.append([(c or "").strip() for c in r])
    return rows


def read_table(path, sheet=None):
    ext = os.path.splitext(path)[1].lower()
    if ext in (".xlsx", ".xlsm", ".xltx"):
        return _xlsx_rows(path, sheet)
    if ext == ".xls":
        raise SystemExit("[!] .xls（老二进制格式）读不了，另存成 .xlsx 或 .csv 再导")
    return _text_rows(path)


def find_header(rows):
    """表头行 = 第一行里至少有一格能对上已知列名。返回 (行号, 映射)。"""
    for i, r in enumerate(rows[:20]):
        m = {}
        for j, cell in enumerate(r):
            f = head_field(cell)
            if f and f not in m:
                m[f] = j
        if m:
            return i, m
    return -1, {}


def build_records(rows, hrow, hmap):
    """按表头映射归一化。返回 (records, stats)。"""
    st = {"rows": 0, "no_identity": 0, "gateway_key": [], "dup_in_file": 0}
    recs, seen = [], {}
    for r in rows[hrow + 1:]:
        if not any((c or "").strip() for c in r):
            continue
        st["rows"] += 1
        rec = {}
        for f, j in hmap.items():
            v = (r[j] if j < len(r) else "").strip()
            if v:
                rec[f] = v
        if rec.get("disabled"):
            rec["disabled"] = rec["disabled"].lower() in (
                "1", "true", "yes", "y", "关闭", "禁用", "停用", "disabled", "off")
        ident = (rec.get("email") or "").strip().lower() or (rec.get("api_key") or "").strip()
        if not ident:
            st["no_identity"] += 1
            continue
        if (rec.get("api_key") or "").startswith(GW_PREFIX):
            st["gateway_key"].append(rec.get("api_key"))
            continue
        if ident in seen:
            st["dup_in_file"] += 1
            # 同一身份后出现的非空字段补上去（表里常有一行只有 key、一行只有密码）
            seen[ident].update({k: v for k, v in rec.items() if v})
            continue
        seen[ident] = rec
        recs.append(rec)
    return recs, st


# ------------------------------------------------------------------ 传输
def _req(base, path, body=None, method=None, cookie="", token="", timeout=60):
    url = base.rstrip("/") + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    h = {"Content-Type": "application/json"}
    if cookie:
        h["Cookie"] = cookie
    if token:
        h["Authorization"] = "Bearer " + token
    rq = urllib.request.Request(url, data=data, headers=h,
                                method=method or ("POST" if data else "GET"))
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(rq, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace"), r.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace"), e.headers
    except urllib.error.URLError as e:
        raise SystemExit(f"[!] 连不上 {url}：{e.reason}")


def _json(txt):
    try:
        return json.loads(txt)
    except Exception:
        return {"_raw": txt}


def login(base, password):
    st, body, hdrs = _req(base, "/api/auth/status")
    info = _json(body)
    if not info.get("enabled"):
        return ""
    if not password:
        raise SystemExit("[!] 服务端设了站点密码，加 --password（或 IMPORT_PASSWORD=...）再导")
    st, body, hdrs = _req(base, "/api/login", {"password": password})
    if st != 200:
        raise SystemExit(f"[!] 登录失败：{_json(body).get('error') or body[:120]}")
    jar = hdrs.get_all("Set-Cookie") or []
    for c in jar:
        if c.startswith("tr_session="):
            return c.split(";")[0]
    raise SystemExit("[!] 登录成功但没拿到 tr_session cookie")


def import_api(base, bundle, mode, dedupe, what, dry, password):
    cookie = login(base, password)
    st, body, _ = _req(base, "/api/import",
                       {"bundle": bundle, "mode": mode, "dedupe": dedupe,
                        "what": what, "dry_run": bool(dry)}, cookie=cookie)
    return st, _json(body)


def import_offline(keys_file, bundle, mode, dedupe, base, token):
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "tr_transfer", os.path.join(HERE, "webui", "transfer.py"))
    tr = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tr)
    local = {}
    if os.path.exists(keys_file):
        with open(keys_file, encoding="utf-8") as f:
            local = json.load(f)
    before = len(local.get("keys") or [])
    merged, st = tr.merge_keys(local.get("keys"), bundle.get("keys"), mode=mode)
    if dedupe:
        merged = tr.dedupe_keys(merged)
    local["keys"] = merged
    if bundle.get("base_url"):
        local["base_url"] = bundle["base_url"]
    tmp = keys_file + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(local, f, ensure_ascii=False, indent=1)
    os.replace(tmp, keys_file)
    st["before"], st["after"] = before, len(merged)
    reloaded = None
    if base and token:
        code, body, _ = _req(base, "/admin/reload", method="POST", token=token)
        reloaded = {"ok": code == 200, "status": code,
                    "body": body.strip()[:200]}
    return st, reloaded


# ------------------------------------------------------------------ main
def main(argv=None):
    ap = argparse.ArgumentParser(
        description="把 Excel / CSV 的账号+key 导进 TR2API（默认 append）")
    ap.add_argument("file", help=".xlsx / .xlsm / .csv / .tsv")
    ap.add_argument("--sheet", default="", help="只读这个工作表（默认第一个）")
    ap.add_argument("--base", default=os.environ.get("IMPORT_BASE", "http://127.0.0.1:8090"),
                    help="服务地址，默认 http://127.0.0.1:8090")
    ap.add_argument("--password", default=os.environ.get("IMPORT_PASSWORD", ""),
                    help="站点密码（auth.json 设了密码才需要；也可 IMPORT_PASSWORD）")
    ap.add_argument("--mode", default="append", choices=("append", "merge", "replace"),
                    help="append 只加新账号（默认）/ merge 补字段 / replace 整表替换")
    ap.add_argument("--no-dedupe", action="store_true", help="不按邮箱做去重")
    ap.add_argument("--what", default="all", choices=("all", "keys", "stats", "gateway"))
    ap.add_argument("--dry-run", action="store_true", help="只预览，不落盘")
    ap.add_argument("--out", default="", help="只把 bundle 写到这个 JSON，不联网")
    ap.add_argument("--offline", action="store_true",
                    help="不联网：直接改 --keys-file，再 POST /admin/reload")
    ap.add_argument("--keys-file", default="", help="offline 模式写哪个 keys.json")
    ap.add_argument("--token", default=os.environ.get("ADMIN_TOKEN", ""),
                    help="offline 后 /admin/reload 用的凭据（ADMIN_TOKEN 或任一对外 key）")
    ap.add_argument("--allow-gateway-key", action="store_true",
                    help="允许导入 sk-tr- 开头的对外 key（默认拦下）")
    a = ap.parse_args(argv)

    if not os.path.exists(a.file):
        raise SystemExit(f"[!] 找不到文件：{a.file}")
    rows = read_table(a.file, a.sheet or None)
    hrow, hmap = find_header(rows)
    if hrow < 0:
        raise SystemExit("[!] 找不到表头：第一行里没有任何认识的列名（邮箱 / api_key / 密码…）")
    recs, st = build_records(rows, hrow, hmap)

    if st["gateway_key"] and not a.allow_gateway_key:
        bad = st["gateway_key"][:3]
        raise SystemExit(
            f"[!] 表里有 {len(st['gateway_key'])} 个 sk-tr- 开头的 **对外 key**"
            f"（如 {bad[0][:12]}…）。\n"
            f"    那是发给下游用的网关 key，不是上游 key；导进号池只会在上游 401。\n"
            f"    确认要导就加 --allow-gateway-key。")

    fields = sorted({k for r in recs for k in r})
    with_key = sum(1 for r in recs if r.get("api_key"))
    out(f"[1] 读 {os.path.basename(a.file)}：表头第 {hrow + 1} 行，"
        f"数据行 {st['rows']}，可用 {len(recs)}（其中带 api_key 的 {with_key} 条，"
        f"其余只是账号）")
    out(f"    认出的列：{', '.join(fields) or '（空）'}")
    if st["no_identity"]:
        out(f"    跳过 {st['no_identity']} 行：既没有 email 也没有 api_key")
    if st["dup_in_file"]:
        out(f"    文件内重复 {st['dup_in_file']} 行：已按 email/api_key 合并字段")
    if not recs:
        raise SystemExit("[!] 没有可导入的行")

    bundle = {"format": FORMAT, "version": VERSION,
              "exported_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
              "secrets": True, "what": "keys", "keys": recs,
              "counts": {"keys": len(recs)}}

    if a.out:
        with open(a.out, "w", encoding="utf-8") as f:
            json.dump(bundle, f, ensure_ascii=False, indent=1)
        out(f"[2] 只生成 bundle：{a.out}（{len(recs)} 条，拿去网页「导入 JSON」拖进去）")
        return 0

    dedupe = not a.no_dedupe
    if a.offline:
        if not a.keys_file:
            raise SystemExit("[!] --offline 要配 --keys-file（容器里一般是 /data/keys.json）")
        st2, reloaded = import_offline(a.keys_file, bundle, a.mode, dedupe, a.base, a.token)
        out(f"[2] 直接写 {a.keys_file}（mode={a.mode} dedupe={dedupe}）")
        out(f"    导入前 {st2['before']} 条 → 后 {st2['after']} 条"
            f"（新增 {st2.get('added', 0)}，更新 {st2.get('updated', 0)}，"
            f"跳过 {st2.get('skipped', 0)}）")
        if reloaded is None:
            out("    [!] 没给 --token，没调 /admin/reload —— 记得重启网关或手工 POST /admin/reload")
        else:
            out(f"    /admin/reload → {reloaded['status']} {(reloaded['body'] or '')[:120]}")
        return 0

    code, j = import_api(a.base, bundle, a.mode, dedupe, a.what, a.dry_run, a.password)
    if code != 200 or not j.get("ok"):
        raise SystemExit(f"[!] 导入失败（HTTP {code}）：{j.get('error') or j.get('_raw', '')[:200]}")
    if a.dry_run:
        pv = j.get("preview") or {}
        out(f"[2] 预览 {a.base}：账号 {pv.get('keys', 0)} 个（含 ck {pv.get('with_ck', 0)}，"
            f"已关闭 {pv.get('disabled', 0)}）· 模式 {a.mode} · 去重 {dedupe}")
        out("    没落盘。确认无误就去掉 --dry-run 再跑一次")
        return 0
    k = (j.get("keys") or {})
    out(f"[2] 已导入 {a.base}（mode={a.mode}）")
    out(f"    keys: 新增 {k.get('added', 0)} / 更新 {k.get('updated', 0)} / "
        f"已存在 {k.get('existing', 0)} / 跳过 {k.get('skipped', 0)} → 现在共 {k.get('total', '?')} 条")
    nxt = []
    if k.get("added"):
        nxt.append("号池已热加载（_after_import 会 reload_pool），"
                   "看 /health 的 keys_in_file 和 /admin/diag 的 pool.keys")
        nxt.append("新 key 能不能用由上游决定：/admin/pool 里 errors 涨、available 不动就是被拒")
    if with_key < len(recs):
        nxt.append(f"{len(recs) - with_key} 条只有账号没有 api_key：它们留在账号表里，"
                   f"不会变成号池里的 key")
    if j.get("gateway"):
        nxt.append("gateway 部分（对外 key / 模型策略）也跟着更新了")
    for s in nxt:
        out("    ·", s)
    return 0


if __name__ == "__main__":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    sys.exit(main())