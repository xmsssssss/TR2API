#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""`import_sheet.py`：把 Excel / CSV 直接导进 TR2API 的那条路。

钉的是 agent 实际会踩的坑，不是「能不能跑」：

  1. 表头乱序、中英文混排都要认出来（邮箱/密码/密钥/ck/状态…）；
  2. 既没 email 也没 api_key 的行要跳过并计数，不能静默吞；
  3. 文件内部同一个邮箱出现两次要合并（常有一行只有密码、一行只有 ck）；
  4. dry-run 不落盘；append 第二次跑必须 added=0（幂等）；
  5. `sk-tr-` 开头的是对外 key，导进号池只会在上游 401 —— 必须当场拦下；
  6. 只有账号没有 api_key 的记录要留在账号表里，但别指望它变成号池里的 key；
  7. --out 只产出 bundle（不联网），--offline 直接改 keys.json。

依赖：只需要标准库（xlsx 用 zipfile 解）。测试里造 xlsx 优先用 openpyxl，
没有就自己拼一个最小 zip —— 两个分支都能被读到才算通过。
"""
import json
import os
import subprocess
import sys
import time
import urllib.request
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
PY = sys.executable
PORT = 8892
TMP = os.path.join(HERE, "_test_import")
DATA = os.path.join(TMP, "data")
os.makedirs(DATA, exist_ok=True)
PROCS = []
fails = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def check(name, ok, detail=""):
    print(f"    {'OK  ' if ok else 'FAIL'} {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        fails.append(name + ((" — " + detail) if detail else ""))


# ---------------------------------------------------------------- 造 xlsx
def _min_xlsx(path, rows, sheet="Sheet1"):
    """不依赖 openpyxl 的最小 xlsx（inlineStr，不走 sharedStrings）。"""
    def esc(s):
        return (str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))

    cells = []
    for ri, row in enumerate(rows, start=1):
        cs = []
        for ci, v in enumerate(row):
            if v == "" or v is None:
                continue
            ref = f"{chr(65 + ci)}{ri}" if ci < 26 else f"A{ri}"
            cs.append(f'<c r="{ref}" t="inlineStr"><is><t xml:space="preserve">'
                      f'{esc(v)}</t></is></c>')
        cells.append(f'<row r="{ri}">{"".join(cs)}</row>')
    sheet_xml = ('<?xml version="1.0" encoding="UTF-8"?>'
                 '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                 f'<sheetData>{"".join(cells)}</sheetData></worksheet>')
    ct = ('<?xml version="1.0" encoding="UTF-8"?>'
          '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
          '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
          '<Default Extension="xml" ContentType="application/xml"/>'
          '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
          '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
          '</Types>')
    rels = ('<?xml version="1.0" encoding="UTF-8"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            '</Relationships>')
    wb = ('<?xml version="1.0" encoding="UTF-8"?>'
          '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
          'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
          f'<sheets><sheet name="{sheet}" sheetId="1" r:id="rId1"/></sheets></workbook>')
    wbr = ('<?xml version="1.0" encoding="UTF-8"?>'
           '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
           '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
           '</Relationships>')
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("[Content_Types].xml", ct)
        z.writestr("_rels/.rels", rels)
        z.writestr("xl/workbook.xml", wb)
        z.writestr("xl/_rels/workbook.xml.rels", wbr)
        z.writestr("xl/worksheets/sheet1.xml", sheet_xml)


def make_xlsx(path, rows, sheet="账号"):
    try:
        import openpyxl
    except Exception:
        return _min_xlsx(path, rows, sheet)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet
    for r in rows:
        ws.append(r)
    wb.save(path)


# ---------------------------------------------------------------- 工具
def run(*args, timeout=90):
    # encoding 必须显式给 utf-8：Windows 上 subprocess 默认按 locale(gbk) 解子进程输出，
    # 中文一律 UnicodeDecodeError，然后就只剩一堆读不出内容的空断言。
    p = subprocess.run([PY, os.path.join(ROOT, "import_sheet.py")] + list(args),
                       capture_output=True, text=True, timeout=timeout,
                       encoding="utf-8", errors="replace",
                       cwd=ROOT, env={**os.environ,
                                      "NO_PROXY": "127.0.0.1,localhost",
                                      "PYTHONIOENCODING": "utf-8"})
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def start_app():
    e = {**os.environ, "DATA_DIR": DATA, "NO_PROXY": "127.0.0.1,localhost",
         "PYTHONIOENCODING": "utf-8"}
    p = subprocess.Popen([PY, os.path.join(ROOT, "app.py"), str(PORT)], env=e,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    PROCS.append(p)
    end = time.time() + 40
    while time.time() < end:
        try:
            OPENER.open(f"http://127.0.0.1:{PORT}/health", timeout=2).read()
            return True
        except Exception:
            time.sleep(0.4)
    return False


def get(path):
    try:
        with OPENER.open(f"http://127.0.0.1:{PORT}{path}", timeout=10) as r:
            return json.loads(r.read().decode())
    except Exception as e:
        return {"_err": str(e)}


def keys_file():
    p = os.path.join(DATA, "keys.json")
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def main():
    for f in ("keys.json", "stats.json", "auth.json"):
        p = os.path.join(DATA, f)
        if os.path.exists(p):
            os.remove(p)
    base = f"http://127.0.0.1:{PORT}"
    if not start_app():
        print(f"[!] {PORT} 起不来")
        return 1
    print("[1] 服务就绪")

    xlsx = os.path.join(TMP, "accounts.xlsx")
    make_xlsx(xlsx, [
        ["备注", "邮箱", "密钥", "密码", "状态", "ck"],   # 故意乱序 + 中英混排
        ["第一批", "a@x.com", "sk-up-a", "pw1", "正常", "ck-1"],
        ["", "b@x.com", "sk-up-b", "pw2", "正常", ""],
        ["只有备注的一行", "", "", "", "", ""],
        ["补 ck", "a@x.com", "", "", "正常", "ck-late"],   # 同一邮箱第二行
        ["没 key 的账号", "c@x.com", "", "pw3", "正常", ""],
        ["关了", "d@x.com", "sk-up-d", "pw4", "关闭", ""],
    ])

    print("[2] dry-run 不落盘")
    code, txt = run(xlsx, "--base", base, "--dry-run")
    check("退出码 0", code == 0, str(code))
    check("认出了 4 条可用记录", "可用 4" in txt, txt.splitlines()[0] if txt else "")
    check("跳过了没有身份的那行", "跳过 1 行" in txt, "")
    check("合并了文件内重复", "文件内重复 1 行" in txt, "")
    check("dry-run 后没有 keys.json", keys_file() is None, str(bool(keys_file())))

    print("[3] 真导（append）")
    code, txt = run(xlsx, "--base", base, "--mode", "append")
    check("退出码 0", code == 0, str(code)[:200])
    check("新增 4 条", "新增 4" in txt, txt[-200:] if code else "")
    d = keys_file() or {}
    ks = d.get("keys") or []
    check("keys.json 落了 4 条", len(ks) == 4, str(len(ks)))
    got = {r.get("email"): r for r in ks}
    check("乱序表头也归一化了（password 对上密码）",
          got.get("a@x.com", {}).get("password") == "pw1",
          str(got.get("a@x.com")))
    check("重复行补上了 ck", got.get("a@x.com", {}).get("ck") == "ck-late",
          str(got.get("a@x.com", {}).get("ck")))
    check("状态=关闭 → disabled",
          got.get("d@x.com", {}).get("disabled") is True,
          str(got.get("d@x.com", {}).get("disabled")))

    hs = get("/health")
    check("/health 看到 4 条", (hs.get("keys_in_file") or {}).get("total") == 4,
          str(hs.get("keys_in_file")))
    # 4 条记录里：c 没有 api_key、d 被关闭 → 只有 a/b 两把能进号池
    check("号池只收可用的：4 条 → 2 把",
          (hs.get("keys_in_file") or {}).get("usable") == 2,
          str(hs.get("keys_in_file")))

    print("[4] 再跑一次 append 要幂等")
    code, txt = run(xlsx, "--base", base, "--mode", "append")
    check("新增 0 / 已存在 4", "新增 0" in txt and "已存在 4" in txt, txt[-160:])
    check("条数没变", len(keys_file().get("keys") or []) == 4, "")

    print("[5] sk-tr- 开头的外对 key 必须当场拦下")
    bad = os.path.join(TMP, "bad.csv")
    with open(bad, "w", encoding="utf-8-sig", newline="") as f:
        f.write("email,api_key\nx@x.com,sk-tr-thisIsGatewayKey\n")
    code, txt = run(bad, "--base", base)
    check("非零退出", code != 0, str(code))
    check("说清是对外 key 不是上游 key", "对外 key" in txt, txt[:120])
    check("没写进 keys.json", len(keys_file().get("keys") or []) == 4, "")

    print("[6] --out 只产出 bundle（不联网）")
    outj = os.path.join(TMP, "bundle.json")
    code, txt = run(xlsx, "--out", outj, "--base", "http://127.0.0.1:1")
    check("退出码 0", code == 0, str(code)[:200])
    b = json.load(open(outj, encoding="utf-8")) if os.path.exists(outj) else {}
    check("bundle 格式对", b.get("format") == "tokenrouter-export", str(b.get("format")))
    check("bundle 里 4 条", len(b.get("keys") or []) == 4, str(len(b.get("keys") or [])))

    print("[7] csv + 中文表头")
    cs = os.path.join(TMP, "acc.csv")
    with open(cs, "w", encoding="utf-8-sig", newline="") as f:
        f.write("账号,密码,key\n")
        f.write("e@x.com,pw5,sk-up-e\n")
    code, txt = run(cs, "--base", base, "--mode", "merge")
    check("退出码 0", code == 0, str(code)[:200])
    check("新增 1 条", "新增 1" in txt, txt[-160:])
    check("共 5 条", len(keys_file().get("keys") or []) == 5, "")

    print("[8] --offline 直接改文件（不联网也能用）")
    off = os.path.join(TMP, "keys_off.json")
    if os.path.exists(off):
        os.remove(off)
    code, txt = run(xlsx, "--offline", "--keys-file", off, "--mode", "append")
    check("退出码 0", code == 0, str(code)[:200])
    check("写出了 4 条", len((json.load(open(off, encoding="utf-8")) or {}).get("keys") or []) == 4,
          "")
    check("提醒要去 reload", "admin/reload" in txt, txt[-160:])

    print(f"\nRESULT: {len(fails)} 项失败" if fails else "\n全部通过")
    for f in fails:
        print("  -", f)
    return 1 if fails else 0


if __name__ == "__main__":
    try:
        code = main()
    finally:
        for p in PROCS:
            try:
                p.terminate()
            except Exception:
                pass
    print(f"EXIT={code}")
    sys.exit(code)