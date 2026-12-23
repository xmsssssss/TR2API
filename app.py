#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TokenRouter 一体化服务 —— 注册机 + 号池网关，同一个端口

  python app.py                 # http://127.0.0.1:8090
  python app.py 9000

同一端口上的路径分工
  /                      注册机 UI（网页）
  /api/register          发起注册任务        POST
  /api/task?id=          轮询任务            GET
  /api/keys              已生成 key 列表      GET
  /api/stats             账号统计            GET
  /api/openai            OpenAI 接口/号池信息 GET
  /api/accounts          账号与续期           GET
  /api/health            注册机后端健康       GET
  ------------------------------------------------------------------
  /v1/*                  OpenAI 协议（号池）  GET/POST
  /ai.md                 连接说明（Markdown，带密钥，实时生成） GET
  /pool                  号池监控页           GET
  /admin/pool            池状态 JSON          GET
  /admin/diag            AI 诊断面（总览）     GET   —— 统计 + 报错调试
  /admin/diag/stats      按窗口统计           GET
  /admin/diag/errors     报错分类与归并        GET
  /admin/diag/request    按 rid 查单条请求     GET
  /admin/diag/selftest   自检（?probe=1 真打上游）GET/POST
  /admin/diag/help       接口清单（给 AI 看）  GET
  /admin/cooldown        手动解除/设置冷却     POST
  /admin/reload          热加载 keys.json     POST
  /health                号池健康             GET

环境变量
  PORT=8090  HOST=127.0.0.1
  PROXY=           上游代理（key 带 allow_ips 时必须与白名单同出口）
  KEY_LIMIT=10  COOLDOWN=86400  GATEWAY_TOKEN=
  KEYS_FILE=keys.json  STATE_FILE=gateway/pool_state.json
"""
import importlib.util
import os
import sys
import threading
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(HERE, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


web = _load("tr_webui", os.path.join("webui", "server.py"))
gw = _load("tr_gateway", os.path.join("gateway", "server.py"))

GW_PATHS = {"/pool", "/health", "/healthz", "/admin/pool",
            "/ai.md", "/AI.md", "/connect.md"}


class UnifiedHandler(web.Handler, gw.Handler):
    """注册机 UI/API 与号池 OpenAI 接口共用一套 Handler，按路径分流。

    两个 Handler 都有 _json，签名不同：
      webui : _json(obj, code=200)
      gateway: _json(code, obj, extra=None)
    这里按第一个参数类型分派，避免 MRO 串味。
    """

    protocol_version = "HTTP/1.1"
    server_version = "TRUnified/1.0"

    def _json(self, *a, **kw):
        if a and isinstance(a[0], int):
            return gw.Handler._json(self, *a, **kw)
        return web.Handler._json(self, *a, **kw)

    def _is_gateway(self, path, method):
        if path.startswith("/v1/"):
            return True
        if path in GW_PATHS or path.startswith("/admin/"):
            return True
        return False

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if self._is_gateway(path, "GET"):
            return gw.Handler.do_GET(self)
        return web.Handler.do_GET(self)

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if self._is_gateway(path, "POST"):
            return gw.Handler.do_POST(self)
        return web.Handler.do_POST(self)

    def do_OPTIONS(self):
        # 只给 /v1 开跨域预检。以前这里对任意路径都回 Access-Control-Allow-Origin: *，
        # 而 /admin/* 又不鉴权 —— 等于任何网页都能跨域改模型策略、加删对外 key、
        # 把整个号池打进冷却。管理面不开跨域，浏览器就直接被 CORS 挡住。
        # 具体头和开关统一交给网关那份（CORS_ORIGIN），两个入口行为一致。
        return gw.Handler.do_OPTIONS(self)


class UnifiedServer(gw.BoundedThreadingServer):
    """客户端半路断开是常态，别把整段 traceback 刷到 stderr 里。

    工作线程数封顶（MAX_WORKERS）也继承自网关那份：注册机 UI 和 /v1 共用
    同一个 accept 循环，SSE 长连接一样会把线程占满。
    """
    daemon_threads = True

    def handle_error(self, request, client_address):
        etype = sys.exc_info()[0]
        if etype in (ConnectionResetError, ConnectionAbortedError,
                     BrokenPipeError, TimeoutError):
            return
        print(f"[!] 连接处理异常 {getattr(etype, '__name__', etype)}: "
              f"{sys.exc_info()[1]}", flush=True)


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PORT", "8090"))
    host = os.environ.get("HOST", "127.0.0.1")

    threading.Thread(target=web.worker, daemon=True).start()
    gw.start_health_loop(gw.POOL)
    # keys.json 一变就重载。注册/导入会不断改写这个文件，网关死守启动时的快照
    # 就会拿一批已作废的旧 key 转发 —— 下游全 401（这就是那次现场的成因）。
    gw.watch_keys(gw.POOL)
    gw.start_upstream_loop()

    # 续期/新注册后热加载号池，新 key 立刻可用
    web.ON_RENEW.append(lambda: gw.reload_pool(gw.POOL))
    web.ON_KEY.append(lambda: gw.reload_pool(gw.POOL))
    web.start_renew_loop()

    srv = UnifiedServer((host, port), UnifiedHandler)
    srv.daemon_threads = True

    pool = gw.POOL
    writable, werr = web.data_dir_ok()
    if writable:
        print(f"[*] 数据目录 {web.DATA_DIR} 可写", flush=True)
    else:
        print(f"[!] 数据目录 {web.DATA_DIR} 写不了：{werr}", flush=True)
        print("[!] 设密码 / 注册存 key / 存统计都会返回 500。", flush=True)
        print("[!] Docker 里通常是 ./data 被宿主机 root 占用，"
              "执行：sudo chown -R 10001:10001 ./data", flush=True)
    print(f"[*] 一体化服务启动: http://{host}:{port}", flush=True)
    print(f"    注册机 UI      http://{host}:{port}/", flush=True)
    print(f"    OpenAI 接口    http://{host}:{port}/v1   (base_url)", flush=True)
    print(f"    号池监控页     http://{host}:{port}/pool", flush=True)
    up_pub = gw.upstream_public()
    print(f"[*] 号池 {len(pool.states)} 个 key · 每 key {gw.KEY_LIMIT} 并发 · "
          f"429 短冷却 {gw.RATE_COOLDOWN}s · 上游 {up_pub['active']}"
          f"（共 {len(up_pub['urls'])} 个候选 · {up_pub['mode']} · 每 {up_pub['interval']}s 测速） · "
          f"代理 {gw.proxy_desc()}", flush=True)
    # 启动时把当前策略打出来：想核对「缓存比例是不是又被谁改回 1」就看这行
    pol = gw.policy()
    cr = pol["cache_ratio"]
    if cr <= 0.0:
        cd = "下游一律 cached_tokens=0"
    else:
        cd = f"下游 = round(上游真实命中 × {cr:g})，上游没命中就是 0"
    # 有多少条对外 key 单独设了比例（跟全局默认不同的才提一句，免得看着像没生效）
    per_key = sum(1 for t in gw.TOKENS if gw._own_ratio(t) is not None)
    print(f"[*] 模型策略 {'只放行 ' + '/'.join(pol['pattern']) + ' 模型' if pol['free_only'] else '不限制'}"
          f" · 缓存下发固定按上游命中缩放 · 默认比例 {cr:g} → {cd}", flush=True)
    if per_key:
        print(f"    （另有 {per_key} 条对外 key 单独设了自己的比例，不走这个默认值）", flush=True)
    # 请求体归一化：三个开关的状态直接打出来，免得下游报 400 时猜是没开还是没捏对
    print(f"[*] 请求体归一化 effort={gw.EFFORT_FIX} shape={gw.SHAPE_FIX} "
          f"safe_retry={gw.SAFE_RETRY}"
          f"（全开时下游带脏 effort / 混合 content 也不会变成上游 400）", flush=True)
    # 超时口径：上游非流式是憋完整个回答才吐字节，不改成流式的话读超时就等于生成长度上限
    print(f"[*] 上游超时 非流式请求{'改走流式再本地拼回' if gw.NONSTREAM_VIA_STREAM else '原样转发'}"
          f" · 总预算 {gw.UPSTREAM_DEADLINE}s · 等响应头 {gw.UPSTREAM_HEADER_TIMEOUT}s"
          f"（按体积再加） · 读空闲 {gw.UPSTREAM_TIMEOUT}s", flush=True)
    print(f"[*] 并发上限 工作线程最多 {gw.MAX_WORKERS or '不限'} 个 · listen backlog "
          f"{gw.LISTEN_BACKLOG} · /v1/* 跨域 "
          f"{'允许 ' + gw.CORS_ORIGIN if gw.CORS_ORIGIN else '已关闭'}", flush=True)
    print(f"[*] 上游连接复用 {'开启' if gw.UPSTREAM_KEEPALIVE else '关闭'}"
          f"（每个上游最多闲置 {gw.CONN_POOL_MAX} 条 / 闲置 {gw.CONN_IDLE_TTL:g}s 丢弃）"
          f" —— 省掉每次 TCP + TLS 握手", flush=True)
    # 严格客户端（pi / opencode 的 openai-completions 那类）看到「流结束但没有
    # finish_reason」会整次判失败并报 Stream ended without finish_reason，
    # 而部分上游就是不发这一条 —— 这里替它收尾。
    print("[*] 流式收尾兜底 "
          + (f"开启（上游不发 finish_reason 就补一条，断流补 {gw.STREAM_FINISH_ON_CUT}）"
             if gw.STREAM_FINISH_FIX
             else "关闭（原样透传，上游不发 finish_reason 下游就自己炸）"), flush=True)
    _pc = gw.proxy_cfg()
    if _pc.get("kind") == "invalid":
        print(f"[!] 上游代理配置无效：{_pc.get('error')}", flush=True)
        print("    所有 /v1 请求都会失败。改成 http(s):// 或 socks5(h):// 或留空直连，"
              "也可以 POST /admin/proxy 现改。", flush=True)
    else:
        print(f"[*] 上游代理 {gw.proxy_desc()}"
              f"（支持 http / https / socks5 / socks5h / socks4 / socks4a，留空=直连；"
              f"网页「OpenAI 接口」页可直接改）", flush=True)
    # AI 诊断面：下游（脚本/agent/另一个模型）自己查统计和报错的入口，常开
    print(f"[*] AI 诊断面 常开  /admin/diag "
          f"（总览 / stats / errors / request / bad-bodies / selftest / help，"
          f"只读，统计回看最近 {gw.DIAG_SCAN_LINES} 行请求日志）", flush=True)
    print(f"[*] 连接说明 http://{host}:{port}/ai.md "
          f"（Markdown，带密钥和全部接口，实时生成 · 换地址设 PUBLIC_BASE）", flush=True)
    # 策略文件写不进去时，页面点「保存」会 500（以前是 200 + 旧值，看着像成功）
    _ps = gw.policy_storage()
    if not _ps["writable"]:
        print(f"[!] 策略文件写不进去：{_ps['file']} —— {_ps['reason']}", flush=True)
        print("    页面里改「模型策略」会直接报错，改了也不持久；"
              "检查目录是否存在 / 权限 / 是否只读挂载（DATA_DIR 指对了吗）", flush=True)
    # 没设登录密码时 web._gate() 直接 return True，整个 /api/* 是敞开的，
    # 包括 /api/export?secrets=1（能一次拖走全部 api_key 明文 + 账号密码 + ck）。
    # 127.0.0.1 自用没问题，但 HOST 一换成 0.0.0.0（Docker 默认）就是公开数据了。
    try:
        locked = web.auth.enabled()
    except Exception:
        locked = False
    if not locked:
        loopback = host in ("127.0.0.1", "localhost", "::1")
        print("[!] 未设置登录密码：/api/* 全部开放，"
              "/api/export?secrets=1 可导出全部 api_key 明文 / 账号密码 / ck", flush=True)
        if not loopback:
            print(f"[!] 且 HOST={host} 不是回环 —— 同网段或公网都能直接访问，"
                  "请立刻在页面上设置登录密码", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n[*] 已停止", flush=True)
    finally:
        try:
            gw.POOL.flush_state()
        except Exception:
            pass
        try:
            gw.REQLOG.stop()
        except Exception:
            pass


if __name__ == "__main__":
    main()
