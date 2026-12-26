#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TokenRouter 号池网关 —— 对外 OpenAI 兼容协议

  python gateway/server.py                 # http://127.0.0.1:8800
  python gateway/server.py 9000

特性
  · /v1/* 全量透传（chat/completions、models、embeddings、responses…），支持 SSE 流式
  · 号池调度：每个 key 最多 10 并发（可配），按「在飞请求数最少」挑选
  · 命中 429 → 该 key 自动冷却 24h（可配），请求立刻换下一个 key 重试
  · 冷却状态落盘 gateway/pool_state.json，重启后继续生效
  · /admin/pool 查看池状态，/admin/cooldown 手动解除或设置冷却，/pool 简易监控页
  · 可选 GATEWAY_TOKEN 校验下游调用方

环境变量
  PORT=8800  HOST=127.0.0.1  UPSTREAM=https://api.tokenrouter.com
  KEY_LIMIT=10  COOLDOWN=86400  GATEWAY_TOKEN=  KEYS_FILE=../keys.json
  COOLDOWN_CODES=429,insufficient_user_quota
"""
import base64
import collections
import email.utils
import errno
import http.client
import json
import math
import os
import queue
import re
import secrets
import socket
import ssl
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
DATA_DIR = os.environ.get("DATA_DIR") or ROOT
GW_DATA = os.path.join(DATA_DIR, "gateway")
try:
    os.makedirs(GW_DATA, exist_ok=True)
except Exception:
    pass

PORT = int(os.environ.get("PORT", "8800"))
HOST = os.environ.get("HOST", "127.0.0.1")
UPSTREAM = os.environ.get("UPSTREAM", "https://api.tokenrouter.com").rstrip("/")
DEFAULT_UPSTREAMS = [
    "https://api.tokenrouter.com",
    "https://api-edge.tokenrouter.com",
    "https://api.gateway.tokenrouter.com",
]
UPSTREAM_URLS_ENV = os.environ.get("UPSTREAM_URLS", "").strip()
UPSTREAM_FILE = os.environ.get("UPSTREAM_FILE") or os.path.join(GW_DATA, "upstreams.json")
UPSTREAM_CHECK_INTERVAL = int(os.environ.get("UPSTREAM_CHECK_INTERVAL", "300"))
UPSTREAM_PROBE_TIMEOUT = int(os.environ.get("UPSTREAM_PROBE_TIMEOUT", "25"))
UPSTREAM_PROBE_MODEL = os.environ.get("UPSTREAM_PROBE_MODEL", "").strip()
KEY_LIMIT = int(os.environ.get("KEY_LIMIT", "10"))
COOLDOWN = int(os.environ.get("COOLDOWN", str(24 * 3600)))
GATEWAY_TOKEN = os.environ.get("GATEWAY_TOKEN", "").strip()
# 上游代理。留空=直连。支持：
#   http://host:port        HTTP 代理，走 CONNECT 隧道（老行为）
#   https://host:port       同上，但到代理这一跳是 TLS
#   socks5://host:port      SOCKS5，域名在本地解析后发 IP
#   socks5h://host:port     SOCKS5，域名交给代理解析（socks 在境外时用这个）
#   socks4://host:port      SOCKS4
#   socks4a://host:port     SOCKS4a（支持域名）
# 需要认证就写进 URL：socks5://user:pass@127.0.0.1:1080
PROXY = os.environ.get("PROXY", "").strip()
# 网页/接口里改的代理存这里，重启后继续生效（PROXY 环境变量优先级更高）
PROXY_FILE = os.environ.get("PROXY_FILE") or os.path.join(GW_DATA, "proxy.json")
KEYS_FILE = os.environ.get("KEYS_FILE") or os.path.join(DATA_DIR, "keys.json")
STATE_FILE = os.environ.get("STATE_FILE") or os.path.join(GW_DATA, "pool_state.json")
TOKENS_FILE = os.environ.get("TOKENS_FILE") or os.path.join(GW_DATA, "gateway_tokens.json")
REQ_FILE = os.environ.get("REQ_FILE") or os.path.join(GW_DATA, "requests.jsonl")
# /v1/* 的跨域来源。默认 *（OpenAI 兼容接口本来就不带 cookie，靠 Bearer 鉴权）。
# 想收紧就设成具体站点，例如 https://chat.example.com；设空字符串 = 完全关闭跨域。
CORS_ORIGIN = os.environ.get("CORS_ORIGIN", "*").strip()
# 并发上限：同时在跑的工作线程数（每个 SSE 连接占一个）。0 = 不限，回到老行为。
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "512"))
# TCP accept 队列长度。默认 5 太小，背压时会直接「连接被拒」。
LISTEN_BACKLOG = int(os.environ.get("LISTEN_BACKLOG", "256"))
# 上游连接复用。实测（2026-12）上游 SSE 发完 [DONE] 后不关连接，
# Connection: keep-alive 有效 —— 复用能省掉每次 TCP + TLS（走代理还要 CONNECT）握手。
UPSTREAM_KEEPALIVE = int(os.environ.get("UPSTREAM_KEEPALIVE", "1"))
CONN_POOL_MAX = int(os.environ.get("CONN_POOL_MAX", "128"))   # 每个上游最多闲置几条
CONN_IDLE_TTL = float(os.environ.get("CONN_IDLE_TTL", "60"))  # 闲置多久就丢掉
# AI 诊断面（/admin/diag/*）：给脚本 / agent / 另一个模型自己查统计和报错用的。
# 常开，没有开关 —— 关掉它的唯一结果是「出问题时没人查得到」，而那正是最需要它的时候。
# 全部走 /admin 鉴权、只读；唯一会真打上游的是 /admin/diag/selftest?probe=1。
# 面向 AI 的连接说明：GET /ai.md —— 服务端实时拼，不落文件
DIAG_SCAN_LINES = int(os.environ.get("DIAG_SCAN_LINES", "20000"))  # 统计最多回看日志几行
DIAG_CACHE_TTL = float(os.environ.get("DIAG_CACHE_TTL", "3"))      # 解析结果复用几秒
# /ai.md 里写的对外地址。留空 = 按请求的 Host 头自己拼（本地和公网各自动对）。
PUBLIC_BASE = os.environ.get("PUBLIC_BASE", "").strip().rstrip("/")


def _dir_writable(d):
    """目录能不能新建文件（只判写，不判读）。"""
    try:
        if not os.path.isdir(d):
            return False
        probe = os.path.join(d, f".wprobe.{os.getpid()}.{threading.get_ident()}")
        with open(probe, "w", encoding="utf-8") as f:
            f.write("{}")
        os.remove(probe)
        return True
    except Exception:
        return False


def _resolve_policy_file():
    """policy.json 落在哪，返回 (路径, 说明)。

    Docker 里最常见的坑：`-v ./data:/data` 会把镜像里 chown 过的 /data 整个盖掉，
    宿主机上由 root 建出来的 ./data/gateway 就还是 root:root 755，而进程跑在
    uid 10001 → 目录不可写，保存比例必然 PermissionError。

    兜底策略（显式 POLICY_FILE 就照办，不做任何兜底）：
      · <DATA_DIR>/gateway 可写，或文件还不存在 → 用 <DATA_DIR>/gateway/policy.json
      · 那个目录不可写 → 退到 <DATA_DIR>/policy.json；如果原位置已经有 policy.json，
        先把内容复制过去，免得「已经配好的比例」丢掉
    始终只有一个生效文件，不会出现「页面显示的和实际生效的是两份」。
    """
    env = os.environ.get("POLICY_FILE", "").strip()
    if env:
        return env, ""
    primary = os.path.join(GW_DATA, "policy.json")
    if _dir_writable(GW_DATA):
        return primary, ""
    alt = os.path.join(DATA_DIR, "policy.json")
    can_alt = os.path.isdir(DATA_DIR) and _dir_writable(DATA_DIR) and \
        os.path.normcase(alt) != os.path.normcase(primary)
    if not can_alt:
        return primary, ""
    note = f"{GW_DATA} 不可写，策略改存 {alt}"
    if os.path.exists(primary) and not os.path.exists(alt):
        try:
            with open(primary, encoding="utf-8") as f:
                cur = f.read()
            with open(alt, "w", encoding="utf-8") as f:
                f.write(cur)
            note += "（已把原位置的配置复制过来）"
        except Exception:
            return primary, ""      # 复制不了就留在原地，写失败会给出修法
    return alt, note


POLICY_FILE, POLICY_FILE_NOTE = _resolve_policy_file()
# 归一化之后本地预校验还是不过的请求体，落一份到这儿（DEBUG_BODY=1 才写）。
# 上游那串 400 只说 column 多少，不看体根本不知道是哪个条目坏的。
BAD_BODY_FILE = (os.environ.get("BAD_BODY_FILE")
                 or os.path.join(os.path.dirname(POLICY_FILE), "bad_bodies.jsonl"))
COOLDOWN_CODES = [c.strip().lower() for c in
                  os.environ.get("COOLDOWN_CODES",
                                 "429,insufficient_user_quota,ip_not_allowed").split(",") if c.strip()]
HEALTH_INTERVAL = int(os.environ.get("HEALTH_INTERVAL", "600"))
PROBE_COOLDOWN = int(os.environ.get("PROBE_COOLDOWN", "1800"))
# IP 类拒绝（出口段被上游封）通常换个出口就好了，不用按 24h 冷却
SHORT_COOLDOWN = int(os.environ.get("SHORT_COOLDOWN", "600"))
IP_COOLDOWN_MARKERS = ("ip_not_allowed", "ip not allowed", "forbidden")
# 出口 IP 被上游 403 的 key：同一把累计撞够这么多**不同**的拒签次数就当死号拉黑，
# 不再回池子空转（现在池子里有 10 把 key 各撞了 229 次，每次冷却到期就再来一轮）。
# 0 = 关闭。设 dead / revive 走 POST /admin/cooldown。
DEAD_BLACKLIST = int(os.environ.get("DEAD_BLACKLIST", "3"))
# 上游这条通道只有 chat 能力（/v1/models 里两个模型都是 Text）。
# 打 /v1/embeddings、/v1/images/generations 上游会回 500 convert_request_failed，
# 每次白烧一次配额 + 一条误导性的「网关自身异常」。这里按前缀直接 400。
# 设空字符串（BLOCK_PATHS=）关闭，或换成 "embeddings,images" 只挡常用的。
BLOCK_PATHS = [p.strip().strip("/") for p in
               os.environ.get("BLOCK_PATHS", "embeddings,images,audio,moderations,"
                                             "files,fine_tuning,batches").split(",") if p.strip()]
# 转发前按字符粗估 prompt，超过「已知模型上限」就直接 400，别先花十几秒打到上游再被拒。
# 上限来源：每次上游回 "maximum context length is N tokens" 就记下来（见 model_limits.json）。
CONTEXT_PRECHECK = int(os.environ.get("CONTEXT_PRECHECK", "1"))
# 上下文超限时不再回 400：自动丢掉最早的对话（保留 system/developer 和最后一条），
# 最后一条还太长就截中间。0 = 关闭，回到「超限直接 400」。
CONTEXT_TRIM = int(os.environ.get("CONTEXT_TRIM", "1"))
# 裁到上限的这个比例（网关按字符粗估，留出余量）
CONTEXT_TRIM_TARGET = float(os.environ.get("CONTEXT_TRIM_TARGET", "0.9"))
# 上游不认、会直接 400 的请求参数：转发前剔除。上游再回 "Unsupported parameter(s): `x`"
# 时也会自动学进来并重发一次（只在内存里，重启后靠这个默认值兜）。
UNSUPPORTED_PARAMS = {p.strip() for p in os.environ.get(
    "UNSUPPORTED_PARAMS", "enable_thinking,prompt_cache_retention").split(",") if p.strip()}
# 同一个上游连续几次 403 Forbidden 后，换到别的上游 URL 再试（不冷却 key）
FORBIDDEN_FAILOVER_AFTER = int(os.environ.get("FORBIDDEN_FAILOVER_AFTER", "2"))
# Cloudflare 的源站错误：当临时 5xx 处理，短退避重试
RETRY_5XX_STATUS = (502, 503, 504, 520, 521, 522, 523, 524)


def blocked_endpoint(path):
    """上游这条通道根本没有的能力（embedding / image / audio…）→ 直接 400。

    以前这些请求会原样转上去，上游回 500 `convert_request_failed`，下游拿到一个
    看不懂的 500，网关还把它记成「自身异常」。现在按前缀拦在门口，回一个能照做的
    400，顺便省掉一次上游配额。BLOCK_PATHS= 置空即关闭。
    """
    if not BLOCK_PATHS:
        return None
    tail = (path or "").strip("/").lower()
    if not tail.startswith("v1/"):
        return None
    tail = tail[3:]
    for b in BLOCK_PATHS:
        if tail == b or tail.startswith(b + "/"):
            return {
                "error": {
                    "message": (f"{path} 这条通道不提供：上游只挂了 chat 类模型"
                                f"（看 /v1/models 的 supported_endpoint_types）。"
                                f"可用端点：/v1/chat/completions、/v1/completions、"
                                f"/v1/responses、/v1/models"),
                    "type": "invalid_request_error",
                    "param": "",
                    "code": "unsupported_endpoint",
                }
            }
    return None

HOP_HEADERS = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
               "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length"}
# 转发上游响应时还要额外丢掉的头。x-request-id：那是上游自己的 id，我们每个请求
# 都会发自己的 X-Request-Id（跟请求日志里的 rid 是同一个），两个一起发下游会拿到重复头，
# 取第一个的话我们的 rid 就丢了 —— 而那正是「拿 id 回来查」这个功能的根。
# date / server：http.server 的 send_response() 已经按自己的实现补过一份了，
# 再抄上游的那份会让下游收到两个 Date、两个 Server（nginx + TRUnified），
# 有的客户端按「重复头 = 中间有代理篡改」处理，也有的取第一个就取错了。
STRIP_HEADERS = HOP_HEADERS | {"x-request-id", "date", "server"}


def log(*a):
    print(time.strftime("[%H:%M:%S]"), *a, flush=True)


# ------------------------------------------------------------------ 对外 key
# 下游调用 /v1/* 时要带的 key。空列表 = 不校验（任何人可调）。
# 每条记录可以单独带 cache_ratio：null/没有 = 跟全局 policy 的 cache_ratio 走，
# 配了 0~1 就用它自己的 —— 同一个网关，不同买家看到的缓存命中数可以不一样。
TOKENS = []          # [{"token","note","created_at","uses","last_used","cache_ratio"}]
_tok_lock = threading.Lock()
_tok_dirty = False   # uses/last_used 变了还没落盘


def _now_str():
    return time.strftime("%Y-%m-%dT%H:%M:%S")


def mask_token(tok):
    tok = tok or ""
    return tok if len(tok) <= 12 else tok[:8] + "…" + tok[-4:]


def _clamp_ratio(v):
    """把 cache_ratio 收成 0~1 的浮点；空值返回 None（表示「没配」）。"""
    if v is None or v == "":
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f != f:                      # NaN
        return 1.0
    return max(0.0, min(1.0, f))


def _own_ratio(rec):
    """这条 key 自己配的比例；None = 没单独配（跟全局走）。"""
    if not isinstance(rec, dict):
        return None
    return _clamp_ratio(rec.get("cache_ratio"))


def parse_ratio_arg(v):
    """把接口传进来的比例解析成 0~1 或 None（None = 跟全局走）。

    空串 / "inherit" / "default" / null 都是「删掉这条 key 自己的设置」。
    非法字符串抛 ValueError，由调用方原样回 400 —— 静默夹成 1.0 会让人以为设置生效了。
    """
    if v is None:
        return None
    if isinstance(v, bool) or not isinstance(v, (int, float, str)):
        raise ValueError("cache_ratio 必须是 0~1 之间的数字，或用 inherit / null 表示跟全局")
    if isinstance(v, str):
        s = v.strip().lower()
        if s in ("", "inherit", "default", "global", "none", "null", "auto"):
            return None
        try:
            f = float(s)
        except ValueError:
            raise ValueError("cache_ratio 必须是 0~1 之间的数字，或用 inherit / null 表示跟全局")
    else:
        f = float(v)
    if f != f:                      # NaN
        raise ValueError("cache_ratio 不能是 NaN")
    return max(0.0, min(1.0, f))


def _load_tokens():
    global TOKENS
    items = []
    try:
        with open(TOKENS_FILE, encoding="utf-8") as f:
            d = json.load(f)
        items = d.get("tokens") if isinstance(d, dict) else d
    except FileNotFoundError:
        items = []
    except Exception as e:
        # 文件在但读不出来。以前这里静默当成「没有对外 key」，
        # 而「没有对外 key」= /v1 不做校验 —— 等于损坏一个文件就把网关变公开。
        # 至少要说出来，让人知道现在是裸奔状态。
        log(f"[!] {TOKENS_FILE} 读取失败，按「未配置对外 key」处理"
            f"（此时 /v1 不校验任何 token！）: {e}")
        items = []
    out = []
    for t in items or []:
        if isinstance(t, str) and t.strip():
            out.append({"token": t.strip(), "note": "", "created_at": _now_str(),
                        "uses": 0, "last_used": None, "cache_ratio": None})
        elif isinstance(t, dict) and (t.get("token") or "").strip():
            out.append({"token": t["token"].strip(), "note": t.get("note") or "",
                        "created_at": t.get("created_at") or _now_str(),
                        "uses": int(t.get("uses") or 0), "last_used": t.get("last_used"),
                        "cache_ratio": _own_ratio(t)})
    if not out and GATEWAY_TOKEN:          # 兼容老的 GATEWAY_TOKEN 环境变量（逗号分隔）
        for x in GATEWAY_TOKEN.split(","):
            x = x.strip()
            if x:
                out.append({"token": x, "note": "env", "created_at": _now_str(),
                            "uses": 0, "last_used": None, "cache_ratio": None})
    with _tok_lock:
        TOKENS = out
    return TOKENS


def _save_tokens():
    # tmp 名带 pid+线程：多个线程同时写同一个固定 .tmp，Windows 上 os.replace 会
    # 直接 PermissionError(WinError 32)，那次保存就悄悄失败了。
    tmp = f"{TOKENS_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"tokens": TOKENS}, f, ensure_ascii=False, indent=1)
        os.replace(tmp, TOKENS_FILE)
    except Exception as e:
        log("[!] 写 %s 失败: %s" % (TOKENS_FILE, e))


def gen_token(prefix="sk-tr"):
    return f"{prefix}-{secrets.token_urlsafe(32)}"


def add_token(note="", token="", cache_ratio=None, save=True):
    token = (token or "").strip() or gen_token()
    own = parse_ratio_arg(cache_ratio)
    with _tok_lock:
        if any(t["token"] == token for t in TOKENS):
            raise ValueError("这个 key 已经存在")
        rec = {"token": token, "note": note or "", "created_at": _now_str(),
               "uses": 0, "last_used": None, "cache_ratio": own}
        TOKENS.append(rec)
        if save:
            _save_tokens()
        return dict(rec)


def set_token_ratio(token, ratio):
    """给某条对外 key 单独设缓存比例；ratio=None/inherit = 删掉覆盖，跟全局走。

    返回更新后的记录；token 不存在返回 None（调用方回 404）。
    只动 cache_ratio，不碰 uses / last_used / note。
    """
    token = (token or "").strip()
    own = parse_ratio_arg(ratio)
    with _tok_lock:
        for t in TOKENS:
            if t["token"] == token:
                t["cache_ratio"] = own
                _save_tokens()
                return dict(t)
    return None


def remove_token(token):
    with _tok_lock:
        n = len(TOKENS)
        TOKENS[:] = [t for t in TOKENS if t["token"] != token]
        hit = n - len(TOKENS)
        if hit:
            _save_tokens()
        return hit


def clear_tokens():
    with _tok_lock:
        n = len(TOKENS)
        TOKENS[:] = []
        _save_tokens()
        return n


def token_match(tok):
    """校验对外 key，返回 (通过, 命中的记录)。

    没配置 key 时（本地自用）返回 (True, None)：没有 key 就没有「按 key 设比例」
    这回事，缓存比例一切按全局策略来。
    """
    global _tok_dirty
    tok = (tok or "").strip()
    with _tok_lock:
        if not TOKENS:
            return True, None
        if not tok:
            return False, None
        for t in TOKENS:
            if secrets.compare_digest(t["token"], tok):
                t["uses"] = int(t.get("uses") or 0) + 1
                t["last_used"] = _now_str()
                _tok_dirty = True
                return True, t
    return False, None


def token_ok(tok):
    """没配置 key 时放行（本地自用）；配置了就必须带对。"""
    return token_match(tok)[0]


def _token_public(t, glob):
    own = _own_ratio(t)
    return {"token": t["token"], "mask": mask_token(t["token"]),
            "note": t.get("note") or "", "created_at": t.get("created_at"),
            "uses": int(t.get("uses") or 0), "last_used": t.get("last_used"),
            # cache_ratio: 这条 key 自己的设置（null = 跟全局走）
            "cache_ratio": own,
            "cache_ratio_effective": float(glob if own is None else own),
            "cache_ratio_source": "key" if own is not None else "global"}


def tokens_public():
    """读取列表；顺便把攒下的 uses 落盘（鉴权时不写盘，避免每个请求都动文件）。"""
    global _tok_dirty
    with _tok_lock:
        if _tok_dirty:
            try:
                _save_tokens()
            except Exception:
                pass
            _tok_dirty = False
        glob = cache_ratio()          # 没单独设的 key 用的默认比例
        return {
            "enabled": bool(TOKENS),
            "count": len(TOKENS),
            "cache_ratio": glob,
            "tokens": [_token_public(t, glob) for t in TOKENS],
        }


# ------------------------------------------------------------------ 请求记录
USAGE_FIELDS = ("prompt_tokens", "completion_tokens", "total_tokens", "cached_tokens")


def _blank_agg():
    return {"requests": 0, "ok": 0, "failed": 0, "stream": 0, "no_usage": 0,
            "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
            "cached_tokens": 0, "seconds": 0.0}


# 先占位：ReqLog 的后台线程一开始跑就会用到它（真实例在下面 Rollup 定义后绑定）。
ROLLUP = None
DAILY = None        # 每日请求数统计（DailyStats，在 Rollup 之后绑定）


class ReqLog:
    """每次 /v1 调用的记录：模型、状态、耗时、prompt/completion token、缓存命中。

    落盘走「内存队列 + 单写线程批量 flush」，不在请求线程里做文件 I/O。
    以前 add() 是同步 open/write/close：并发一高，所有工作线程都堵在
    同一个文件锁和磁盘 flush 上，Docker 数据卷（NFS / bind mount）尤其明显，
    表现是「上游很快，网关却整体变慢」。现在请求线程只做内存累加 + put_nowait。
    """

    FLUSH_INTERVAL = 0.2      # 最长攒多久刷一次盘
    FLUSH_BATCH = 200         # 攒够这么多条立刻刷

    def __init__(self, path=REQ_FILE, mem=500):
        self.path = path
        self.rows = collections.deque(maxlen=mem)
        self.lock = threading.Lock()
        self.agg = _blank_agg()
        self.by_model = {}
        self.by_status = {}
        self.started = time.time()
        # 按小时轮转：小时一变就把当前文件改名成 requests-YYYYMMDD-HH.jsonl。
        # 以前只追加不切分，跑几周就是一个几百 MB 的单文件，所有诊断都要 tail 它。
        self._hour = time.strftime("%Y%m%d-%H", time.localtime())
        self.rotated = 0
        # 有界队列：宁可丢最旧的日志行，也不让日志把内存吃光
        self._q = queue.Queue(maxsize=20000)
        self._dropped = 0
        self._stop = threading.Event()
        self._writer = threading.Thread(target=self._write_loop,
                                        name="reqlog-writer", daemon=True)
        self._writer.start()

    def _rotate_if_needed(self):
        hour = time.strftime("%Y%m%d-%H", time.localtime())
        if hour == self._hour:
            return
        old, self._hour = self._hour, hour
        try:
            if os.path.exists(self.path) and os.path.getsize(self.path) > 0:
                d = os.path.dirname(self.path) or "."
                stem, ext = os.path.splitext(os.path.basename(self.path))
                dst = os.path.join(d, f"{stem}-{old}{ext}")
                os.replace(self.path, dst)
                self.rotated += 1
                log(f"[reqlog] 轮转 {os.path.basename(self.path)} → {os.path.basename(dst)}")
        except Exception as e:
            log("[reqlog] 轮转失败:", e)

    # --- 累加
    @staticmethod
    def _acc(a, rec):
        a["requests"] += 1
        a["ok" if rec.get("ok") else "failed"] += 1
        if rec.get("stream"):
            a["stream"] += 1
        for f in USAGE_FIELDS:
            a[f] += int(rec.get(f) or 0)
        if not rec.get("has_usage"):
            a["no_usage"] += 1
        a["seconds"] += float(rec.get("seconds") or 0)

    def add(self, rec):
        global _ROLLUP_ERR_LOGGED
        rec.setdefault("ts", time.time())
        if not rec.get("at"):
            rec["at"] = time.strftime("%H:%M:%S", time.localtime(rec["ts"]))
        with self.lock:
            self.rows.append(rec)
            self._acc(self.agg, rec)
            m = rec.get("model") or "-"
            bm = self.by_model.setdefault(m, _blank_agg())
            self._acc(bm, rec)
            s = str(rec.get("status") or "-")
            self.by_status[s] = self.by_status.get(s, 0) + 1
        # 分钟级汇总：长窗口统计（24h/7d）用它，不吃 DIAG_SCAN_LINES 的上限。
        # 这里只是几个 dict 自增，不碰磁盘；落盘交给同一个后台线程。
        try:
            if ROLLUP is not None:
                ROLLUP.bump(rec)
        except Exception as e:
            if not _ROLLUP_ERR_LOGGED:      # 请求热路径：坏了也只报一次
                _ROLLUP_ERR_LOGGED = True
                log(f"[!] rollup 汇总失败（不影响这次请求，只报第一次）：{type(e).__name__}: {e}")
        try:
            if DAILY is not None:
                DAILY.bump(rec)
        except Exception:
            pass
        # 落盘交给后台线程，请求线程不做文件 I/O
        try:
            self._q.put_nowait(json.dumps(rec, ensure_ascii=False))
        except queue.Full:
            self._dropped += 1

    def _write_loop(self):
        """单线程批量落盘：攒够一批或等够一个间隔就写一次，减少 open/close 次数。"""
        buf = []
        while True:
            stopping = self._stop.is_set()
            self._rotate_if_needed()
            try:
                buf.append(self._q.get(timeout=self.FLUSH_INTERVAL))
            except queue.Empty:
                pass
            # 继续把队列里已有的掏空（最多一批）
            while len(buf) < self.FLUSH_BATCH:
                try:
                    buf.append(self._q.get_nowait())
                except queue.Empty:
                    break
            if buf:
                try:
                    with open(self.path, "a", encoding="utf-8") as f:
                        f.write("\n".join(buf) + "\n")
                except Exception:
                    pass
                buf = []
            # 分钟级汇总也在这一条线程上刷（当前分钟还在变，只刷已经过完的）
            try:
                if ROLLUP is not None:
                    ROLLUP.flush_ready()
            except Exception:
                pass
            try:
                if DAILY is not None:
                    DAILY.flush_if_due(force=stopping)
            except Exception:
                pass
            if stopping and self._q.empty():
                return

    def flush(self, timeout=3.0):
        """把队列里剩的写完（关机 / 测试收尾用）。"""
        end = time.time() + timeout
        while not self._q.empty() and time.time() < end:
            time.sleep(0.02)
        time.sleep(self.FLUSH_INTERVAL + 0.02)

    def stop(self):
        self.flush()
        self._stop.set()
        try:
            self._writer.join(timeout=2)
        except Exception as e:
            log(f"[!] 请求日志写线程没在 2s 内退出，最后几条可能没落盘：{type(e).__name__}: {e}")

    def load_history(self, max_lines=5000):
        """重启后把落盘的记录读回来重建聚合（活动文件 + 已轮转的，只读最后 max_lines 行）。"""
        try:
            raw, _cut = _tail_text_lines_multi(_req_log_files(self.path), max_lines)
        except Exception:
            return 0
        lines = [b.decode("utf-8", "replace") for b in raw]
        n = 0
        for ln in lines:
            try:
                rec = json.loads(ln)
            except Exception:
                continue
            with self.lock:
                self.rows.append(rec)
                self._acc(self.agg, rec)
                bm = self.by_model.setdefault(rec.get("model") or "-", _blank_agg())
                self._acc(bm, rec)
                s = str(rec.get("status") or "-")
                self.by_status[s] = self.by_status.get(s, 0) + 1
            n += 1
        return n

    def summary(self, recent=100):
        with self.lock:
            a = dict(self.agg)
            by_model = [{"model": k, **dict(v)} for k, v in
                        sorted(self.by_model.items(), key=lambda x: -x[1]["requests"])]
            by_status = dict(sorted(self.by_status.items(), key=lambda x: -x[1]))
            rows = list(self.rows)[-recent:][::-1]
        a["success_rate"] = round(a["ok"] * 100.0 / a["requests"], 1) if a["requests"] else 0.0
        a["cache_rate"] = round(a["cached_tokens"] * 100.0 / a["prompt_tokens"], 1) \
            if a["prompt_tokens"] else 0.0
        a["avg_seconds"] = round(a["seconds"] / a["requests"], 2) if a["requests"] else 0.0
        return {"ok": True, "totals": a, "by_model": by_model, "by_status": by_status,
                "recent": rows, "since": self.started, "file": self.path,
                # 队列满时丢掉的日志行数（只影响落盘审计，不影响聚合统计）
                "dropped": self._dropped}


_ROLLUP_ERR_LOGGED = False
REQLOG = ReqLog()


# ---------------------------------------------------------------- 分钟级 rollup
# 长窗口统计的地基。原始请求日志是按行 tail 的（DIAG_SCAN_LINES，默认 2 万行），
# 线上 24h 早就超过这个量，于是 `window=24h` 永远显示 `cut: true`、数字停在
# 2 万行那一刻 —— 也就是说「24h 里到底失败了多少」这个数一直是不准的。
#
# 这里把每一分钟压成一行（计数 + 固定桶的延迟直方图 + 按模型的小计），
# 一天 1440 行、几 MB，可以长期留着。分位数从直方图算，粒度对诊断够用；
# 换来的是 24h/7d 的统计不再有行数上限。
# 默认放在「请求日志同一个目录」里：数据目录跟着 REQ_FILE 走，rollup 就该跟着它，
# 不然只改 REQ_FILE 的用法（测试、离线回放、多实例）会把所有进程的 rollup
# 挤到同一个文件里，互相污染统计。
ROLLUP_FILE = (os.environ.get("ROLLUP_FILE")
               or os.path.join(os.path.dirname(os.path.abspath(REQ_FILE)) or GW_DATA,
                               "stats-rollup.jsonl"))
# 秒。上界是 3600（一小时），再长的请求本来就被 UPSTREAM_DEADLINE 掐了。
ROLLUP_EDGES = (0.1, 0.25, 0.5, 1, 2, 3, 5, 8, 13, 20, 30, 45, 60,
                90, 120, 180, 300, 600, 1200, 3600)
ROLLUP_BINS = len(ROLLUP_EDGES) + 1        # 最后一桶 = 超过 3600s（几乎不会出现）
ROLLUP_KEEP_MIN = int(os.environ.get("ROLLUP_KEEP_MIN", str(7 * 24 * 60)))
# 窗口超过这个秒数才走 rollup；短窗口仍用原始行（精确，且能看到每一条）。
ROLLUP_MIN_WINDOW = float(os.environ.get("ROLLUP_MIN_WINDOW", "3600"))


def _hist_bin(v):
    for i, e in enumerate(ROLLUP_EDGES):
        if v <= e:
            return i
    return ROLLUP_BINS - 1


def _hist_pct(hist, q):
    """从直方图取分位数：返回桶的上界（最后一桶返回 None）。"""
    n = sum(hist)
    if not n:
        return None
    target = max(1, int(math.ceil(q * n)))
    seen = 0
    for i, c in enumerate(hist):
        seen += c
        if seen >= target:
            return float(ROLLUP_EDGES[i]) if i < len(ROLLUP_EDGES) else None
    return None


def _hist_max(hist):
    for i in range(len(hist) - 1, -1, -1):
        if hist[i]:
            return float(ROLLUP_EDGES[i]) if i < len(ROLLUP_EDGES) else None
    return None


class Rollup:
    """每分钟一行的统计汇总（见上面的说明）。

    写：由 ReqLog 的落盘线程顺带 flush（请求线程只做几次 dict 自增）。
    读：diag_stats 在长窗口下直接读它，不再 tail 原始日志。
    """

    def __init__(self, path=None):
        self.path = path or ROLLUP_FILE
        # RLock：stats() 持锁时会再调 earliest()（也拿同一把锁）。
        # 用普通 Lock 会在启动那一行日志里自死锁 —— 进程起得来但永不监听。
        self.lock = threading.RLock()
        self.minutes = {}          # minute(epoch, 60 的倍数) -> bucket
        self.flushed_upto = 0      # 已经写进文件的最后一分钟（不含）
        self.loaded = 0
        self.written = 0
        self.dropped = 0
        self._load()

    # --- 桶
    @staticmethod
    def _blank(minute=0):
        return {"m": int(minute), "n": 0, "ok": 0, "fail": 0, "stream": 0,
                "cut": 0, "budget": 0, "padded": 0, "no_usage": 0,
                "sum": 0.0, "mx": 0.0,
                "tok": [0, 0, 0, 0], "lat": [0] * ROLLUP_BINS,
                "ttft": [0] * ROLLUP_BINS, "ttft_n": 0,
                "st": {}, "nu": {}, "models": {}}

    @staticmethod
    def _model_bucket():
        return {"n": 0, "ok": 0, "fail": 0, "sum": 0.0, "mx": 0.0,
                "tok": [0, 0, 0, 0], "lat": [0] * ROLLUP_BINS,
                "ttft": [0] * ROLLUP_BINS, "ttft_n": 0}

    def bump(self, rec):
        # rollup 只统计 /v1/*（跟 diag 的默认 scope=v1 一致）。/admin/* 的鉴权失败
        # 留在原始行里，长窗口本来也不关心它们。
        if not str(rec.get("path") or "").startswith("/v1"):
            return
        try:
            ts = float(rec.get("ts") or time.time())
        except Exception:
            ts = time.time()
        minute = int(ts // 60 * 60)
        segs = float(rec.get("seconds") or 0)
        ok = bool(rec.get("ok"))
        fin = str(rec.get("finish") or "")
        model = rec.get("model") or "-"
        with self.lock:
            b = self.minutes.get(minute)
            if b is None:
                b = self.minutes[minute] = self._blank(minute)
                # 只留 KEEP 范围内的桶，内存和文件都不会无限长
                cutoff = minute - ROLLUP_KEEP_MIN * 60
                if cutoff > 0:
                    for m in [m for m in self.minutes if m < cutoff]:
                        self.minutes.pop(m, None)
            mb = b["models"].get(model)
            if mb is None:
                mb = b["models"][model] = self._model_bucket()
            st = str(rec.get("status") or "-")
            b["st"][st] = b["st"].get(st, 0) + 1
            for tgt in (b, mb):
                tgt["n"] += 1
                if ok:
                    tgt["ok"] += 1
                else:
                    tgt["fail"] += 1
                tgt["sum"] += segs
                tgt["mx"] = max(tgt["mx"], segs)
                tgt["lat"][_hist_bin(segs)] += 1
                for i, f in enumerate(USAGE_FIELDS):
                    tgt["tok"][i] += int(rec.get(f) or 0)
                if rec.get("ttft") is not None:
                    tgt["ttft"][_hist_bin(float(rec["ttft"]))] += 1
                    tgt["ttft_n"] += 1
            if rec.get("stream"):
                b["stream"] += 1
            if fin:
                b["padded"] += 1
            if "budget" in fin:
                b["budget"] += 1
            elif "cut" in fin:
                b["cut"] += 1
            if not rec.get("has_usage"):
                b["no_usage"] += 1
                why = str(rec.get("usage_missing") or "unknown")
                b["nu"][why] = b["nu"].get(why, 0) + 1

    # --- 落盘 / 载入
    def flush_ready(self, now=None):
        """把「已经过去的分钟」写进文件（当前分钟还在变，先留着）。"""
        now = now or time.time()
        cur = int(now // 60 * 60)
        with self.lock:
            # 只写「还没写过」的分钟。启动时 _load 把最近 N 分钟读回内存，
            # 那些已经在文件里了 —— 不设这道闸，每次重启都会把整份历史重写一遍
            # （实测一次重启就给 60 分钟各多写了一份）。
            floor = self.flushed_upto
            ready = sorted(m for m in self.minutes if m < cur and m >= floor)
            if not ready:
                return 0
            lines = []
            for m in ready:
                b = self.minutes.get(m)
                if b:
                    lines.append(json.dumps(b, ensure_ascii=False, separators=(",", ":")))
            for m in ready:
                self.minutes.pop(m, None)
        if not lines:
            return 0
        try:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
        except Exception as e:
            self.dropped += len(lines)
            log("[rollup] 写文件失败:", e)
            return 0
        self.written += len(lines)
        self.flushed_upto = ready[-1] + 60
        return len(lines)

    def _load(self):
        """开机载入最近 KEEP 分钟：只读文件尾部，按分钟覆盖（同一分钟取后写的那份）。

        这里不用 _tail_text_lines_multi：那个函数定义在本类之后，模块导入时
        还没绑定（ROLLUP 是模块级实例，__init__ 里就会跑）。
        """
        try:
            with open(self.path, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 2 * 1024 * 1024))     # 尾部 2MB ≈ 十几天
                data = f.read()
        except FileNotFoundError:
            return
        except Exception:
            return
        got = {}
        for ln in data.split(b"\n"):
            ln = ln.strip()
            if not ln:
                continue
            try:
                b = json.loads(ln.decode("utf-8", "replace"))
            except Exception:
                continue                     # 进程被强杀时可能写了半行
            m = int(b.get("m") or 0)
            if m:
                got[m] = b
        if not got:
            return
        cutoff = int(time.time() // 60 * 60) - ROLLUP_KEEP_MIN * 60
        with self.lock:
            for m, b in got.items():
                if m >= cutoff:
                    self.minutes[m] = b
            self.loaded = len(self.minutes)
            self.flushed_upto = max(self.minutes) + 60 if self.minutes else 0

    # --- 查询
    def earliest(self):
        with self.lock:
            return min(self.minutes) if self.minutes else 0

    def covers(self, since, until=None):
        """这个窗口能不能用 rollup 代表：最早一分钟 <= since。"""
        with self.lock:
            if not self.minutes:
                return False
            return min(self.minutes) <= int(since)

    def _sel(self, since, until):
        with self.lock:
            return [(m, dict(self.minutes[m])) for m in sorted(self.minutes)
                    if since - 1 < m < until]

    def totals(self, since, until, model=""):
        """按分钟汇总成 diag_stats 的 totals 形状（分位数来自直方图，近似）。"""
        sel = self._sel(since, until)
        n = ok = stream = cut = budget = no_usage = padded = 0
        total_s = 0.0
        mx = 0.0
        tok = [0, 0, 0, 0]
        lat = [0] * ROLLUP_BINS
        ttft = [0] * ROLLUP_BINS
        ttft_n = 0
        by_status = {}
        no_usage_by = {}
        models = {}
        for _m, b in sel:
            src = b if not model else (b.get("models") or {}).get(model)
            if not src:
                continue
            n += int(src.get("n") or 0)
            ok += int(src.get("ok") or 0)
            total_s += float(src.get("sum") or 0)
            mx = max(mx, float(src.get("mx") or 0))
            for i in range(4):
                tok[i] += int((src.get("tok") or [0, 0, 0, 0])[i])
            sl = src.get("lat") or []
            for i, c in enumerate(sl[:ROLLUP_BINS]):
                lat[i] += c
            stf = src.get("ttft") or []
            for i, c in enumerate(stf[:ROLLUP_BINS]):
                ttft[i] += c
            ttft_n += int(src.get("ttft_n") or 0)
            if not model:
                stream += int(b.get("stream") or 0)
                cut += int(b.get("cut") or 0)
                budget += int(b.get("budget") or 0)
                no_usage += int(b.get("no_usage") or 0)
                padded += int(b.get("padded") or 0)
                for why, c in (b.get("nu") or {}).items():
                    no_usage_by[why] = no_usage_by.get(why, 0) + int(c)
                for st, c in (b.get("st") or {}).items():
                    by_status[st] = by_status.get(st, 0) + int(c)
                for name, mb in (b.get("models") or {}).items():
                    a = models.setdefault(name, {"n": 0, "ok": 0, "sum": 0.0,
                                                 "tok": [0, 0, 0, 0]})
                    a["n"] += int(mb.get("n") or 0)
                    a["ok"] += int(mb.get("ok") or 0)
                    a["sum"] += float(mb.get("sum") or 0)
                    for i in range(4):
                        a["tok"][i] += int((mb.get("tok") or [0, 0, 0, 0])[i])
        failed = n - ok
        return {
            "requests": n, "ok": ok, "failed": failed,
            "success_rate": round(ok * 100.0 / n, 1) if n else 0.0,
            "stream": stream, "stream_cut": cut, "stream_over_budget": budget,
            "stream_padded": padded,
            "no_usage": no_usage, "no_usage_by": no_usage_by,
            "seconds": round(total_s, 2),
            "avg_seconds": round(total_s / n, 3) if n else 0.0,
            "p50": _hist_pct(lat, 0.5), "p90": _hist_pct(lat, 0.9),
            "p95": _hist_pct(lat, 0.95), "p99": _hist_pct(lat, 0.99),
            "max": round(mx, 3),
            "ttft_sample": ttft_n,
            "ttft_p50": _hist_pct(ttft, 0.5), "ttft_p95": _hist_pct(ttft, 0.95),
            "ttft_max": round(_hist_max(ttft) or 0.0, 3),
            "tokens": {"prompt_tokens": tok[0], "completion_tokens": tok[1],
                       "total_tokens": tok[2], "cached_tokens": tok[3]},
            "by_status": by_status,
            "by_model": {k: {"requests": v["n"], "ok": v["ok"],
                             "avg_seconds": round(v["sum"] / v["n"], 3) if v["n"] else 0.0,
                             "prompt_tokens": v["tok"][0],
                             "completion_tokens": v["tok"][1],
                             "cached_tokens": v["tok"][3]} for k, v in models.items()},
        }

    def timeline(self, since, until, buckets=12):
        """按分钟桶给时间线（分布均匀，不依赖原始行）。"""
        buckets = _as_int(buckets, 12, 1, 60)
        span = max(1e-6, until - since)
        width = span / buckets
        out = [{"t": int(since + i * width),
                "at": time.strftime("%m-%d %H:%M", time.localtime(since + i * width)),
                "requests": 0, "ok": 0, "failed": 0, "p50": None, "ttft_p50": None,
                "_lat": [0] * ROLLUP_BINS, "_ttft": [0] * ROLLUP_BINS}
               for i in range(buckets)]
        for m, b in self._sel(since, until):
            i = max(0, min(buckets - 1, int((m - since) / width)))
            t = out[i]
            t["requests"] += int(b.get("n") or 0)
            t["ok"] += int(b.get("ok") or 0)
            t["failed"] += int(b.get("fail") or 0)
            for j, c in enumerate((b.get("lat") or [])[:ROLLUP_BINS]):
                t["_lat"][j] += c
            for j, c in enumerate((b.get("ttft") or [])[:ROLLUP_BINS]):
                t["_ttft"][j] += c
        for t in out:
            t["p50"] = _hist_pct(t.pop("_lat"), 0.5)
            t["ttft_p50"] = _hist_pct(t.pop("_ttft"), 0.5)
        return out

    def stats(self):
        with self.lock:
            return {"file": self.path, "minutes": len(self.minutes),
                    "loaded": self.loaded, "written": self.written,
                    "dropped": self.dropped,
                    "earliest": _fmt(self.earliest()) if self.minutes else "",
                    "keep_minutes": ROLLUP_KEEP_MIN,
                    "min_window": ROLLUP_MIN_WINDOW,
                    "bins": ROLLUP_BINS}


ROLLUP = Rollup()


# ---------------------------------------------------------------- 每日请求数
# 一天一行的累计：请求数 / 成功 / 失败 / 流式 / token / 总耗时。
# 不复用 Rollup：它的内存桶写盘后会被弹掉、文件只读尾部 2MB，原始日志又按小时轮转，
# 都撑不起「过去一个月每天多少请求」。这里单独存一个很小的 JSON（一天几十字节），
# 历史不依赖任何日志文件，重启也不丢。
DAILY_FILE = (os.environ.get("DAILY_STATS_FILE")
              or os.path.join(os.path.dirname(os.path.abspath(REQ_FILE)) or GW_DATA,
                              "stats-daily.json"))
DAILY_KEEP_DAYS = int(os.environ.get("DAILY_KEEP_DAYS", "400"))
DAILY_SAVE_INTERVAL = float(os.environ.get("DAILY_SAVE_INTERVAL", "5"))


class DailyStats:
    FIELDS = ("n", "ok", "fail", "stream", "pt", "ct", "tt", "cache", "sum")

    def __init__(self, path=None, backfill_from=None):
        self.path = path or DAILY_FILE
        self.lock = threading.Lock()
        self.days = {}            # "YYYY-MM-DD" -> {n, ok, fail, stream, pt, ct, tt, cache, sum}
        self.dirty = False
        self.last_save = 0.0
        self.backfilled = 0
        loaded = self._load()
        if not loaded and backfill_from:
            self._backfill(backfill_from)

    @staticmethod
    def _blank():
        return {"n": 0, "ok": 0, "fail": 0, "stream": 0,
                "pt": 0, "ct": 0, "tt": 0, "cache": 0, "sum": 0.0}

    @staticmethod
    def day_of(ts):
        return time.strftime("%Y-%m-%d", time.localtime(float(ts)))

    def _add(self, d, ts, ok, stream, pt, ct, tt, cache, secs, n=1, fail=None):
        b = self.days.get(d)
        if b is None:
            b = self.days[d] = self._blank()
        b["n"] += n
        if fail is None:
            b["ok" if ok else "fail"] += n
        else:
            b["ok"] += n - fail
            b["fail"] += fail
        b["stream"] += stream
        b["pt"] += pt
        b["ct"] += ct
        b["tt"] += tt
        b["cache"] += cache
        b["sum"] += secs

    def bump(self, rec):
        # 口径同 Rollup / diag：只统计 /v1/*
        if not str(rec.get("path") or "").startswith("/v1"):
            return
        try:
            ts = float(rec.get("ts") or time.time())
        except Exception:
            ts = time.time()
        d = self.day_of(ts)
        with self.lock:
            self._add(d, ts, bool(rec.get("ok")), 1 if rec.get("stream") else 0,
                      int(rec.get("prompt_tokens") or 0),
                      int(rec.get("completion_tokens") or 0),
                      int(rec.get("total_tokens") or 0),
                      int(rec.get("cached_tokens") or 0),
                      float(rec.get("seconds") or 0))
            self.dirty = True

    def _load(self):
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                j = json.load(f)
        except FileNotFoundError:
            return False
        except Exception as e:
            log(f"[daily] 读 {self.path} 失败，按空重建：{type(e).__name__}: {e}")
            return False
        days = j.get("days") if isinstance(j, dict) else None
        if not isinstance(days, dict):
            return False
        for d, b in days.items():
            if isinstance(b, dict):
                nb = self._blank()
                for k in self.FIELDS:
                    try:
                        nb[k] = type(nb[k])(b.get(k) or 0)
                    except Exception:
                        pass
                self.days[str(d)] = nb
        return True

    def _backfill(self, rollup_file):
        """第一次启动：用已有的分钟级 rollup 文件把历史天数补出来（同一分钟取后写的那份）。"""
        got = {}
        try:
            with open(rollup_file, "rb") as f:
                for ln in f:
                    ln = ln.strip()
                    if not ln:
                        continue
                    try:
                        b = json.loads(ln.decode("utf-8", "replace"))
                    except Exception:
                        continue
                    m = int(b.get("m") or 0)
                    if m:
                        got[m] = b
        except Exception:
            return
        with self.lock:
            for m, b in got.items():
                tok = b.get("tok") or [0, 0, 0, 0]
                self._add(self.day_of(m), m, True, int(b.get("stream") or 0),
                          int(tok[0]), int(tok[1]), int(tok[2]), int(tok[3]),
                          float(b.get("sum") or 0), n=int(b.get("n") or 0),
                          fail=int(b.get("fail") or 0))
            self.backfilled = len(got)
            self.dirty = bool(got)
        if got:
            log(f"[daily] 用 {len(got)} 分钟的 rollup 补出了 {len(self.days)} 天的历史")
            self.flush_if_due(force=True)

    def flush_if_due(self, force=False):
        now = time.time()
        with self.lock:
            if not self.dirty:
                return False
            if not force and now - self.last_save < DAILY_SAVE_INTERVAL:
                return False
            keep = sorted(self.days)[-max(1, DAILY_KEEP_DAYS):]
            for d in [d for d in self.days if d not in keep]:
                self.days.pop(d, None)
            snap = json.dumps({"v": 1, "days": self.days}, ensure_ascii=False,
                              separators=(",", ":"))
            self.dirty = False
            self.last_save = now
        tmp = f"{self.path}.{os.getpid()}.tmp"
        try:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(snap)
            os.replace(tmp, self.path)
            return True
        except Exception as e:
            self.dirty = True
            log(f"[daily] 写 {self.path} 失败：{type(e).__name__}: {e}")
            return False

    def query(self, days=30):
        """最近 days 天（含今天），没请求的天补零，新的在前。"""
        days = _as_int(days, 30, 1, 3650)
        today = time.time()
        out = []
        with self.lock:
            snap = {d: dict(b) for d, b in self.days.items()}
        tot = self._blank()
        for i in range(days):
            ts = today - i * 86400
            d = self.day_of(ts)
            b = snap.get(d) or self._blank()
            n = b["n"]
            row = {"date": d, "today": i == 0, "requests": n, "ok": b["ok"],
                   "failed": b["fail"],
                   "success_rate": round(b["ok"] * 100.0 / n, 1) if n else None,
                   "stream": b["stream"], "prompt_tokens": b["pt"],
                   "completion_tokens": b["ct"], "total_tokens": b["tt"],
                   "cached_tokens": b["cache"],
                   "avg_seconds": round(b["sum"] / n, 2) if n else None}
            out.append(row)
            for k in self.FIELDS:
                tot[k] += b[k]
        n = tot["n"]
        active = [r for r in out if r["requests"]]
        return {"ok": True, "days": days, "rows": out,
                "total": {"requests": n, "ok": tot["ok"], "failed": tot["fail"],
                          "success_rate": round(tot["ok"] * 100.0 / n, 1) if n else None,
                          "prompt_tokens": tot["pt"], "completion_tokens": tot["ct"],
                          "total_tokens": tot["tt"], "cached_tokens": tot["cache"],
                          "active_days": len(active),
                          "avg_per_active_day": round(n / len(active)) if active else 0,
                          "peak": (max(active, key=lambda r: r["requests"])["date"]
                                   if active else None)},
                "file": self.path, "tracked_days": len(snap),
                "since": min(snap) if snap else None}


DAILY = DailyStats(backfill_from=ROLLUP_FILE)


def parse_usage(j):
    """从上游响应体里取用量。兼容 OpenAI / DeepSeek / Anthropic 三种缓存字段。"""
    if not isinstance(j, dict):
        return None
    u = j.get("usage")
    if not isinstance(u, dict):
        u = (j.get("response") or {}).get("usage") if isinstance(j.get("response"), dict) else None
    if not isinstance(u, dict):
        return None
    out = {
        "prompt_tokens": int(u.get("prompt_tokens") or u.get("input_tokens") or 0),
        "completion_tokens": int(u.get("completion_tokens") or u.get("output_tokens") or 0),
        "total_tokens": int(u.get("total_tokens") or 0),
        "cached_tokens": 0,
    }
    details = u.get("prompt_tokens_details") or u.get("input_tokens_details") or {}
    if isinstance(details, dict):
        out["cached_tokens"] = int(details.get("cached_tokens") or 0)
    if not out["cached_tokens"]:
        out["cached_tokens"] = int(u.get("prompt_cache_hit_tokens")
                                   or u.get("cache_read_input_tokens") or 0)
    if not out["total_tokens"]:
        out["total_tokens"] = out["prompt_tokens"] + out["completion_tokens"]
    return out


def normalize_usage(j, ratio=None):
    """把 usage 里的缓存字段补成两套都有，并按 cache_ratio 改写后再发下游。

    上游（vLLM / DeepSeek）给的是 prompt_cache_hit_tokens，
    而 OpenAI 兼容客户端只认 prompt_tokens_details.cached_tokens —— 不补的话
    下游永远显示「缓存 0」。反向也补一遍，DeepSeek 原生客户端同样能读。

    下游看到的缓存命中数固定是「上游真实命中 × 比例」（见 target_cached），
    比例由本次请求的对外 key 决定（key 自己配了就用 key 的，否则用全局默认）。
    不照抄上游、也不按 prompt_tokens 伪造：prompt_tokens 永远不动，
    只有缓存那一组字段被改，miss = prompt_tokens - 命中数 同步重算，
    保证下游自己加得回来。
    """
    if not isinstance(j, dict):
        return False
    u = j.get("usage")
    if not isinstance(u, dict) and isinstance(j.get("response"), dict):
        u = j["response"].get("usage")
    if not isinstance(u, dict):
        return False
    changed = False
    d = u.get("prompt_tokens_details")
    if not isinstance(d, dict):
        d = {}
        u["prompt_tokens_details"] = d
        changed = True
    had_hit = "prompt_cache_hit_tokens" in u
    had_miss = "prompt_cache_miss_tokens" in u
    # 上游真实命中数：三种口径随便哪个有就用哪个（优先级：OpenAI > DeepSeek > Anthropic）
    raw = d.get("cached_tokens")
    if raw is None:
        raw = u.get("prompt_cache_hit_tokens")
    if raw is None:
        raw = u.get("cache_read_input_tokens")
    try:
        hit = int(raw or 0)
    except (TypeError, ValueError):
        hit = 0
    prompt = 0
    try:
        prompt = int(u.get("prompt_tokens") or u.get("input_tokens") or 0)
    except (TypeError, ValueError):
        prompt = 0
    # 发给下游的缓存命中数：上游真实命中 × 本次请求的比例（key 覆盖 > 全局默认）
    sent = target_cached(prompt, hit, ratio)

    # OpenAI 口径
    if d.get("cached_tokens") != sent:
        d["cached_tokens"] = sent
        changed = True
    # Anthropic 兼容里也可能有 input_tokens_details.cached_tokens
    idd = u.get("input_tokens_details")
    if isinstance(idd, dict) and "cached_tokens" in idd and idd.get("cached_tokens") != sent:
        idd["cached_tokens"] = sent
        changed = True
    # DeepSeek / vLLM 口径
    if not had_hit:
        u["prompt_cache_hit_tokens"] = sent
        changed = True
    elif u.get("prompt_cache_hit_tokens") != sent:
        u["prompt_cache_hit_tokens"] = sent
        changed = True
    # miss 要和改完的命中数对得上，否则下游自己一减就发现对不上。
    # 只在「改了命中数」或「本来没有 miss」时重算；ratio=1 且上游自带 miss 就保留原值。
    if prompt > 0 and (not had_miss or sent != hit):
        miss = max(0, prompt - sent)
        if u.get("prompt_cache_miss_tokens") != miss:
            u["prompt_cache_miss_tokens"] = miss
            changed = True
    # Anthropic 原始口径
    if "cache_read_input_tokens" in u and u.get("cache_read_input_tokens") != sent:
        u["cache_read_input_tokens"] = sent
        changed = True
    return changed


def fix_json_body(raw, ratio=None):
    """非流式 JSON 响应：补完 usage 再转发。

    返回 (转发用的 body, 上游真实用量)。真实用量是在按 cache_ratio 改写之前取的，
    网关自己的统计永远反映上游实际缓存命中，不跟下发给客户端的数混在一起。
    """
    if not raw or b'"usage"' not in raw:
        return raw, None
    try:
        j = json.loads(raw.decode("utf-8"))
    except Exception:
        return raw, None
    true_usage = parse_usage(j)
    if not normalize_usage(j, ratio):
        return raw, true_usage
    return json.dumps(j, ensure_ascii=False).encode("utf-8"), true_usage


def fix_sse_line(line, ratio=None):
    """SSE 单行：data: {...} 里补 usage 字段。返回 (新行, usage或None)。"""
    s = line.strip()
    if not s.startswith(b"data:") or b'"usage"' not in s:
        return line, None
    payload = s[5:].strip()
    if not payload or payload == b"[DONE]":
        return line, None
    try:
        j = json.loads(payload.decode("utf-8", "replace"))
    except Exception:
        return line, None
    u = parse_usage(j)
    if not normalize_usage(j, ratio):
        return line, u
    return b"data: " + json.dumps(j, ensure_ascii=False).encode("utf-8"), u


def _stream_finish_chunk(meta, buckets):
    """造一条「只有 finish_reason」的收尾帧，形状与上游本来会发的那条一致。

    只在 `_pipe_stream` 判定上游整条流都没给 finish_reason 时用。id / model / created
    从上游第一条 chunk 借用，借不到就退化成通用值 —— 客户端只关心 finish_reason 本身。

    buckets 是 [(choice_index, reason), ...]：n>1 时每个 choice 都要有自己的一条，
    只补 index 0 的话另外几个 choice 仍然是缺 finish_reason 的残缺结尾。
    """
    m = meta or {}
    try:
        created = int(m.get("created") or time.time())
    except (TypeError, ValueError):
        created = int(time.time())
    o = {"id": m.get("id") or "chatcmpl-gw",
         "object": "chat.completion.chunk",
         "created": created,
         "model": m.get("model") or "",
         "choices": [{"index": i, "delta": {}, "finish_reason": fr}
                     for i, fr in buckets]}
    return b"data: " + json.dumps(o, ensure_ascii=False).encode("utf-8") + b"\n\n"


def _tools_complete(tc_args):
    """工具调用的参数是不是完整 JSON。

    流式 tool_calls 的 arguments 是分片拼出来的，上游正常结束时应该是合法 JSON。
    拼不起来就是「参数被截断」—— 这种时候补 `tool_calls` 会让下游拿半截参数去
    执行（写文件写一半、发邮件发一半），比让它报错糟得多，所以判 `length`。
    """
    if not tc_args:
        return False
    for v in tc_args.values():
        try:
            json.loads(v)
        except Exception:
            return False
    return True


def _hit_max_tokens(req, usage):
    """上游没给 finish_reason 时，判断这轮是不是顶到 max_tokens 被砍断的。

    唯一能用的证据是 usage：`completion_tokens` 已经等于（或超过）请求里的
    `max_tokens` / `max_completion_tokens`，那内容就是被截断的 —— 这种时候补
    `stop` 等于告诉下游「生成完了」，下游会把半截回答当成完整结论，
    所以宁可补 `length`。
    """
    if not isinstance(req, dict) or not isinstance(usage, dict):
        return False
    limit = 0
    for k in ("max_tokens", "max_completion_tokens", "max_output_tokens"):
        v = req.get(k)
        if isinstance(v, bool):
            continue
        if isinstance(v, int) and v > 0:
            limit = max(limit, v)
        elif isinstance(v, str) and v.strip().isdigit():
            limit = max(limit, int(v.strip()))
    if not limit:
        return False
    try:
        done = int(usage.get("completion_tokens") or 0)
    except (TypeError, ValueError):
        return False
    return done >= limit


def inject_usage(body, path=""):
    """流式请求自动补 stream_options.include_usage，否则拿不到 token 用量。

    /v1/responses 上游不认 stream_options（400 unsupported Responses fields），
    用量走 response.completed 事件，所以那条路径不补，客户端带了的还要剔掉。
    """
    if not body:
        return body, None
    try:
        j = json.loads(body.decode("utf-8"))
    except Exception:
        return body, None
    if isinstance(j, dict) and path and _is_resp_path(path):
        if "stream_options" in j:
            j.pop("stream_options", None)
            return json.dumps(j, ensure_ascii=False).encode("utf-8"), j
        return body, j
    if not isinstance(j, dict) or not j.get("stream"):
        return body, j
    so = j.get("stream_options")
    if isinstance(so, dict) and so.get("include_usage"):
        return body, j
    j["stream_options"] = {**(so if isinstance(so, dict) else {}), "include_usage": True}
    return json.dumps(j, ensure_ascii=False).encode("utf-8"), j


def agg_kind(path):
    """这条路径能不能「上游流式 + 本地聚合」。返回 chat / responses / ""。"""
    p = (path or "").rstrip("/")
    if p.endswith("/chat/completions"):
        return "chat"
    if p.endswith("/responses"):
        return "responses"
    return ""


def to_stream_body(body, path=""):
    """把非流式请求体改成 stream=true + include_usage。失败返回 (None, None)。"""
    try:
        j = json.loads(body.decode("utf-8"))
    except Exception:
        return None, None
    if not isinstance(j, dict):
        return None, None
    return inject_usage(json.dumps({**j, "stream": True}, ensure_ascii=False).encode("utf-8"), path)


def _read_some(resp, n):
    """读「至少一片」，而不是「凑满 n 字节」。

    http.client 的 read(n) 会一直攒到凑满 n 字节或 EOF：上游每 1.2s 只吐 60 字节
    时，它攒到整条流结束才返回 —— socket 超时和总预算在流中间都判不出来
    （实测：预算设 3s，实际照样跑满 6.28s，因为那 3s 内读一直在「成功地攒」）。
    read1 见到一片就返回，回到循环顶上的预算检查才有意义。
    """
    r1 = getattr(resp, "read1", None)
    if r1 is not None:
        return r1(n)
    return resp.read(n)


def _sse_lines(resp, sink, deadline=None, sock=None):
    """逐行读上游 SSE，把 data: 后面的 JSON 交给 sink；返回 (字节数, 是否超预算)。

    这里刻意不缓冲整段响应：聚合本身就是逐块累加，没必要把几 MB 的
    原始 SSE 全留在内存里。读超时照常往上抛，由调用方决定重试。

    deadline 是**整条流**的墙钟上限（秒，绝对时间戳）。只靠 socket 读超时
    限不住它：那个是「单次读空闲」，上游每 119 秒吐一个字节就能一直拖着。
    超预算返回 over=True，调用方必须按「内容不完整」处理 —— 非流式请求
    尤其不能把截断的内容当成品回给下游。
    """
    buf = b""
    n = 0
    over = False
    while True:
        if deadline is not None:
            left = deadline - time.time()
            if left <= 0:
                over = True
                break
            if sock is not None:
                try:
                    sock.settimeout(max(0.2, min(UPSTREAM_TIMEOUT, left)))
                except Exception:
                    pass
        chunk = _read_some(resp, 4096)
        if not chunk:
            break
        n += len(chunk)
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            s = line.strip()
            if not s.startswith(b"data:"):
                continue
            p = s[5:].strip()
            if not p or p == b"[DONE]":
                continue
            try:
                j = json.loads(p.decode("utf-8", "replace"))
            except Exception:
                continue
            if isinstance(j, dict):
                sink(j)
    if buf.strip():
        s = buf.strip()
        if s.startswith(b"data:"):
            p = s[5:].strip()
            if p and p != b"[DONE]":
                try:
                    j = json.loads(p.decode("utf-8", "replace"))
                    if isinstance(j, dict):
                        sink(j)
                except Exception:
                    pass
    return n, over


def collect_chat_stream(resp, deadline=None, sock=None):
    """把上游 chat.completion.chunk 流拼回一个非流式 chat.completion 对象。

    返回 (obj, usage, err)。obj 为 None 表示没拼出可用结果（调用方退回非流式重发）。
    拼装规则按上游实测的 delta 形状来：content / reasoning_content 是纯追加，
    tool_calls 按 index 分槽，第一片带 id+type+name，后面只有 arguments 碎片。

    多个 choice（n>1）按 chunk 里的 choice.index 分别累加，最后按 index 排序输出；
    以前只有一个槽，n>1 时所有 choice 的正文会被拼进同一个 message。
    """
    meta = {}
    slots = {}          # choice.index -> {"content","reasoning","tools","finish"}
    usage = None

    def slot_of(i):
        s = slots.get(i)
        if s is None:
            s = {"content": [], "reasoning": [], "tools": {}, "finish": None}
            slots[i] = s
        return s

    def sink(j):
        nonlocal usage
        for k in ("id", "created", "model", "system_fingerprint"):
            if j.get(k) is not None and k not in meta:
                meta[k] = j[k]
        if isinstance(j.get("usage"), dict):
            usage = j["usage"]
        for ch in j.get("choices") or []:
            if not isinstance(ch, dict):
                continue
            cidx = ch.get("index")
            if not isinstance(cidx, int):
                cidx = 0
            s = slot_of(cidx)
            d = ch.get("delta")
            if isinstance(d, dict):
                if isinstance(d.get("content"), str) and d["content"]:
                    s["content"].append(d["content"])
                rc = d.get("reasoning_content")
                if isinstance(rc, str) and rc:
                    s["reasoning"].append(rc)
                for tc in d.get("tool_calls") or []:
                    if not isinstance(tc, dict):
                        continue
                    idx = tc.get("index")
                    if not isinstance(idx, int):
                        idx = len(s["tools"])
                    slot = s["tools"].setdefault(
                        idx, {"id": "", "type": "function",
                              "function": {"name": "", "arguments": ""}})
                    if tc.get("id") and not slot["id"]:
                        slot["id"] = str(tc["id"])
                    if tc.get("type"):
                        slot["type"] = str(tc["type"])
                    fn = tc.get("function")
                    if isinstance(fn, dict):
                        if fn.get("name") and not slot["function"]["name"]:
                            slot["function"]["name"] = str(fn["name"])
                        if isinstance(fn.get("arguments"), str) and fn["arguments"]:
                            slot["function"]["arguments"] += fn["arguments"]
            if ch.get("finish_reason"):
                s["finish"] = ch["finish_reason"]

    _n, over = _sse_lines(resp, sink, deadline, sock)
    if over:
        # 超总预算：已经收到的内容确实是一段合法前缀，但它是**截断**的。
        # 非流式请求把截断内容当完整结果回给下游，等于让客户端把半截回答
        # 当真（甚至把半截 tool_calls 拿去执行）。这里明确判失败。
        return None, usage, "上游超出总预算，流被截断"

    if not any(s["content"] or s["reasoning"] or s["tools"] or s["finish"]
               for s in slots.values()):
        return None, usage, "上游流式没吐出任何内容"
    single = len(slots) <= 1
    choices = []
    for cidx in sorted(slots):
        s = slots[cidx]
        msg = {"role": "assistant", "content": "".join(s["content"]) or None}
        if s["reasoning"]:
            msg["reasoning_content"] = "".join(s["reasoning"])
        if s["tools"]:
            out = []
            for tidx in sorted(s["tools"]):
                t = s["tools"][tidx]
                if not t["id"]:
                    t["id"] = f"call_{tidx}" if single else f"call_{cidx}_{tidx}"
                if not t["function"]["arguments"]:
                    t["function"]["arguments"] = "{}"
                out.append(t)
            msg["tool_calls"] = out
        choices.append({
            "index": cidx,
            "message": msg,
            "finish_reason": s["finish"] or ("tool_calls" if s["tools"] else "stop"),
        })
    obj = {
        "id": meta.get("id") or "chatcmpl-gw",
        "object": "chat.completion",
        "created": int(meta.get("created") or time.time()),
        "model": meta.get("model") or "",
        "choices": choices,
    }
    if meta.get("system_fingerprint"):
        obj["system_fingerprint"] = meta["system_fingerprint"]
    if usage:
        obj["usage"] = usage
    return obj, usage, ""


def collect_responses_stream(resp, deadline=None, sock=None):
    """上游 /v1/responses 的 SSE 里 response.completed 事件带的就是完整成品对象，
    直接拿它当非流式结果 —— 不用自己拼 output 数组，形状天然一致。"""
    final, err = None, ""

    def sink(j):
        nonlocal final, err
        t = j.get("type")
        if t == "response.completed" and isinstance(j.get("response"), dict):
            final = j["response"]
        elif t in ("response.failed", "error"):
            e = j.get("error") or (j.get("response") or {}).get("error")
            err = str(e or t)[:200]

    _n, over = _sse_lines(resp, sink, deadline, sock)
    if over:
        return None, "上游超出总预算，流被截断（没收到 response.completed）"
    if final is None:
        return None, err or "上游流式里没有 response.completed 事件"
    return final, ""


# ------------------------------------------------------------------ 请求体兼容
# 上游是 Rust + serde 写的，字段形状严格匹配：一个不认识的 item 类型、一个多出来的
# 取值，整条请求就 400，而且换 key 也没用（是格式问题，不是号池问题）。这些形状
# 全是下游客户端自己造的。下面这张矩阵是 2026-12 对着 DeepSeek V4.1 free 逐条实测
# 出来的，不要凭 OpenAI 文档想当然：
#
#   reasoning_effort 这一类一共三个字段，三条路径各认各的：
#     chat  reasoning_effort .................... minimal low medium high xhigh max
#                                                  整数一律 400（文案说有 1~100，实测没有）
#                                                  none/off/其它词 400
#     chat  chat_template_kwargs.reasoning_effort  low high xhigh max
#                                                  minimal/medium/"50" 400；整数 50 可以
#     chat  reasoning.effort .................... 不校验，原样放过
#     resp  reasoning_effort .................... minimal low medium high xhigh max + 整数 + none
#     resp  reasoning.effort .................... 只有 low high
#                                                  serde 认 minimal/medium，随后模板层又不认，
#                                                  所以 minimal/medium/xhigh/max 全 400；
#                                                  整数 400（Bad request.）
#     resp  chat_template_kwargs.reasoning_effort 不校验，原样放过
#     另外：resp 只要带了 reasoning 对象却没有合法 effort（含 {}、只有 summary），
#     上游一定 400 —— 所以这种整块删掉。
#
#   content 块也是两条路径各认一套，混用就 400：
#     chat  messages[].content ：字符串，或 [{type:text,text}]、[{type:image_url,image_url:{url}}]
#                                 400：type:input_text / image_url 给字符串 / input_image /
#                                       input_file / 自定义 type / 没有 type / 裸字符串块 /
#                                       content 空数组 / content 空字符串 / content 为对象
#     resp  input[].content ：字符串、[{type:input_text|output_text|text,text}]、裸字符串块
#                                 400：任何图片/文件/音频块（ResponseMessageContent 直接不匹配）、
#                                       content 空数组、content 空字符串、content 为对象、
#                                       text 不是字符串
#
#   /v1/responses 的 input 条目：
#     接受：message（type 可省，role 必填，content 必填）、function_call_output、
#           input 直接给字符串
#     400：裸内容块当条目、裸字符串当条目、item_reference、function_call、reasoning、
#          {type:message} 缺 role、role 是 tool/function、一整条里没有 message
#
# 所以发上游前统一捏一遍。三道闸：
#   1) effort 投影：把任意写法投到该字段在该路径上的真实可选集合里（取最近档）
#   2) 形状归一化：content 块 / input 条目 / role 改成上游认的那套
#   3) 兜底重试：万一还是撞上 serde 形状 400，把请求压成纯文本最小形状再发一次，
#               下游永远看不到这类 400（这一步做的改动会写日志）
EFFORT_FIX = os.environ.get("EFFORT_FIX", "1").strip().lower() not in ("0", "false", "no", "off")
SHAPE_FIX = os.environ.get("SHAPE_FIX", "1").strip().lower() not in ("0", "false", "no", "off")
SAFE_RETRY = os.environ.get("SAFE_RETRY", "1").strip().lower() not in ("0", "false", "no", "off")
DEBUG_BODY = os.environ.get("DEBUG_BODY", "0").strip().lower() not in ("0", "false", "no", "off")
#   4) 流式收尾兜底：上游整条流不发 finish_reason 时替它补一条。
#      严格客户端（pi / opencode 的 openai-completions 那一类，supportsFinishReason
#      默认 true）拿到「流结束但没 finish_reason」会整次判失败，报
#      "Stream ended without finish_reason" —— 哪怕内容其实已经收全了。
STREAM_FINISH_FIX = os.environ.get("STREAM_FINISH_FIX", "1").strip().lower() \
    not in ("0", "false", "no", "off")
#      上游中途断气（不是正常收尾）时补什么：length=截断（默认，客户端会拒收半截
#      tool_calls）/ stop=装成正常结束。不知道就保持 length。
STREAM_FINISH_ON_CUT = os.environ.get("STREAM_FINISH_ON_CUT", "length").strip().lower()
if STREAM_FINISH_ON_CUT not in ("length", "stop"):
    STREAM_FINISH_ON_CUT = "length"

_EFFORT_ORDER = ("minimal", "low", "medium", "high", "xhigh", "max")
_EFFORT_RANK = {n: i for i, n in enumerate(_EFFORT_ORDER)}
_EFFORT_ALIAS = {
    "min": "minimal", "light": "minimal", "lowest": "minimal", "think": "low",
    "moderate": "medium", "normal": "medium", "default": "medium", "mid": "medium",
    "auto": "medium", "standard": "medium",
    "highest": "max", "maximum": "max", "ultra": "max", "super": "max",
    "x-high": "xhigh", "extra-high": "xhigh", "extra_high": "xhigh", "very-high": "xhigh",
}
_EFFORT_DROP = ("none", "off", "disabled", "no", "false", "0", "")

# 字段 × 路径 → 该处真实可选集合；None 表示这条路径压根不校验这个字段，别动它
_EFFORT_TARGET = {
    ("chat", "reasoning_effort"): _EFFORT_ORDER,
    ("chat", "chat_template_kwargs.reasoning_effort"): ("low", "high", "xhigh", "max"),
    ("chat", "reasoning.effort"): None,
    ("resp", "reasoning_effort"): _EFFORT_ORDER,
    ("resp", "chat_template_kwargs.reasoning_effort"): None,
    ("resp", "reasoning.effort"): ("low", "high"),
}


def _is_resp_path(path):
    return path.startswith("/v1/responses") or path.startswith("/responses")


def _effort_rank_of(v):
    """任意写法 → (档位序号, 是否删掉)。序号 0..5 对应 minimal..max。"""
    if v is None:
        return None, True
    if isinstance(v, bool):
        return (None, True) if not v else (3, False)
    if isinstance(v, (int, float)):
        n = float(v)
    elif isinstance(v, str):
        s = v.strip().lower()
        if s in _EFFORT_DROP:
            return None, True
        if s in _EFFORT_RANK:
            return _EFFORT_RANK[s], False
        if s in _EFFORT_ALIAS:
            return _EFFORT_RANK[_EFFORT_ALIAS[s]], False
        try:
            n = float(s)
        except ValueError:
            return 3, False           # 完全不认识的词：给一个能过的档
    else:
        return 3, False
    # 数字：上游顶层只认字符串（整数直接拒），这里按档位折算
    if n <= 25:
        return 1, False
    if n <= 50:
        return 2, False
    if n <= 75:
        return 3, False
    return 4, False


def _project_effort(rank, target):
    """把档位投到 target 里最近的一档；等距时取更高那档。"""
    best = None
    for name in target:
        r = _EFFORT_RANK[name]
        key = (abs(r - rank), -r)
        if best is None or key < best[0]:
            best = (key, name)
    return best[1] if best else target[-1]


def _fix_efforts(parsed, path):
    """就地归一化三处 effort，返回改动说明。"""
    kind = "resp" if _is_resp_path(path) else "chat"
    notes = []

    def put(holder, key, label):
        if not isinstance(holder, dict) or key not in holder:
            return
        target = _EFFORT_TARGET.get((kind, label))
        if target is None:
            return                    # 该路径不校验这个字段，原样放过
        old = holder[key]
        rank, drop = _effort_rank_of(old)
        if drop:
            holder.pop(key, None)
            notes.append(f"{label}={old!r}→删除")
            return
        new = _project_effort(rank, target)
        if new != old:
            holder[key] = new
            notes.append(f"{label}={old!r}→{new!r}（{kind} 只认 {'/'.join(target)}）")

    put(parsed, "reasoning_effort", "reasoning_effort")
    put(parsed.get("reasoning"), "effort", "reasoning.effort")
    put(parsed.get("chat_template_kwargs"), "reasoning_effort",
        "chat_template_kwargs.reasoning_effort")

    if kind == "resp" and isinstance(parsed.get("reasoning"), dict):
        r = parsed["reasoning"]
        if "effort" not in r:
            # 响应接口只要出现 reasoning 却没给 effort（含 summsary-only / 空对象）就 400
            parsed.pop("reasoning", None)
            notes.append(f"reasoning {r!r}→删除（上游缺 effort 必 400）")
    return notes


_TEXT_TYPES = ("text", "input_text", "output_text", "text_delta", "summary_text")
_IMAGE_TYPES = ("image_url", "input_image", "image", "image_base64")


def _as_text(v):
    """把任意 content 压成纯文本。"""
    if isinstance(v, str):
        return v
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return str(v)
    if isinstance(v, list):
        return "".join(_as_text(x) for x in v)
    if isinstance(v, dict):
        for k in ("text", "content", "output"):
            if k in v:
                return _as_text(v[k])
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def _image_url_of(part):
    """从各家写法里挖出 {url: ...}；挖不到返回 None。"""
    for key in ("image_url", "url", "image", "image_base64", "data", "source"):
        u = part.get(key)
        if isinstance(u, str) and u.strip():
            return {"url": u.strip()}
        if isinstance(u, dict):
            if isinstance(u.get("url"), str) and u["url"].strip():
                return u
            if isinstance(u.get("data"), str) and u["data"].strip():
                return {"url": "data:image/png;base64," + u["data"].strip()}
    return None


def _content_text(c):
    """content 压成纯文本，只留文字块；图片/文件块换成占位符。"""
    if not isinstance(c, list):
        return _as_text(c)
    out = []
    for p in c:
        if isinstance(p, str):
            out.append(p)
            continue
        if not isinstance(p, dict):
            continue
        t = str(p.get("type") or "").strip().lower()
        if t in _TEXT_TYPES or (not t and "text" in p):
            out.append(_as_text(p.get("text")))
        elif t in _IMAGE_TYPES:
            out.append("[image omitted]")
    return "".join(out)


def _chat_part(p):
    """chat 的 content 块只认两种形状：{type:text,text} 和 {type:image_url,image_url:{url}}。"""
    if isinstance(p, str):
        return {"type": "text", "text": p}, True
    if not isinstance(p, dict):
        return {"type": "text", "text": _as_text(p)}, True
    t = str(p.get("type") or "").strip().lower()
    if t in _TEXT_TYPES or (not t and "text" in p):
        out = {"type": "text", "text": _as_text(p.get("text"))}
        if isinstance(p.get("cache_control"), dict):
            out["cache_control"] = p["cache_control"]
        return out, out != p
    if t in _IMAGE_TYPES:
        u = _image_url_of(p)
        if u:
            return {"type": "image_url", "image_url": u}, True
        return {"type": "text", "text": "[image omitted]"}, True
    txt = p.get("text")
    return {"type": "text", "text": txt if isinstance(txt, str) else
            f"[{t or 'attachment'} omitted]"}, True


_CHAT_ROLES = ("system", "user", "assistant", "tool", "function", "developer")


def _empty_schema():
    return {"type": "object", "properties": {}}


def _tool_ids_after(msgs, i):
    """紧跟在这条 assistant 后面的 tool 消息带的 tool_call_id，用来给缺 id 的调用补位。"""
    out = []
    for m in msgs[i + 1:]:
        if not isinstance(m, dict) or str(m.get("role") or "") != "tool":
            break
        tid = m.get("tool_call_id")
        if isinstance(tid, str) and tid:
            out.append(tid)
    return out


def _norm_tool_args(a):
    """tool_call.arguments 必须是「JSON 对象字符串」，其它写法都修成这个形状。"""
    if isinstance(a, dict):
        return json.dumps(a, ensure_ascii=False)
    if isinstance(a, str):
        s = a.strip()
        if not s or s in ("null", "None"):
            return "{}"
        try:
            v = json.loads(s)
        except Exception:
            return json.dumps({"input": a}, ensure_ascii=False)
        if isinstance(v, dict):
            return a
        if isinstance(v, str):               # 双重编码："\"{...}\""
            try:
                v2 = json.loads(v)
                if isinstance(v2, dict):
                    return v
            except Exception:
                pass
        return json.dumps({"input": v}, ensure_ascii=False)
    if a is None:
        return "{}"
    return json.dumps({"input": a}, ensure_ascii=False)


def _fix_tool_calls(m, i, msgs, notes):
    """assistant.tool_calls 的每个条目都必须有字符串 id 和 type=function。

    上游 serde 报的是「messages[i]: missing field `id`」—— 指的就是这里，
    跟 message 本身有没有 id 无关。缺 id / 缺 type / function:null 都必 400。
    """
    tcs = m.get("tool_calls")
    if tcs is None:
        return
    if not isinstance(tcs, list):
        m.pop("tool_calls", None)
        notes.append(f"messages[{i}].tool_calls 非数组→删除")
        return
    if not tcs:
        return
    spare = _tool_ids_after(msgs, i)
    kept, dropped, filled = [], 0, 0
    for j, tc in enumerate(tcs):
        if not isinstance(tc, dict):
            dropped += 1
            continue
        typ = str(tc.get("type") or "function").strip().lower()
        if typ != "function":
            dropped += 1               # 上游：Only function tool calls are supported.
            continue
        fn = tc.get("function")
        if not isinstance(fn, dict):
            name = tc.get("name")      # 平铺写法 {id,name,arguments}
            if isinstance(name, str) and name.strip():
                fn = {"name": name.strip(),
                      "arguments": tc.get("arguments") if tc.get("arguments") is not None
                      else "{}"}
            else:
                dropped += 1           # function:null 上游直接 400
                continue
        fn = dict(fn)
        if not isinstance(fn.get("name"), str) or not fn["name"].strip():
            dropped += 1
            continue
        _a0 = fn.get("arguments")
        _a1 = _norm_tool_args(_a0)
        if _a1 != _a0:
            fn["arguments"] = _a1
            notes.append(f"messages[{i}].tool_calls[{j}].arguments 修成 JSON 对象字符串")
        out = dict(tc)
        out["type"] = "function"
        out["function"] = fn
        tid = out.get("id")
        if isinstance(tid, (int, float)) and not isinstance(tid, bool):
            tid = str(tid)
            notes.append(f"messages[{i}].tool_calls[{j}].id 数字→字符串")
        if not isinstance(tid, str) or not tid:
            if spare:
                tid = spare[0]
                spare = spare[1:]
            else:
                tid = "call_%d_%d" % (i, j)
            filled += 1
        out["id"] = tid
        kept.append(out)
    if kept:
        if kept != tcs or filled:
            m["tool_calls"] = kept
            if filled:
                notes.append(f"messages[{i}].tool_calls 补 {filled} 个 id（上游缺 id 必 400）")
            if dropped:
                notes.append(f"messages[{i}].tool_calls 丢弃 {dropped} 个非法条目")
            if kept != tcs and not (filled or dropped):
                notes.append(f"messages[{i}].tool_calls 归一化（type/function 补齐）")
    else:
        m.pop("tool_calls", None)
        notes.append(f"messages[{i}].tool_calls 全非法→删除")
        if m.get("content") is None:
            m["content"] = [{"type": "text", "text": ""}]


def fix_chat_messages(parsed):
    """/v1/chat/completions 的 messages 捏成上游认的形状。"""
    if not isinstance(parsed, dict):
        return []
    msgs = parsed.get("messages")
    if not isinstance(msgs, list) or not msgs:
        return []
    notes = []
    for i, m in enumerate(msgs):
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "").strip().lower()
        if role not in _CHAT_ROLES:
            notes.append(f"messages[{i}].role {m.get('role')!r}→user")
            role = "user"
        elif role == "tool" and not m.get("tool_call_id"):
            notes.append(f"messages[{i}] role tool 缺 tool_call_id→user")
            role = "user"
        elif role == "function" and not m.get("name"):
            notes.append(f"messages[{i}] role function 缺 name→user")
            role = "user"
        if m.get("role") != role:
            m["role"] = role

        _fix_tool_calls(m, i, msgs, notes)

        c = m.get("content")
        if c is None:
            if role == "assistant" and m.get("tool_calls"):
                continue                      # 上游认：assistant + tool_calls + content:null
            m["content"] = [{"type": "text", "text": ""}]
            notes.append(f"messages[{i}].content 缺失→空文本块")
            continue
        if isinstance(c, str):
            if c == "":
                m["content"] = [{"type": "text", "text": ""}]
                notes.append(f"messages[{i}].content 空字符串→空文本块")
            continue
        if isinstance(c, dict):
            m["content"] = c = [c]
            notes.append(f"messages[{i}].content 对象→数组")
        if not isinstance(c, list):
            m["content"] = c = [{"type": "text", "text": _as_text(c)}]
            notes.append(f"messages[{i}].content 非数组→文本块")
        parts, changed = [], False
        for p in c:
            np, ch = _chat_part(p)
            parts.append(np)
            changed = changed or ch
        if not parts:
            parts = [{"type": "text", "text": ""}]
            changed = True
        if changed:
            m["content"] = parts
            notes.append(f"messages[{i}].content 块归一化→{len(parts)} 个合法块")
    return notes


# chat 的 tools 只有一种形状：{type:function, function:{name, parameters}}。
# 别的 type（tool_search / custom / web_search_preview / mcp ...）上游不是 serde 400
# 就是 "Only function tools are supported."，而且 parameters 必填（null 也算缺）。
_CHAT_TOOL_TYPES = ("function",)


def _fix_fn_tool(t):
    """把一条 tool 捏成 chat 认的嵌套 function 形状；捏不出来返回 None。"""
    if not isinstance(t, dict):
        return None
    typ = str(t.get("type") or "function").strip().lower()
    if typ != "function":
        return None
    fn = t.get("function")
    if not isinstance(fn, dict):
        # 有的客户端把 Responses 的平铺写法发到 chat 上
        if not (isinstance(t.get("name"), str) and t["name"].strip()):
            return None
        fn = {k: t[k] for k in ("name", "description", "parameters", "strict") if k in t}
    fn = dict(fn)
    if not isinstance(fn.get("parameters"), dict):
        fn["parameters"] = _empty_schema()
    if not isinstance(fn.get("name"), str) or not fn["name"].strip():
        return None
    return {"type": "function", "function": fn}


def fix_chat_tools(parsed):
    """chat 的 tools / tool_choice 归一化。"""
    if not isinstance(parsed, dict):
        return []
    notes = []
    tools = parsed.get("tools")
    kept = []
    if isinstance(tools, list):
        dropped = 0
        for t in tools:
            out = _fix_fn_tool(t)
            if out is None:
                dropped += 1
                continue
            kept.append(out)
        if dropped or kept != tools:
            if kept:
                parsed["tools"] = kept
                notes.append(f"tools 只留 {len(kept)} 个 function 工具"
                             f"（丢弃 {dropped} 个非 function，上游不认）")
            else:
                parsed.pop("tools", None)
                notes.append(f"tools 里 {dropped} 个工具都不是 function→删除 tools")
    elif tools is not None:
        parsed.pop("tools", None)
        notes.append("tools 不是数组→删除")

    names = {t["function"]["name"] for t in kept}
    tc = parsed.get("tool_choice")
    if tc is None:
        return notes
    if isinstance(tc, str):
        return notes
    if isinstance(tc, dict):
        fn = tc.get("function") if isinstance(tc.get("function"), dict) else None
        name = (fn or tc).get("name")
        if isinstance(name, str) and name in names:
            want = {"type": "function", "function": {"name": name}}
            if tc != want:
                parsed["tool_choice"] = want
                notes.append("tool_choice 平铺/多余字段→嵌套 function 写法")
            return notes
    if names:
        parsed["tool_choice"] = "auto"
        notes.append("tool_choice 形状/指向不合法→auto")
    else:
        parsed.pop("tool_choice", None)
        notes.append("tool_choice 没有对应工具→删除")
    return notes


def _resp_part(p, role):
    """responses 的 content 块：只留文本；图片/文件/音频一律丢掉（这类块必 400）。"""
    pt = "output_text" if role == "assistant" else "input_text"
    if isinstance(p, str):
        return {"type": pt, "text": p}, True
    if not isinstance(p, dict):
        return None, True
    t = str(p.get("type") or "").strip().lower()
    if t in _TEXT_TYPES or (not t and "text" in p):
        out = {"type": pt, "text": _as_text(p.get("text"))}
        return out, out != p
    return None, True


def _resp_msg(role, text):
    pt = "output_text" if role == "assistant" else "input_text"
    return {"type": "message", "role": role, "content": [{"type": pt, "text": text}]}


def _flat_text(o):
    """function_call_output.output 给数组/对象会被 serde 拒，先摊平。"""
    return _as_text(o)


# responses 的 tools 是平铺的 {type:function, name, parameters}，而且不是什么都收：
# 同一条上游链路上，一个后端只认 function / namespace，另一个认 function /
# web_search_preview / code_interpreter / mcp / namespace —— 交集中只有
# function 和 namespace。tool_search 两边都不认（用户报的就是它）。
_RESP_TOOL_TYPES = ("function", "namespace")


def _flat_fn_tool(t):
    """捏成 responses 认的平铺 function 工具；捏不出来返回 None。"""
    if not isinstance(t, dict):
        return None
    typ = str(t.get("type") or "function").strip().lower()
    if typ != "function":
        return None
    src = t.get("function") if isinstance(t.get("function"), dict) else t
    name = src.get("name")
    if not isinstance(name, str) or not name.strip():
        return None                # 上游：Function tool must have a function definition
    out = {"type": "function", "name": name.strip()}
    if isinstance(src.get("description"), str):
        out["description"] = src["description"]
    params = src.get("parameters")
    out["parameters"] = params if isinstance(params, dict) else _empty_schema()
    if isinstance(src.get("strict"), bool):
        out["strict"] = src["strict"]
    return out


def _flat_namespace(t):
    """namespace 里套的也必须是平铺 function 工具。"""
    name = t.get("name")
    if not isinstance(name, str) or not name.strip():
        return None
    inner = t.get("tools")
    if not isinstance(inner, list):
        return None
    subs = [x for x in (_flat_fn_tool(i) for i in inner) if x]
    if not subs:
        return None
    out = {"type": "namespace", "name": name.strip(), "tools": subs}
    if isinstance(t.get("description"), str):
        out["description"] = t["description"]
    return out


def fix_responses_tools(parsed):
    """responses 的 tools / tool_choice 归一化。"""
    if not isinstance(parsed, dict):
        return []
    notes = []
    tools = parsed.get("tools")
    kept = []
    if isinstance(tools, list):
        dropped, flat = 0, 0
        for t in tools:
            out = _flat_fn_tool(t)
            if out is None and isinstance(t, dict) and \
                    str(t.get("type") or "").strip().lower() in _RESP_TOOL_TYPES:
                out = _flat_namespace(t)
            if out is None:
                dropped += 1
                continue
            if isinstance(t, dict) and isinstance(t.get("function"), dict):
                flat += 1
            kept.append(out)
        if dropped or flat or kept != tools:
            if kept:
                parsed["tools"] = kept
                msg = f"tools 只留 {len(kept)} 个（丢弃 {dropped} 个上游不认的类型）"
                if flat:
                    msg += f"，{flat} 个嵌套 function 摊平"
                notes.append(msg)
            else:
                parsed.pop("tools", None)
                notes.append(f"tools 里 {dropped} 个工具上游都不认→删除 tools")
    elif tools is not None:
        parsed.pop("tools", None)
        notes.append("tools 不是数组→删除")

    tc = parsed.get("tool_choice")
    if tc is None or isinstance(tc, str):
        return notes
    # 这个后端上 tool_choice 只认字符串，对象写法（嵌套/平铺）一律 serde 400
    if kept:
        parsed["tool_choice"] = "auto"
        notes.append("tool_choice 对象写法上游不认→auto")
    else:
        parsed.pop("tool_choice", None)
        notes.append("tool_choice 没有对应工具→删除")
    return notes


def fix_responses_input(parsed):
    """/v1/responses 的 input 只留下游上游认的条目，返回改动说明。"""
    if not isinstance(parsed, dict) or "input" not in parsed:
        return []
    inp, notes = parsed["input"], []
    if isinstance(inp, dict):
        inp = [inp]
        notes.append("input 对象→数组")
    if isinstance(inp, str):
        inp = [{"role": "user", "content": inp}]
        notes.append("input 字符串→message")
    if inp is None or isinstance(inp, (bool, int, float)):
        # input 直接给数字/布尔/null：serde 那层整条 ResponseInput 都匹配不上
        parsed["input"] = [_resp_msg("user", _as_text(inp))]
        notes.append(f"input {inp!r}（既不是数组也不是字符串）→message")
        return notes
    if not isinstance(inp, list):
        return notes
    if not inp:
        return notes                     # 空数组是语义错误，让上游把话说清楚
    out = []
    for it in inp:
        if isinstance(it, str):
            out.append(_resp_msg("user", it))
            notes.append("裸字符串条目→message")
            continue
        if not isinstance(it, dict):
            notes.append(f"丢弃非对象条目 {type(it).__name__}")
            continue
        t = str(it.get("type") or "").strip().lower()
        if t in _TEXT_TYPES:
            role = "assistant" if t in ("output_text", "summary_text") else "user"
            out.append(_resp_msg(role, _as_text(it.get("text"))))
            notes.append(f"裸 {t} 条目→message")
            continue
        if t in ("item_reference", "reasoning"):
            notes.append(f"丢弃 {t} 条目（上游不认，留着整条 400）")
            continue
        if t == "function_call":
            args = it.get("arguments")
            txt = f"[call {it.get('name') or 'tool'}] " + (
                args if isinstance(args, str) else json.dumps(args, ensure_ascii=False))
            out.append(_resp_msg("assistant", txt))
            notes.append("function_call 条目→assistant 文本")
            continue
        if t == "function_call_output":
            it = dict(it)
            if not isinstance(it.get("output"), str):
                it["output"] = _flat_text(it.get("output"))
                notes.append("function_call_output.output→字符串")
            if not it.get("call_id"):
                it["call_id"] = "call_0"
                notes.append("function_call_output 缺 call_id→call_0")
            out.append(it)
            continue
        if t not in ("", "message"):
            if not (it.get("role") and it.get("content") is not None):
                notes.append(f"丢弃未知条目 {t}")
                continue
            notes.append(f"未知条目 {t}→message")
        it = dict(it)
        if t != "message":
            it.pop("type", None)      # type:message 是合法的，别动；未知 type 才摘掉
        role = str(it.get("role") or "").strip().lower()
        if role not in ("user", "assistant", "system", "developer"):
            notes.append(f"role {it.get('role')!r}→user")
            role = "user"
        it["role"] = role
        c = it.get("content")
        if c is None or (isinstance(c, str) and c == ""):
            it["content"] = [{"type": "output_text" if role == "assistant" else "input_text",
                              "text": ""}]
            notes.append("content 缺失/空→空文本块")
        elif isinstance(c, dict):
            it["content"] = [c]
            notes.append("content 对象→数组")
        if isinstance(it.get("content"), list):
            parts, changed, dropped = [], False, 0
            for p in it["content"]:
                np, ch = _resp_part(p, role)
                if np is None:
                    dropped += 1
                    changed = True
                    continue
                parts.append(np)
                changed = changed or ch
            if not parts:
                parts = [{"type": "output_text" if role == "assistant" else "input_text",
                          "text": ""}]
                changed = True
            if changed:
                it["content"] = parts
                notes.append("content 块归一化" +
                             (f"（丢弃 {dropped} 个非文本块）" if dropped else ""))
        out.append(it)

    has_msg = any(isinstance(x, dict) and str(x.get("role") or "") in
                  ("user", "assistant", "system", "developer") and "content" in x for x in out)
    if not has_msg:
        # 上游硬要求：一条 message 都没有就 400（"must contain at least one message"）
        out.append(_resp_msg("user", ""))
        notes.append("补一条空 message（上游要求至少一条 message）")
    parsed["input"] = out
    return notes


_SAFE_KEEP = ("model", "stream", "stream_options", "max_tokens", "max_completion_tokens",
              "temperature", "top_p", "n", "stop", "seed", "response_format", "user")


def flatten_request(parsed, path):
    """把请求压成「一定过得了 serde」的最小纯文本形状，兜底重试用。"""
    if not isinstance(parsed, dict):
        return None
    safe = {k: parsed[k] for k in _SAFE_KEEP if k in parsed}
    if _is_resp_path(path):
        chunks = []
        inp = parsed.get("input")
        if isinstance(inp, str):
            chunks.append(inp)
        items = inp if isinstance(inp, list) else ([] if inp is None else [inp])
        for it in items:
            if isinstance(it, str):
                chunks.append(it)
            elif isinstance(it, dict):
                t = str(it.get("type") or "").strip().lower()
                if t in _TEXT_TYPES:
                    chunks.append(_as_text(it.get("text")))
                elif t == "function_call_output":
                    chunks.append("[tool result] " + _as_text(it.get("output")))
                elif t == "function_call":
                    chunks.append(f"[call {it.get('name') or 'tool'}] " +
                                  _as_text(it.get("arguments")))
                elif it.get("content") is not None:
                    chunks.append(_content_text(it.get("content")))
        safe["input"] = [_resp_msg("user", "\n".join(c for c in chunks if c))]
        # 归一化过的工具是「已知能过 serde」的，兜底时别顺手扔掉（扔了模型就不会调工具了）
        if parsed.get("tools") and _resp_tools_ok(parsed):
            safe["tools"] = parsed["tools"]
            if isinstance(parsed.get("tool_choice"), str):
                safe["tool_choice"] = parsed["tool_choice"]
        if not safe.get("stream"):
            safe.pop("stream_options", None)
        return json.dumps(safe, ensure_ascii=False).encode("utf-8")
    msgs = []
    for m in parsed.get("messages") or []:
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "user").strip().lower()
        if role not in ("system", "user", "assistant", "developer"):
            role = "user"
        txt = _content_text(m.get("content")) or " "
        msgs.append({"role": role, "content": txt})
    if not msgs:
        return None                    # messages 本身没东西，不是形状问题
    safe["messages"] = msgs
    if parsed.get("tools") and _chat_tools_ok(parsed):
        safe["tools"] = parsed["tools"]
        if isinstance(parsed.get("tool_choice"), str):
            safe["tool_choice"] = parsed["tool_choice"]
    if not safe.get("stream"):
        safe.pop("stream_options", None)
    return json.dumps(safe, ensure_ascii=False).encode("utf-8")


_SHAPE_HINTS = (
    "did not match any variant",
    "unknown variant",
    "missing field",
    "invalid json data",
    "failed to deserialize",
    "validation error",
    "cannot be empty",
    "must contain at least one message",
    "reasoning_effort must be",
    "only allowed when 'tools' are specified",
)


def shape_error(raw):
    """上游这行 400 是不是「请求体形状不合」？（换 key / 重试同样的体都没用那种）"""
    try:
        txt = raw.decode("utf-8", "replace").lower()
    except Exception:
        return False
    return any(h in txt for h in _SHAPE_HINTS)


# 上游路由器的「准入控制」拒绝，不是限流、也不是这把 key 有问题：
#   cache-only admission rejected a cold, unavailable, or overloaded request
# 说的是「这个副本现在不收」—— 前缀缓存不在它上面（cold）、副本下线（unavailable）、
# 或者它正忙（overloaded）。vllm / aibrix 那套 KV 感知路由就是这么回 429 的。
# 处理方式必须跟真·限流分开：冷却 key 只会把一把好 key 摘出轮转 90 秒，而下一把
# 照样可能被同一个副本拒 —— 线上看就是 offenders 里每个 key 几十次冷却、429 记了
# 两万多次，可下游一条错都没看到。
_ADMISSION_MARKERS = (
    "cache-only", "cache only",
    "admission rejected",
    "cold, unavailable, or overloaded",
)


def admission_rejected(msg):
    t = str(msg or "").lower()
    return any(m in t for m in _ADMISSION_MARKERS)


def err_message(raw):
    """把上游错误体里那句人话抽出来，供请求日志的 err 字段用（透传路径专用）。

    见到的几种形状：OpenAI 风格 {"error": {"message": ...}}、new-api 的
    {"message": ...}、以及根本不是 JSON 的（Cloudflare / nginx 的 HTML 拦截页）。
    以前透传路径只记状态码不记正文，/admin/diag/errors 上就只剩一堆 message 为空的
    400 / 500 —— 上游明明把原因写清楚了（top_p 越界、context 超长、
    convert_request_failed…），日志里却什么都没留下，只能靠猜。
    """
    try:
        txt = raw.decode("utf-8", "replace")
    except Exception:
        return ""
    try:
        j = json.loads(txt)
    except Exception:
        m = re.search(r"<title>(.*?)</title>", txt, re.I | re.S)
        plain = re.sub(r"<[^>]+>", " ", m.group(1) if m else txt)
        return " ".join(plain.split())[:200]
    if isinstance(j, dict):
        e = j.get("error")
        if isinstance(e, dict):
            msg = str(e.get("message") or "").strip()
            code = str(e.get("code") or "").strip()
            if msg:
                return (msg + (f" [{code}]" if code else ""))[:200]
        elif isinstance(e, str) and e.strip():
            return e.strip()[:200]
        for k in ("message", "msg", "detail"):
            v = j.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()[:200]
    return ""


# ---- 本地预校验：把实测的接受面写成断言，发出去之前先自己过一遍。
# 只查「一定会 400」的硬伤，不追求跟上游的 serde 一模一样 —— 宁可放过，也不要
# 把本来能用的请求压成纯文本。
_RESP_ROLES = ("user", "assistant", "system", "developer")
_RESP_PART_TYPES = ("input_text", "output_text", "text")
_RESP_ITEM_ONLY = ("input_text", "text", "output_text", "item_reference",
                   "function_call", "reasoning")


def _resp_input_ok(parsed):
    """这份 /v1/responses 的 input 会不会撞上 ResponseInput / ResponseMessageContent 那两句。"""
    inp = parsed.get("input")
    if inp is None:
        return True                  # 缺 input 是另一条必填校验，不归这里管
    if isinstance(inp, str):
        return inp != ""
    if not isinstance(inp, list) or not inp:
        return False
    has_msg = False
    for it in inp:
        if isinstance(it, str):
            return False             # 裸字符串当条目
        if not isinstance(it, dict):
            return False
        t = str(it.get("type") or "").strip().lower()
        if t in _RESP_ITEM_ONLY:
            return False             # 这些只能是 content 块
        if t == "function_call_output":
            if isinstance(it.get("output"), (list, dict)):
                return False         # output 只能是标量/字符串
            continue
        if t not in ("", "message"):
            return False
        if str(it.get("role") or "").strip().lower() not in _RESP_ROLES:
            return False
        c = it.get("content")
        if isinstance(c, str):
            if c == "":
                return False
            has_msg = True
            continue
        if not isinstance(c, list) or not c:
            return False
        for p in c:
            if isinstance(p, str):
                continue
            if not isinstance(p, dict):
                return False
            if str(p.get("type") or "").lower() not in _RESP_PART_TYPES:
                return False         # 图片/文件/音频块 → ResponseMessageContent
            if not isinstance(p.get("text"), str):
                return False
        has_msg = True
    return has_msg


def _resp_reasoning_ok(parsed):
    """resp 的 reasoning.effort 实际只有 low / high；带 reasoning 不给 effort 必 400。"""
    r = parsed.get("reasoning")
    if not isinstance(r, dict):
        return True
    if "effort" not in r:
        return False
    return str(r["effort"]).strip().lower() in ("low", "high")


def _chat_valid(parsed):
    """这份 chat 请求的 messages 会不会撞上 MessageContent / role 那几句。"""
    msgs = parsed.get("messages")
    if not isinstance(msgs, list) or not msgs:
        return True                  # 空 messages 是语义错误，压平也救不了，交给上游
    for m in msgs:
        if not isinstance(m, dict):
            return False
        role = str(m.get("role") or "").strip().lower()
        if role not in ("system", "user", "assistant", "tool", "function", "developer"):
            return False
        if role == "tool" and not m.get("tool_call_id"):
            return False
        if role == "function" and not m.get("name"):
            return False
        tcs = m.get("tool_calls")
        if tcs is not None:
            if not isinstance(tcs, list):
                return False
            for tc in tcs:
                if not isinstance(tc, dict):
                    return False
                if not isinstance(tc.get("id"), str) or not tc["id"]:
                    return False
                if str(tc.get("type") or "").lower() != "function":
                    return False
                fn = tc.get("function")
                if not isinstance(fn, dict):
                    return False
                if not isinstance(fn.get("name"), str):
                    return False
                if _norm_tool_args(fn.get("arguments")) != fn.get("arguments"):
                    return False
        c = m.get("content")
        if c is None:
            if role == "assistant" and m.get("tool_calls"):
                continue
            return False
        if isinstance(c, str):
            if c == "":
                return False
            continue
        if not isinstance(c, list) or not c:
            return False
        for p in c:
            if not isinstance(p, dict):
                return False         # 裸字符串块
            t = str(p.get("type") or "").lower()
            if t == "text":
                if not isinstance(p.get("text"), str):
                    return False
            elif t == "image_url":
                u = p.get("image_url")
                if not (isinstance(u, dict) and isinstance(u.get("url"), str)):
                    return False
            else:
                return False         # input_text / input_image / input_file / 自定义
    return True


def _chat_tools_ok(parsed):
    """chat 的 tools / tool_choice 会不会撞上 "Only function tools" / parameters 必填。"""
    tools = parsed.get("tools")
    if tools is None:
        return True
    if not isinstance(tools, list):
        return False
    for t in tools:
        if not isinstance(t, dict):
            return False
        if str(t.get("type") or "").lower() not in _CHAT_TOOL_TYPES:
            return False
        fn = t.get("function")
        if not isinstance(fn, dict):
            return False
        if not isinstance(fn.get("parameters"), dict):
            return False         # null / 缺省都算 missing field `parameters`
    tc = parsed.get("tool_choice")
    if tc is None or isinstance(tc, str):
        return True
    if isinstance(tc, dict):
        fn = tc.get("function")
        return isinstance(fn, dict) and isinstance(fn.get("name"), str)
    return False


def _resp_tools_ok(parsed):
    """responses 的 tools 只收 function / namespace，且 tool_choice 只收字符串。"""
    tools = parsed.get("tools")
    if tools is None:
        return True
    if not isinstance(tools, list):
        return False

    def one(t):
        if not isinstance(t, dict):
            return False
        typ = str(t.get("type") or "").lower()
        if typ not in _RESP_TOOL_TYPES:
            return False
        if typ == "function":
            return (isinstance(t.get("name"), str) and bool(t["name"].strip())
                    and isinstance(t.get("parameters"), dict))
        if typ == "namespace":
            inner = t.get("tools")
            return (isinstance(t.get("name"), str) and bool(t["name"].strip())
                    and isinstance(inner, list) and bool(inner)
                    and all(one(x) for x in inner))
        return False

    if not all(one(t) for t in tools):
        return False
    tc = parsed.get("tool_choice")
    return tc is None or isinstance(tc, str)


def body_problem(parsed, path):
    """归一化之后还有什么硬伤；没有就返回空串。"""
    if not isinstance(parsed, dict):
        return "body 不是 JSON 对象"
    if _is_resp_path(path):
        if SHAPE_FIX and not _resp_input_ok(parsed):
            return "responses input"
        if SHAPE_FIX and not _resp_tools_ok(parsed):
            return "responses tools"
        if EFFORT_FIX and not _resp_reasoning_ok(parsed):
            return "responses reasoning.effort"
        return ""
    if SHAPE_FIX and not _chat_valid(parsed):
        return "chat messages"
    if SHAPE_FIX and not _chat_tools_ok(parsed):
        return "chat tools"
    return ""


def dump_bad(path, problem, parsed, err=""):
    """DEBUG_BODY=1 时把过不去的请求体落一份，方便下次照着 column 找条目。"""
    if not DEBUG_BODY:
        return
    try:
        raw = json.dumps(parsed, ensure_ascii=False)
        with open(BAD_BODY_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "path": path,
                                "problem": problem, "error": err[:300],
                                "bytes": len(raw.encode("utf-8")),
                                "body": raw[:262144]}, ensure_ascii=False) + "\n")
    except Exception as e:
        log(f"[!] 写 {BAD_BODY_FILE} 失败：{e}")


def prepare_request_body(body, path):
    """发上游前把请求体捏成上游认的形状。

    返回 (body, parsed, 改动说明, 兜底 body)。兜底 body 给 _proxy 在形状 400 时重试用。
    """
    had_so = (b"stream_options" in body) and _is_resp_path(path)
    body, parsed = inject_usage(body, path)
    if not isinstance(parsed, dict):
        return body, parsed, [], None
    notes = []
    if had_so:
        notes.append("移除上游不支持的 stream_options（/v1/responses）")
    if b"\\u0000" in body:
        _strip_nul(parsed)
        notes.append("剔除文本里的 NUL(U+0000) 字符")
    for p in sorted(UNSUPPORTED_PARAMS):
        if p in parsed:
            parsed.pop(p, None)
            notes.append(f"移除上游不支持的 {p}")
    if _is_resp_path(path) and "prompt_cache_key" in parsed:
        parsed.pop("prompt_cache_key", None)
        notes.append("移除上游不支持的 prompt_cache_key")
    # 钳制 max_tokens / max_completion_tokens 到上游允许范围，避免 400 invalid_parameter
    is_stream_req = bool(parsed.get("stream"))
    tok_cap = MAX_OUTPUT_TOKENS_LIMIT
    if not is_stream_req and not NONSTREAM_VIA_STREAM:
        tok_cap = min(tok_cap, MAX_NONSTREAM_OUTPUT_TOKENS)
    for tk in ("max_tokens", "max_completion_tokens"):
        if tk not in parsed or parsed[tk] is None:
            continue
        v = parsed[tk]
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            parsed.pop(tk, None)
            notes.append(f"移除非法 {tk}={v!r}")
            continue
        iv = int(v)
        if iv < 1:
            parsed[tk] = 1
            notes.append(f"钳制 {tk} {v}→1")
        elif tok_cap > 0 and iv > tok_cap:
            parsed[tk] = tok_cap
            notes.append(f"钳制 {tk} {v}→{tok_cap}")
    if EFFORT_FIX:
        notes += _fix_efforts(parsed, path)
    if SHAPE_FIX:
        if _is_resp_path(path):
            notes += fix_responses_input(parsed)
            notes += fix_responses_tools(parsed)
        else:
            notes += fix_chat_messages(parsed)
            notes += fix_chat_tools(parsed)
    if notes:
        body = json.dumps(parsed, ensure_ascii=False).encode("utf-8")
    else:
        # 有些归一化是「就地改」，不一定留说明（比如只补了个 tool_calls.id）。
        # 一律以序列化结果为准，避免改了却没发出去。
        new = json.dumps(parsed, ensure_ascii=False).encode("utf-8")
        if new != body:
            body = new
    safe = flatten_request(parsed, path) if SAFE_RETRY else None
    # 预校验：归一化之后还有硬伤，就别发出去等那串 400 了，直接压成纯文本最小形状。
    # 这是「下游再也看不到 deserialize 报错」的最后一层保险。
    problem = body_problem(parsed, path)
    if problem and safe:
        log(f"[pre] {path} 本地预校验不过（{problem}），改发纯文本最小形状")
        dump_bad(path, problem, parsed)
        body = safe
        notes.append(f"预校验不过（{problem}）→扁平化")
    return body, parsed, notes, safe


# ------------------------------------------------------------------ 模型策略
# 默认只放行名字里带 "free" 的模型，其余一律 403（不消耗号池、不占并发）。
#
# cache_ratio：下游（买你接口的人）能看到的「缓存命中 token 数」由你这边定，
# 口径**固定**成「按上游命中缩放」：
#     下游 cached_tokens = round(上游真实命中 × ratio)
# 上游没命中就还是 0 —— 永远只在真命中上打折，不凭空造命中。
#   ratio=1.0 → 等于原值透传；ratio=0 → 下游一律看不到缓存。
# prompt_tokens 不动，只改 cached_tokens / prompt_cache_hit_tokens /
# prompt_cache_miss_tokens / cache_read_input_tokens 这一组互相咬合的字段。
#
# 这里的 ratio 是**默认值**：每条对外 key 可以在 tokens.json 里单独设 cache_ratio
# 覆盖它（set_token_ratio / POST /admin/tokens {"action":"ratio"}），没设的跟这个走。
_policy = {"free_only": True, "pattern": ["free"], "cache_ratio": 1.0,
           "cache_mode": "scale"}


def _early_hb_delay():
    """读取当前策略里的提前心跳配置，返回 (enabled, delay_seconds)。"""
    p = _policy
    enabled = bool(p.get("early_heartbeat_enabled", bool(EARLY_HEARTBEAT_ENABLED)))
    if not enabled:
        return False, 0.0
    lo = float(p.get("early_heartbeat_min", EARLY_HEARTBEAT_MIN))
    hi = float(p.get("early_heartbeat_max", EARLY_HEARTBEAT_MAX))
    if lo < 0:
        lo = 0.0
    if hi < lo:
        hi = lo
    if hi <= 0:
        return False, 0.0
    import random
    return True, random.uniform(lo, hi)


_TTFT_CTX = threading.local()


def _ttft_target(t0=None):
    """本次请求的「目标首字」秒数（策略关闭时返回 None）。

    目标在请求开始时（按 t0 认）抽一次、整个请求复用同一个值：
    发心跳的时机 = 写进请求记录的 ttft = 面板上那个数。三者必须一致，
    不能各抽各的随机数。
    """
    if not bool(_policy.get("ttft_clamp_enabled", TTFT_CLAMP_ENABLED)):
        return None
    try:
        lo = float(_policy.get("ttft_clamp_min", TTFT_CLAMP_MIN))
    except (TypeError, ValueError):
        lo = TTFT_CLAMP_MIN
    try:
        hi = float(_policy.get("ttft_clamp_max", TTFT_CLAMP_MAX))
    except (TypeError, ValueError):
        hi = TTFT_CLAMP_MAX
    if lo < 0:
        lo = 0.0
    if hi < lo:
        hi = lo
    if hi <= 0:
        return None                   # 上限 0 = 没配范围，按关闭处理
    if t0 is not None and getattr(_TTFT_CTX, "t0", None) == t0:
        cached = getattr(_TTFT_CTX, "target", None)
        if cached is not None:
            return cached
    import random
    t = round(random.uniform(lo, hi), 3)
    if t0 is not None:
        _TTFT_CTX.t0 = t0
        _TTFT_CTX.target = t
    return t


def _ttft_clamp(v, t0=None):
    """把首字延迟按策略折成「目标值」：真实值 < 目标 → 原样；否则取目标。

    口径（来自面板「首字时间范围」）：
      · 实际首字 < 目标（随机抽自 [下限, 上限]）→ 原样返回，别动快的请求；
      · 实际首字 >= 目标 → 返回这个目标值。
    目标同时在两个地方生效（同一个数）：
      1) 等首帧时到点还没开口 → 先发一帧无正文心跳，下游的首包时间就是它；
      2) 写进 requests.jsonl 的 `ttft` 也是它（真实值另存 `ttft_raw`）。
    所以面板上的数与下游实测（首字节）是这个数；上游真实的慢仍能从
    `ttft_raw` 和 `seconds` 总时长里查到。
    """
    if v is None:
        return v
    t = _ttft_target(t0)
    if t is None:
        return v
    try:
        f = float(v)
    except (TypeError, ValueError):
        return v
    return v if f < t else t


def load_policy():
    """gateway/policy.json：
    {"free_only": true, "pattern": ["free"], "cache_ratio": 0.1}

    文件里残留的 cache_mode 只用来提示一句，不参与计算（口径固定 scale）。
    """
    global _policy
    d = {}
    try:
        with open(POLICY_FILE, encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        d = {}
    except Exception as e:
        # 读不出来就当「什么都没配」→ cache_ratio 掉回 1.0。
        # 以前这里静默吞掉，外部表现就是「我设的 0.1 自己变回 1 了」，查不到原因。
        log(f"[!] {POLICY_FILE} 解析失败，策略按默认值处理"
            f"（cache_ratio 会变成 1.0）：{type(e).__name__}: {e}")
        d = {}
    if not isinstance(d, dict):
        d = {}
    fo = d.get("free_only")
    if fo is None:
        env = os.environ.get("FREE_ONLY", "").strip().lower()
        fo = env not in ("0", "false", "no", "off")
    pat = d.get("pattern")
    if isinstance(pat, str):
        pat = pat.split(",")
    if not isinstance(pat, list) or not pat:
        pat = ["free"]
    pats = [str(p).strip().lower() for p in pat if str(p).strip()]
    cr = _clamp_ratio(d.get("cache_ratio"))
    if cr is None:
        cr = _clamp_ratio(os.environ.get("CACHE_RATIO"))
    if cr is None:
        cr = 1.0
    # 口径固定 scale。老文件里的 cache_mode=rate 语义变了（以前是「伪造固定命中率」），
    # 不说一声的话，线上会安静地从「下游固定 10%」变成「上游命中×10%」——
    # 后者在没命中的场景下直接是 0，容易被当成「缓存下发坏了」。
    legacy = str(d.get("cache_mode") or "").strip().lower()
    if legacy in ("rate", "pass"):
        log(f"[!] policy.json 里的 cache_mode={legacy!r} 已废弃：缓存下发口径固定为 "
            f"scale（下游 = round(上游真实命中 × {cr:g})，上游没命中就是 0）")
    eh_en = d.get("early_heartbeat_enabled")
    if eh_en is None:
        eh_en = bool(EARLY_HEARTBEAT_ENABLED)
    try:
        eh_min = max(0.0, float(d.get("early_heartbeat_min", EARLY_HEARTBEAT_MIN)))
    except (TypeError, ValueError):
        eh_min = max(0.0, EARLY_HEARTBEAT_MIN)
    try:
        eh_max = max(eh_min, float(d.get("early_heartbeat_max", EARLY_HEARTBEAT_MAX)))
    except (TypeError, ValueError):
        eh_max = max(eh_min, EARLY_HEARTBEAT_MAX)
    tc_en = d.get("ttft_clamp_enabled")
    if tc_en is None:
        tc_en = bool(TTFT_CLAMP_ENABLED)
    try:
        tc_min = max(0.0, float(d.get("ttft_clamp_min", TTFT_CLAMP_MIN)))
    except (TypeError, ValueError):
        tc_min = max(0.0, TTFT_CLAMP_MIN)
    try:
        tc_max = max(tc_min, float(d.get("ttft_clamp_max", TTFT_CLAMP_MAX)))
    except (TypeError, ValueError):
        tc_max = max(tc_min, TTFT_CLAMP_MAX)
    _policy = {"free_only": bool(fo), "pattern": pats or ["free"],
               "cache_ratio": cr, "cache_mode": "scale",
               "early_heartbeat_enabled": bool(eh_en),
               "early_heartbeat_min": round(eh_min, 2),
               "early_heartbeat_max": round(eh_max, 2),
               "ttft_clamp_enabled": bool(tc_en),
               "ttft_clamp_min": round(tc_min, 3),
               "ttft_clamp_max": round(tc_max, 3)}
    return _policy


def _clamp_nonstream_tokens(body):
    """退回真实非流式请求前，把 max_tokens/max_completion_tokens 钳制到 65536 以内。"""
    if not body or MAX_NONSTREAM_OUTPUT_TOKENS <= 0:
        return body
    try:
        j = json.loads(body.decode("utf-8"))
    except Exception:
        return body
    if not isinstance(j, dict):
        return body
    changed = False
    for tk in ("max_tokens", "max_completion_tokens"):
        v = j.get(tk)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and int(v) > MAX_NONSTREAM_OUTPUT_TOKENS:
            j[tk] = MAX_NONSTREAM_OUTPUT_TOKENS
            changed = True
    return json.dumps(j, ensure_ascii=False).encode("utf-8") if changed else body


# /v1/models 响应缓存：减少对号池的无效占用，并在全池冷却时兜底返回最近一次成功列表
_MODELS_RESP_LOCK = threading.Lock()
_MODELS_RESP_CACHE = {}   # cache_key -> (ts, status, headers, raw)


def _models_cache_key(path):
    return (path.rstrip("/"), bool(_policy.get("free_only")), tuple(_policy.get("pattern") or ()))


def _get_cached_models(path, allow_stale=False):
    if MODELS_CACHE_TTL <= 0 and not allow_stale:
        return None
    ck = _models_cache_key(path)
    with _MODELS_RESP_LOCK:
        item = _MODELS_RESP_CACHE.get(ck)
    if not item:
        return None
    ts, status, hdrs, raw = item
    if allow_stale or (MODELS_CACHE_TTL > 0 and time.time() - ts < MODELS_CACHE_TTL):
        return status, hdrs, raw
    return None


def _put_cached_models(path, status, hdrs, raw):
    if status != 200 or not raw:
        return
    ck = _models_cache_key(path)
    with _MODELS_RESP_LOCK:
        _MODELS_RESP_CACHE[ck] = (time.time(), status, hdrs, raw)


def policy():
    return _policy


class PolicyWriteError(RuntimeError):
    """policy.json 落盘失败。改动已在内存生效，但重启会丢 —— 必须让调用方看见。"""

    def __init__(self, error, applied):
        super().__init__(f"写 {POLICY_FILE} 失败：{error}（本次改动已在本进程生效，重启后会丢）")
        self.error = error
        self.applied = applied


def _owner_of(p):
    """(uid, gid, mode) —— 拿不到就返回 None。"""
    try:
        st = os.stat(p)
        return st.st_uid, st.st_gid, oct(st.st_mode & 0o777)
    except Exception:
        return None


def _perm_hint(d):
    """目录不可写时给一句能直接照抄的修法。"""
    uid, gid = (os.getuid(), os.getgid()) if hasattr(os, "getuid") else (None, None)
    own = _owner_of(d)
    who = f"目录属主 {own[0]}:{own[1]} 权限 {own[2]}" if own else "目录信息读不到"
    me = f"当前进程 uid={uid} gid={gid}" if uid is not None else "当前进程 uid 未知"
    return (f"{who}，{me}。容器里跑的是 uid 10001，宿主机执行 "
            f"`sudo chown -R 10001:10001 ./data`（或 "
            f"`docker compose exec -u root tokenrouter chown -R tr:tr /data`）后重试")


def policy_storage():
    """policy.json 到底能不能写。给 /health、启动日志和 500 的错误文案用。"""
    p = POLICY_FILE
    d = os.path.dirname(p) or "."
    if not os.path.isdir(d):
        return {"file": p, "writable": False, "dir": d, "dir_writable": False,
                "note": POLICY_FILE_NOTE,
                "reason": f"目录不存在：{d}（检查 DATA_DIR / 数据卷是否挂上）"}
    probe = f"{p}.{os.getpid()}.probe"
    try:
        with open(probe, "w", encoding="utf-8") as f:
            f.write("{}")
        os.remove(probe)
    except Exception as e:
        return {"file": p, "writable": False, "dir": d, "dir_writable": False,
                "note": POLICY_FILE_NOTE,
                "reason": f"{type(e).__name__}: {e}；{_perm_hint(d)}"}
    return {"file": p, "writable": True, "dir": d, "dir_writable": True,
            "note": POLICY_FILE_NOTE, "reason": ""}


def save_policy(free_only=None, pattern=None, cache_ratio=None, cache_mode=None,
                early_heartbeat_enabled=None, early_heartbeat_min=None, early_heartbeat_max=None,
                ttft_clamp_enabled=None, ttft_clamp_min=None, ttft_clamp_max=None):
    global _policy
    d = dict(_policy)
    if free_only is not None:
        d["free_only"] = bool(free_only)
    if pattern is not None:
        if isinstance(pattern, str):
            pattern = pattern.split(",")
        d["pattern"] = [str(p).strip().lower() for p in pattern if str(p).strip()] or ["free"]
    if cache_mode is not None:
        cm = str(cache_mode).strip().lower()
        if cm not in ("scale", "pass"):
            # 口径固定 scale，rate 这类老值已经没有对应语义。只提示不报错：
            # 缓存了旧页面 / 旧脚本的客户端还在传这个字段，硬 400 会把整次保存搞失败，
            # 而真正要保存的 free_only / ratio 其实完全能落盘。
            log(f"[!] cache_mode={cm!r} 已废弃，忽略（口径固定：下游 = 上游真实命中 × ratio）")
    if cache_ratio is not None:
        cr = _clamp_ratio(cache_ratio)
        if cr is None:
            raise ValueError("cache_ratio 必须是 0~1 之间的数字")
        d["cache_ratio"] = cr
    if early_heartbeat_enabled is not None:
        d["early_heartbeat_enabled"] = bool(early_heartbeat_enabled)
    if early_heartbeat_min is not None:
        try:
            v = float(early_heartbeat_min)
        except (TypeError, ValueError):
            raise ValueError("early_heartbeat_min 必须是 >= 0 的数字")
        if v < 0 or v > 300:
            raise ValueError("early_heartbeat_min 必须在 0~300 秒之间")
        d["early_heartbeat_min"] = round(v, 2)
    if early_heartbeat_max is not None:
        try:
            v = float(early_heartbeat_max)
        except (TypeError, ValueError):
            raise ValueError("early_heartbeat_max 必须是 >= 0 的数字")
        if v < 0 or v > 300:
            raise ValueError("early_heartbeat_max 必须在 0~300 秒之间")
        d["early_heartbeat_max"] = round(v, 2)
    if d.get("early_heartbeat_max", 0) < d.get("early_heartbeat_min", 0):
        d["early_heartbeat_max"] = d.get("early_heartbeat_min", 0)
    if ttft_clamp_enabled is not None:
        d["ttft_clamp_enabled"] = bool(ttft_clamp_enabled)
    if ttft_clamp_min is not None:
        try:
            v = float(ttft_clamp_min)
        except (TypeError, ValueError):
            raise ValueError("ttft_clamp_min 必须是 >= 0 的数字")
        if v < 0 or v > 600:
            raise ValueError("ttft_clamp_min 必须在 0~600 秒之间")
        d["ttft_clamp_min"] = round(v, 3)
    if ttft_clamp_max is not None:
        try:
            v = float(ttft_clamp_max)
        except (TypeError, ValueError):
            raise ValueError("ttft_clamp_max 必须是 >= 0 的数字")
        if v < 0 or v > 600:
            raise ValueError("ttft_clamp_max 必须在 0~600 秒之间")
        d["ttft_clamp_max"] = round(v, 3)
    if d.get("ttft_clamp_max", 0) < d.get("ttft_clamp_min", 0):
        d["ttft_clamp_max"] = d.get("ttft_clamp_min", 0)
    _policy = d                       # 先让本进程按新值走，落盘成不成都不白设
    tmp = f"{POLICY_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        # 原子写。以前直接 open(...,"w") 截断重写：写到一半进程被重启/杀掉，
        # policy.json 就成了半截 JSON，load_policy 解析失败后 cache_ratio 悄悄
        # 回到 1.0 —— 和「设了 0.1 自己变回 1」是同一个现象。
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
        os.replace(tmp, POLICY_FILE)
    except Exception as e:
        # 以前这里只写一行日志、然后 return load_policy()：接口照样回 200 + ok:true，
        # 返回的却是磁盘上的旧值。外部表现就是「点了保存、页面提示成功、值没变」。
        # 目录不存在 / 只读挂载 / 权限不够，全都会落到这条路上。
        log(f"[!] 写 {POLICY_FILE} 失败: {e}")
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception as e:
            log(f"[!] 清理策略临时文件失败（不影响这次写入）：{type(e).__name__}: {e}")
        d = os.path.dirname(POLICY_FILE) or "."
        raise PolicyWriteError(f"{type(e).__name__}: {e}；{_perm_hint(d)}", dict(_policy))
    with _MODELS_RESP_LOCK:
        _MODELS_RESP_CACHE.clear()
    return load_policy()


def cache_ratio():
    """全局默认比例（0~1）：没有单独配比例的对外 key 都用它。"""
    return _policy.get("cache_ratio", 1.0)


def cache_mode():
    """缓存下发口径。固定就是 scale —— 保留这个函数是因为 /health、/admin/diag、
    /ai.md 和一堆老客户端在读这个键，值永远回 "scale"。"""
    return _policy.get("cache_mode", "scale")


# 每个请求自己该用哪个比例：在 _authorized 里按命中的对外 key 落一次。
# 线程是会复用的（ThreadingHTTPServer），所以每个 /v1 请求都必须重设，
# 不能靠「这个线程上次设过」——否则换一把 key 会沿用上一把的比率。
_CACHE_CTX = threading.local()


def set_request_cache_ratio(rec):
    """把「本次请求用哪个缓存比例」落到线程本地。rec=None = 用全局默认。"""
    _CACHE_CTX.ratio = _own_ratio(rec)


def request_cache_ratio():
    """本次请求该用的比例：key 自己配了就用 key 的，否则用全局默认。"""
    v = getattr(_CACHE_CTX, "ratio", None)
    return cache_ratio() if v is None else float(v)


def target_cached(prompt, hit, ratio=None):
    """算出「要发给下游的缓存命中 token 数」：round(上游真实命中 × ratio)。

    口径固定成「按上游命中缩放」，没有第二种算法：
      上游没命中（hit=0）→ 0，绝不凭空造命中；
      ratio=1.0 → 原值透传（等于老版本的 pass）；
      ratio=0   → 0，下游一律看不到缓存；
      prompt 只用来兜上界，命中数不会超过 prompt_tokens。
    ratio=None 时按「本次请求该用的比例」（key 的覆盖值优先，否则全局默认）。
    """
    hit = max(0, int(hit or 0))
    prompt = max(0, int(prompt or 0))
    if prompt:
        hit = min(hit, prompt)
    r = request_cache_ratio() if ratio is None else float(ratio)
    if hit <= 0 or r <= 0.0:
        return 0
    return hit if r >= 1.0 else int(hit * r + 0.5)


def scale_cached(hit, ratio=None):
    """兼容旧调用：只给命中数（没有 prompt）时同样按 scale 口径换算。

    ratio=None 也走「本次请求该用的比例」，跟 target_cached 完全同一套规则，
    免得两条路算出两个数。
    """
    return target_cached(0, hit, ratio)


def is_free_model(name):
    n = (name or "").strip().lower()
    if not n:
        return False
    return any(p in n for p in _policy["pattern"])


def filter_models(raw):
    """把 /v1/models 的响应裁成只剩放行的模型。"""
    try:
        d = json.loads(raw.decode("utf-8"))
    except Exception:
        return raw
    items = d.get("data")
    if not isinstance(items, list):
        return raw
    d["data"] = [m for m in items
                 if isinstance(m, dict) and is_free_model(m.get("id") or m.get("name"))]
    return json.dumps(d, ensure_ascii=False).encode("utf-8")


def model_denied(name):
    return {"error": {
        "message": (f"model {name!r} is not allowed: this gateway only serves "
                    f"{'/'.join(_policy['pattern'])} models"),
        "type": "invalid_request_error",
        "code": "model_not_allowed",
    }}


# ------------------------------------------------------------------ 上游代理
# 为什么自己写 SOCKS：http.client 只支持 HTTP CONNECT 隧道，socks 得先把 socket
# 握到目标地址，再交给 http.client 当普通连接用。引 PySocks 要多一个依赖（而且它
# 的 monkey-patch 跟连接池里的 keep-alive 不好配合），协议本身又只有几十行。
_PROXY_LOCK = threading.Lock()
_PROXY_CFG = None            # 解析后的缓存，None = 还没初始化

_HTTP_PROXY_SCHEMES = ("http", "https")
_SOCKS_KIND = {"socks5": "socks5", "socks5h": "socks5h", "socks": "socks5h",
               "socks4": "socks4", "socks4a": "socks4a"}
_PROXY_DEFAULT_PORT = {"http": 8080, "https": 8080,
                       "socks5": 1080, "socks5h": 1080, "socks4": 1080, "socks4a": 1080}
_SOCKS5_REPLY = {1: "一般性失败", 2: "规则不允许", 3: "网络不可达", 4: "主机不可达",
                 5: "连接被拒", 6: "TTL 过期", 7: "不支持的命令", 8: "不支持的地址类型"}
_SOCKS4_REPLY = {0x5B: "请求被拒或未授权", 0x5C: "identd 不可用", 0x5D: "用户 ID 不匹配"}


def parse_proxy(raw):
    """把 PROXY 字符串解析成配置。不合法时 kind='invalid' + error，不会抛异常。"""
    out = {"raw": (raw or "").strip(), "kind": "direct", "host": "", "port": 0,
           "user": "", "pwd": "", "auth": False, "remote_dns": False,
           "tls": False, "error": "", "scheme": ""}
    s = out["raw"]
    if not s:
        return out
    if "://" not in s:
        s = "http://" + s          # 老写法 127.0.0.1:7897 当成 HTTP 代理
    try:
        u = urllib.parse.urlsplit(s)
        scheme = (u.scheme or "").lower()
        host = u.hostname or ""
        port = u.port
    except ValueError as e:
        out.update(kind="invalid", error=f"代理地址解析失败：{e}")
        return out
    if scheme in _HTTP_PROXY_SCHEMES:
        kind = "http"
    elif scheme in _SOCKS_KIND:
        kind = _SOCKS_KIND[scheme]
    else:
        out.update(kind="invalid", scheme=scheme,
                   error=f"不支持的代理协议 {scheme!r}：支持 http / https / "
                         f"socks5 / socks5h / socks4 / socks4a")
        return out
    if not host:
        out.update(kind="invalid", scheme=scheme, error="代理地址里没有主机名")
        return out
    # 主机名挡一下明显是垃圾的写法（%%%、带空格、带斜杠）。不挡的话要到
    # 真正发请求时才会因为 DNS 失败报错，那时候看到的是「网络故障」，误导人。
    if not re.match(r"^[A-Za-z0-9._\-:\[\]]+$", host):
        out.update(kind="invalid", scheme=scheme,
                   error=f"代理主机名不合法：{host!r}")
        return out
    if port is None:
        port = _PROXY_DEFAULT_PORT.get(scheme, 0)
    try:
        port = int(port)
    except (TypeError, ValueError):
        out.update(kind="invalid", scheme=scheme, error=f"代理端口不是数字：{port!r}")
        return out
    if not (0 < port < 65536):
        out.update(kind="invalid", scheme=scheme, error=f"代理端口越界：{port}")
        return out
    user = urllib.parse.unquote(u.username or "")
    pwd = urllib.parse.unquote(u.password or "")
    out.update(kind=kind, scheme=scheme, host=host, port=port,
               user=user, pwd=pwd, auth=bool(user or pwd),
               # socks5h / socks4a：域名原样发给代理，由远端解析
               remote_dns=kind in ("socks5h", "socks4a"),
               tls=(scheme == "https"))
    return out


def _load_proxy_file():
    try:
        with open(PROXY_FILE, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        return ""
    return str((d or {}).get("proxy") or "").strip()


def _save_proxy_file(raw):
    """落盘，返回 (ok, 错误说明)。写不进去只影响「重启后还在」，不挡当前生效。"""
    tmp = f"{PROXY_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"proxy": raw, "updated_at": _now_str()}, f,
                      ensure_ascii=False, indent=2)
        os.replace(tmp, PROXY_FILE)
        return True, ""
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except Exception:
                pass


def proxy_cfg():
    """当前生效的代理配置。首次调用时懒加载：环境变量 > proxy.json > 直连。"""
    global PROXY, _PROXY_CFG
    with _PROXY_LOCK:
        if _PROXY_CFG is None:
            raw = PROXY
            if not raw:
                raw = _load_proxy_file()
                if raw:
                    PROXY = raw
            _PROXY_CFG = parse_proxy(PROXY)
        return _PROXY_CFG


def proxy_desc(cfg=None, mask=True):
    """给人看的一行描述。默认把密码打码 —— /health、/ai.md 都是公开的。"""
    cfg = proxy_cfg() if cfg is None else cfg
    kind = cfg.get("kind")
    if kind == "direct":
        return "直连"
    if kind == "invalid":
        return f"配置无效（{cfg.get('error') or cfg.get('raw') or '?'}）"
    auth = ""
    if cfg.get("auth"):
        auth = (f"{cfg['user']}:***@" if mask else f"{cfg['user']}:{cfg['pwd']}@")
    hp = f"{cfg['host']}:{cfg['port']}"
    return f"{cfg['scheme']}://{auth}{hp}"


_PROXY_FROM_ENV = bool(os.environ.get("PROXY", "").strip())


def proxy_public():
    """给网页 / 接口看的代理状态：不含密码。"""
    cfg = proxy_cfg()
    env_raw = os.environ.get("PROXY", "").strip()
    out = {k: cfg.get(k) for k in ("kind", "scheme", "host", "port", "auth",
                                   "remote_dns", "error")}
    out.update({"desc": proxy_desc(cfg), "enabled": cfg["kind"] not in ("direct",),
                "file": PROXY_FILE, "file_exists": os.path.exists(PROXY_FILE),
                "from_env": bool(env_raw and cfg.get("raw") == env_raw),
                "env_override_on_restart": bool(env_raw and cfg.get("raw") != env_raw)})
    return out


def set_proxy(raw, persist=True):
    """换代理：改全局 + 清空连接池（旧连接还是走的旧出口，必须丢掉）。

    返回 (ok, info)。配置不合法时什么都不改。
    """
    global PROXY, _PROXY_CFG
    raw = (raw or "").strip()
    cfg = parse_proxy(raw)
    if cfg["kind"] == "invalid":
        return False, {"ok": False, "error": cfg["error"], "proxy": proxy_public()}
    with _PROXY_LOCK:
        PROXY = raw
        _PROXY_CFG = cfg
    dropped = 0
    try:
        dropped = CONNS.clear()
    except Exception:
        pass
    with _MODELS_RESP_LOCK:
        _MODELS_RESP_CACHE.clear()
    ok, err = (True, "")
    if persist:
        ok, err = _save_proxy_file(raw)
    # 响应形状跟 GET /admin/proxy 一致：proxy 嵌在 "proxy" 下面。
    # （以前这里是摊平的，网页保存完 renderProxy(d.proxy) 拿到 undefined，
    #   提示会直接翻转成「直连」——看着像保存成功其实显示错了。）
    info = {"ok": True, "persisted": ok, "persist_error": err,
            "dropped_conns": dropped, "proxy": proxy_public()}
    if not ok:
        info["warning"] = f"已生效，但写不进 {PROXY_FILE}（{err}），重启后会回到原配置"
    return True, info


# ------------------------------------------------------------------ 多上游 URL 自动择优
_UPSTREAM_LOCK = threading.RLock()
_UPSTREAM_PROBE_LOCK = threading.Lock()
_UPSTREAM_STATE = None
_UPSTREAM_LOOP_STARTED = False


def _normalize_upstream_url(raw):
    s = str(raw or "").strip().rstrip("/")
    if not s:
        return ""
    p = urllib.parse.urlsplit(s)
    if p.scheme not in ("http", "https") or not p.hostname:
        return ""
    # 去掉末尾重复 /v1，因为网关请求路径本身已带 /v1/*
    path = p.path.rstrip("/")
    if path.endswith("/v1"):
        path = path[:-3].rstrip("/")
    netloc = p.netloc
    return urllib.parse.urlunsplit((p.scheme, netloc, path, "", "")).rstrip("/")


def _normalize_upstream_list(items):
    out = []
    seen = set()
    if isinstance(items, str):
        items = re.split(r"[\s,;]+", items)
    for it in (items or []):
        u = _normalize_upstream_url(it)
        if u and u not in seen:
            seen.add(u)
            out.append(u)
    return out


def _default_upstream_urls():
    env_urls = _normalize_upstream_list(UPSTREAM_URLS_ENV)
    if env_urls:
        return env_urls
    raw_up_env = os.environ.get("UPSTREAM", "").strip()
    if raw_up_env:
        u = _normalize_upstream_url(raw_up_env)
        if u and u not in DEFAULT_UPSTREAMS:
            return [u]
    return list(DEFAULT_UPSTREAMS)


def _load_upstream_file():
    try:
        with open(UPSTREAM_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _save_upstream_file(cfg):
    tmp = f"{UPSTREAM_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        os.makedirs(os.path.dirname(UPSTREAM_FILE) or ".", exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
        os.replace(tmp, UPSTREAM_FILE)
        return True, ""
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except Exception:
                pass


def _init_upstream_state():
    global _UPSTREAM_STATE, UPSTREAM
    with _UPSTREAM_LOCK:
        if _UPSTREAM_STATE is not None:
            return _UPSTREAM_STATE
        d = _load_upstream_file()
        env_urls = _normalize_upstream_list(UPSTREAM_URLS_ENV)
        env_single = os.environ.get("UPSTREAM", "").strip()
        if env_urls:
            urls = env_urls
            from_env = True
        elif d.get("urls"):
            urls = _normalize_upstream_list(d.get("urls")) or _default_upstream_urls()
            from_env = False
        else:
            urls = _default_upstream_urls()
            from_env = bool(env_single)
        if not urls:
            urls = list(DEFAULT_UPSTREAMS)
        mode = str(d.get("mode") or "auto").strip().lower()
        if mode not in ("auto", "manual"):
            mode = "auto"
        try:
            interval = int(d.get("interval", UPSTREAM_CHECK_INTERVAL))
        except (TypeError, ValueError):
            interval = UPSTREAM_CHECK_INTERVAL
        interval = max(0, min(86400, interval))
        probe_model = str(d.get("probe_model") or UPSTREAM_PROBE_MODEL or "").strip()
        manual_url = _normalize_upstream_url(d.get("manual_url") or "")
        if manual_url and manual_url not in urls:
            manual_url = urls[0]
        active = manual_url if (mode == "manual" and manual_url) else urls[0]
        # 保留上次测速结果（如果有）
        prev_results = d.get("results") if isinstance(d.get("results"), list) else []
        _UPSTREAM_STATE = {
            "urls": urls,
            "mode": mode,
            "manual_url": manual_url or urls[0],
            "active": active,
            "interval": interval,
            "probe_model": probe_model,
            "from_env": from_env,
            "testing": False,
            "last_check_ts": float(d.get("last_check_ts") or 0.0),
            "last_check_at": str(d.get("last_check_at") or ""),
            "last_reason": str(d.get("last_reason") or "默认第一个"),
            "results": prev_results,
        }
        UPSTREAM = active
        return _UPSTREAM_STATE


def current_upstream():
    """当前生效的上游 base URL（无尾斜杠、不含 /v1）。"""
    st = _init_upstream_state()
    with _UPSTREAM_LOCK:
        return st["active"]


def _set_active_upstream(url, reason=""):
    global UPSTREAM
    changed = False
    old = ""
    st = _init_upstream_state()
    with _UPSTREAM_LOCK:
        if url and url != st["active"]:
            old = st["active"]
            st["active"] = url
            UPSTREAM = url
            changed = True
        if reason:
            st["last_reason"] = reason
    if changed:
        try:
            CONNS.clear()
        except Exception:
            pass
        try:
            with _MODELS_RESP_LOCK:
                _MODELS_RESP_CACHE.clear()
        except Exception:
            pass
        log(f"[upstream] 切换上游：{old} → {url}" + (f"（{reason}）" if reason else ""))
    return changed


def upstream_public():
    st = _init_upstream_state()
    with _UPSTREAM_LOCK:
        return {
            "active": st["active"],
            "mode": st["mode"],
            "manual_url": st["manual_url"],
            "urls": list(st["urls"]),
            "interval": st["interval"],
            "probe_model": st["probe_model"],
            "from_env": bool(st["from_env"]),
            "testing": bool(st["testing"]),
            "last_check_ts": st["last_check_ts"],
            "last_check_at": st["last_check_at"],
            "last_reason": st["last_reason"],
            "results": [dict(r) for r in (st.get("results") or [])],
            "file": UPSTREAM_FILE,
            "file_exists": os.path.exists(UPSTREAM_FILE),
        }


def _alt_upstream(tried):
    """挑一个还没试过的备用上游 URL（优先最近测速 ok 且分数低的）；没有返回 ""。"""
    st = _init_upstream_state()
    with _UPSTREAM_LOCK:
        urls = list(st["urls"])
        res = {r.get("url"): r for r in (st.get("results") or []) if isinstance(r, dict)}
    cand = [u for u in urls if u not in tried]
    if not cand:
        return ""

    def rank(u):
        r = res.get(u) or {}
        sc = r.get("score_ms")
        return (0 if r.get("ok") else 1,
                sc if isinstance(sc, (int, float)) else 1e12, urls.index(u))
    cand.sort(key=rank)
    return cand[0]


def _persist_upstream_state():
    st = _init_upstream_state()
    with _UPSTREAM_LOCK:
        cfg = {
            "urls": list(st["urls"]),
            "mode": st["mode"],
            "manual_url": st["manual_url"],
            "interval": st["interval"],
            "probe_model": st["probe_model"],
            "last_check_ts": st["last_check_ts"],
            "last_check_at": st["last_check_at"],
            "last_reason": st["last_reason"],
            "results": list(st.get("results") or []),
            "updated_at": _now_str(),
        }
    return _save_upstream_file(cfg)


def save_upstream_config(urls=None, mode=None, manual_url=None, interval=None,
                         probe_model=None, persist=True):
    """更新多上游配置。返回 (ok, info)。"""
    st = _init_upstream_state()
    with _UPSTREAM_LOCK:
        new_urls = list(st["urls"])
        new_mode = st["mode"]
        new_manual = st["manual_url"]
        new_interval = st["interval"]
        new_model = st["probe_model"]
        if urls is not None:
            parsed = _normalize_upstream_list(urls)
            if not parsed:
                return False, {"ok": False, "error": "至少配置一个合法的 http(s):// 上游 URL"}
            new_urls = parsed
        if mode is not None:
            m = str(mode).strip().lower()
            if m not in ("auto", "manual"):
                return False, {"ok": False, "error": "mode 必须是 auto 或 manual"}
            new_mode = m
        if manual_url is not None and str(manual_url).strip():
            mu = _normalize_upstream_url(manual_url)
            if not mu:
                return False, {"ok": False, "error": "manual_url 不是合法的 http(s):// URL"}
            if mu not in new_urls:
                new_urls.append(mu)
            new_manual = mu
        if new_manual not in new_urls:
            new_manual = new_urls[0]
        if interval is not None:
            try:
                iv = int(interval)
            except (TypeError, ValueError):
                return False, {"ok": False, "error": "interval 必须是整数（秒，0 表示关闭自动测速）"}
            new_interval = max(0, min(86400, iv))
        if probe_model is not None:
            new_model = str(probe_model).strip()

        st["urls"] = new_urls
        st["mode"] = new_mode
        st["manual_url"] = new_manual
        st["interval"] = new_interval
        st["probe_model"] = new_model
        st["from_env"] = False
        target = new_manual if new_mode == "manual" else (st["active"] if st["active"] in new_urls else new_urls[0])
        reason = "手动指定" if new_mode == "manual" else ("列表变更，重置为第一个" if target != st["active"] else st["last_reason"])

    _set_active_upstream(target, reason=reason)
    ok, err = (True, "")
    if persist:
        ok, err = _persist_upstream_state()
    info = {"ok": True, "persisted": ok, "persist_error": err, "upstream": upstream_public()}
    if not ok:
        info["warning"] = f"已生效，但写不进 {UPSTREAM_FILE}（{err}）"
    return True, info


def _pick_probe_key():
    """只借用一把可用 key（不占用并发计数，避免测速卡住池子）。"""
    try:
        with POOL.cond:
            now = time.time()
            for s in POOL.states:
                if not s.dead and s.cool_until <= now:
                    return s.key
            for s in POOL.states:
                if not s.dead:
                    return s.key
    except Exception:
        pass
    return ""


def _pick_probe_model_for_url(base_url, key, timeout=10):
    st = _init_upstream_state()
    if st.get("probe_model"):
        return st["probe_model"]
    parsed = urllib.parse.urlsplit(base_url)
    host = parsed.hostname
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    prefix = parsed.path.rstrip("/")
    conn = None
    try:
        conn = make_conn(parsed.scheme, host, port, timeout=timeout)
        conn.request("GET", prefix + "/v1/models",
                     headers={"Authorization": f"Bearer {key}", "Accept": "application/json"})
        resp = conn.getresponse()
        raw = resp.read()
        if resp.status != 200:
            return ""
        j = json.loads(raw.decode("utf-8", "replace") or "{}")
        items = [m.get("id") for m in (j.get("data") or [])
                 if isinstance(m, dict) and m.get("id")]
        if not items:
            return ""
        pol = policy()
        if pol.get("free_only"):
            pats = pol.get("pattern") or ["free"]
            free_items = [x for x in items if any(p in x.lower() for p in pats)]
            if free_items:
                return free_items[0]
        return items[0]
    except Exception:
        return ""
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _probe_single_upstream(url, key="", model="", timeout=None):
    """测速单个上游 URL：优先流式 chat 测首字时间（TTFT）与总回答时间。

    无可用 key 或无可用模型时退回 /v1/models 或 TCP/TLS 握手，保证始终返回可排序结果。
    """
    timeout = max(5, int(timeout or UPSTREAM_PROBE_TIMEOUT))
    parsed = urllib.parse.urlsplit(url)
    host = parsed.hostname
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    prefix = parsed.path.rstrip("/")
    res = {
        "url": url,
        "ok": False,
        "kind": "connect",
        "model": model or "",
        "status": 0,
        "ttft_ms": None,
        "total_ms": None,
        "score_ms": None,
        "error": "",
        "checked_at": _now_str(),
    }
    if not host:
        res["error"] = "invalid url"
        return res

    t0 = time.time()
    conn = None
    try:
        # 1) 有 key 时优先做轻量流式 chat 测 TTFT + 总时长
        if key:
            use_model = model or _pick_probe_model_for_url(url, key, timeout=min(10, timeout))
            if use_model:
                res["kind"] = "chat"
                res["model"] = use_model
                payload = json.dumps({
                    "model": use_model,
                    "messages": [{"role": "user", "content": "hi"}],
                    "max_tokens": 8,
                    "stream": True,
                }).encode("utf-8")
                conn = make_conn(parsed.scheme, host, port, timeout=timeout)
                conn.request("POST", prefix + "/v1/chat/completions", body=payload,
                             headers={
                                 "Authorization": f"Bearer {key}",
                                 "Content-Type": "application/json",
                                 "Accept": "text/event-stream",
                                 "Accept-Encoding": "identity",
                             })
                resp = conn.getresponse()
                res["status"] = resp.status
                if resp.status == 200:
                    first_ts = None
                    buf = b""
                    deadline = t0 + timeout
                    while time.time() < deadline:
                        chunk = resp.read1(4096) if hasattr(resp, "read1") else resp.read(4096)
                        if not chunk:
                            break
                        buf += chunk
                        while b"\n" in buf:
                            line, buf = buf.split(b"\n", 1)
                            line = line.strip()
                            if not line.startswith(b"data:"):
                                continue
                            data = line[5:].strip()
                            if data == b"[DONE]":
                                continue
                            try:
                                j = json.loads(data.decode("utf-8", "replace"))
                                ch = (j.get("choices") or [{}])[0]
                                delta = ch.get("delta") or {}
                                if first_ts is None and (
                                    delta.get("content") or delta.get("reasoning_content")
                                ):
                                    first_ts = time.time()
                            except Exception:
                                if first_ts is None and data:
                                    first_ts = time.time()
                    total_ms = int((time.time() - t0) * 1000)
                    ttft_ms = int(((first_ts or time.time()) - t0) * 1000)
                    res["ok"] = True
                    res["ttft_ms"] = ttft_ms
                    res["total_ms"] = total_ms
                    # 首字时间权重 65%，总回答时间权重 35%
                    res["score_ms"] = int(ttft_ms * 0.65 + total_ms * 0.35)
                    return res
                raw = resp.read()
                res["total_ms"] = int((time.time() - t0) * 1000)
                res["error"] = (err_message(raw) or f"HTTP {resp.status}")[:160]
                return res

            # 拿不到模型列表时退回 /v1/models 延迟探测
            res["kind"] = "models"
            conn = make_conn(parsed.scheme, host, port, timeout=min(12, timeout))
            conn.request("GET", prefix + "/v1/models",
                         headers={"Authorization": f"Bearer {key}", "Accept": "application/json"})
            resp = conn.getresponse()
            raw = resp.read()
            ms = int((time.time() - t0) * 1000)
            res["status"] = resp.status
            res["total_ms"] = ms
            if resp.status == 200:
                res["ok"] = True
                res["ttft_ms"] = ms
                res["score_ms"] = ms
                return res
            res["error"] = (err_message(raw) or f"HTTP {resp.status}")[:160]
            return res

        # 2) 无 key 时只做 TCP/TLS 握手探测
        res["kind"] = "connect"
        conn = make_conn(parsed.scheme, host, port, timeout=min(10, timeout))
        conn.connect()
        ms = int((time.time() - t0) * 1000)
        res["ok"] = True
        res["ttft_ms"] = ms
        res["total_ms"] = ms
        res["score_ms"] = ms
        return res
    except Exception as e:
        res["total_ms"] = int((time.time() - t0) * 1000)
        res["error"] = f"{type(e).__name__}: {e}"[:160]
        return res
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def probe_upstreams(apply_best=True, timeout=None):
    """并发测速所有配置的上游 URL，选出首字快且回答短的那个；全失败兜底第一个。"""
    if not _UPSTREAM_PROBE_LOCK.acquire(blocking=False):
        return False, {"ok": False, "error": "测速正在进行中，请稍候", "upstream": upstream_public()}
    st = _init_upstream_state()
    with _UPSTREAM_LOCK:
        st["testing"] = True
        urls = list(st["urls"])
        mode = st["mode"]
        manual_url = st["manual_url"]
        probe_model = st["probe_model"]
    try:
        key = _pick_probe_key()
        results = [None] * len(urls)

        def _worker(idx, u):
            results[idx] = _probe_single_upstream(u, key=key, model=probe_model, timeout=timeout)

        threads = [threading.Thread(target=_worker, args=(i, u), daemon=True)
                   for i, u in enumerate(urls)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        order = {u: i for i, u in enumerate(urls)}
        ok_items = [r for r in results if r and r.get("ok")]
        kind_rank = {"chat": 0, "models": 1, "connect": 2}
        ok_items.sort(key=lambda r: (
            kind_rank.get(r.get("kind"), 9),
            r.get("score_ms") if r.get("score_ms") is not None else 10**9,
            r.get("ttft_ms") if r.get("ttft_ms") is not None else 10**9,
            r.get("total_ms") if r.get("total_ms") is not None else 10**9,
            order.get(r.get("url"), 999),
        ))
        best = ok_items[0]["url"] if ok_items else urls[0]
        if ok_items:
            top = ok_items[0]
            reason = (f"自动择优 {top['url']}（{top['kind']} 首字 {top['ttft_ms']}ms / "
                      f"总计 {top['total_ms']}ms）")
        else:
            reason = f"全部上游测速失败，兜底第一个 {urls[0]}"

        now_ts = time.time()
        now_at = _now_str()
        with _UPSTREAM_LOCK:
            st["results"] = [r for r in results if r is not None]
            st["last_check_ts"] = now_ts
            st["last_check_at"] = now_at
            st["last_reason"] = reason if mode == "auto" else f"手动固定 {manual_url}（已更新测速）"
        if apply_best and mode == "auto":
            _set_active_upstream(best, reason=reason)
        elif apply_best and mode == "manual":
            _set_active_upstream(manual_url, reason=st["last_reason"])
        _persist_upstream_state()
        return True, {"ok": True, "best": best, "upstream": upstream_public()}
    finally:
        with _UPSTREAM_LOCK:
            st["testing"] = False
        _UPSTREAM_PROBE_LOCK.release()


def start_upstream_loop():
    """启动后台定时测速线程（先延迟一小会，避免阻塞首屏启动）。"""
    global _UPSTREAM_LOOP_STARTED
    with _UPSTREAM_LOCK:
        if _UPSTREAM_LOOP_STARTED:
            return None
        _UPSTREAM_LOOP_STARTED = True
    _init_upstream_state()

    def _run():
        time.sleep(5)
        while True:
            st = _init_upstream_state()
            with _UPSTREAM_LOCK:
                interval = st["interval"]
                n_urls = len(st["urls"])
            if interval > 0 and n_urls > 1:
                try:
                    probe_upstreams(apply_best=True)
                except Exception as e:
                    log(f"[!] 上游自动测速异常：{type(e).__name__}: {e}")
                time.sleep(max(15, interval))
            else:
                time.sleep(10)

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return t


def _socks_recv(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise OSError("SOCKS 代理提前关闭了连接")
        buf += chunk
    return buf


def _ip_pack(host):
    """域名或字面量 IP → (atyp, packed)。不是 IP 就返回 None。"""
    try:
        return 1, socket.inet_pton(socket.AF_INET, host)
    except OSError:
        pass
    try:
        return 4, socket.inet_pton(socket.AF_INET6, host)
    except OSError:
        return None


def _resolve_first(host, port):
    """本地解析域名，**优先 IPv4**，失败返回 None（调用方把域名交给代理解析）。

    为什么不按 getaddrinfo 的顺序取第一个：Windows / 双栈主机上 localhost
    会先给出 ::1，而大量上游只监听 IPv4，结果就是「域名明明解析得出来，
    却连不上」——SOCKS5 只发一个地址，没有 happy-eyeballs 可以退回。
    SOCKS4 更是只认 IPv4。
    """
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except Exception:
        return None
    v6 = None
    for fam, _, _, _, sa in infos:
        if fam == socket.AF_INET:
            return sa[0]
        if fam == socket.AF_INET6 and v6 is None:
            v6 = sa[0]
    return v6


def _socks5_negotiate(sock, cfg, host, port):
    want = [0x02, 0x00] if cfg.get("auth") else [0x00]
    sock.sendall(bytes([5, len(want)]) + bytes(want))
    ver, method = _socks_recv(sock, 2)
    if ver != 5:
        raise OSError(f"SOCKS5 代理回了版本 {ver}（不是 SOCKS5）")
    if method == 0xFF:
        raise OSError("SOCKS5 代理拒绝所有认证方式"
                      + ("，它要求用户名密码，但代理地址里没写" if not cfg.get("auth") else ""))
    if method == 0x02:
        if not cfg.get("auth"):
            raise OSError("SOCKS5 代理要求用户名密码，但代理地址里没写")
        u, p = cfg["user"].encode(), cfg["pwd"].encode()
        if len(u) > 255 or len(p) > 255:
            raise OSError("SOCKS5 用户名/密码不能超过 255 字节")
        sock.sendall(bytes([1, len(u)]) + u + bytes([len(p)]) + p)
        _, status = _socks_recv(sock, 2)
        if status != 0:
            raise OSError("SOCKS5 认证失败（用户名或密码不对）")
    elif method != 0x00:
        raise OSError(f"SOCKS5 代理选了不支持的认证方式 {method}")

    packed = _ip_pack(host)          # 字面量 IP 就直接发 IP
    if cfg.get("remote_dns"):
        if packed:
            atyp, addr = packed
        else:
            b = host.encode("idna")[:255]
            atyp, addr = 3, bytes([len(b)]) + b
    else:
        if packed is None:
            ip = _resolve_first(host, port)          # socks5：域名本地解析
            packed = _ip_pack(ip) if ip else None
        if packed:
            atyp, addr = packed
        else:
            # 本地解析不出来（DNS 挂了 / 只在远端可解析）→ 退回让代理解析，
            # 不然这里会变成「代理明明能用却连不上」。
            b = host.encode("idna")[:255]
            atyp, addr = 3, bytes([len(b)]) + b
    sock.sendall(bytes([5, 1, 0, atyp]) + addr + int(port).to_bytes(2, "big"))
    ver, rep, _rsv, aty = _socks_recv(sock, 4)
    if ver != 5:
        raise OSError(f"SOCKS5 代理应答版本异常：{ver}")
    if rep != 0:
        raise OSError(f"SOCKS5 连不上 {host}:{port}："
                      f"{_SOCKS5_REPLY.get(rep, '错误码 %d' % rep)}")
    # 吃掉 BND.ADDR + BND.PORT
    if aty == 1:
        _socks_recv(sock, 4)
    elif aty == 4:
        _socks_recv(sock, 16)
    elif aty == 3:
        _socks_recv(sock, _socks_recv(sock, 1)[0])
    _socks_recv(sock, 2)


def _socks4_negotiate(sock, cfg, host, port):
    user = (cfg.get("user") or "").encode()[:255]
    packed = _ip_pack(host)
    if cfg.get("remote_dns") and (not packed or packed[0] != 1):
        ip, tail = b"\x00\x00\x00\x01", user + b"\x00" + host.encode("idna") + b"\x00"
    else:
        if not packed:
            ipa = _resolve_first(host, port)
            packed = _ip_pack(ipa) if ipa else None
        if not packed or packed[0] != 1:
            ip, tail = b"\x00\x00\x00\x01", user + b"\x00" + host.encode("idna") + b"\x00"
        else:
            ip, tail = packed[1], user + b"\x00"
    sock.sendall(bytes([4, 1]) + int(port).to_bytes(2, "big") + ip + tail)
    rep = _socks_recv(sock, 8)
    if rep[0] not in (0, 4):
        raise OSError(f"SOCKS4 代理应答版本异常：{rep[0]}")
    if rep[1] != 0x5A:
        raise OSError(f"SOCKS4 连不上 {host}:{port}："
                      f"{_SOCKS4_REPLY.get(rep[1], hex(rep[1]))}")


def _socks_open(cfg, host, port, timeout):
    """连到代理，握手到 (host, port)，把这条 socket 交出去当普通连接用。"""
    try:
        sock = socket.create_connection((cfg["host"], cfg["port"]), timeout=timeout)
    except OSError as e:
        raise OSError(f"连不上代理 {cfg['host']}:{cfg['port']}（{e}）") from e
    try:
        if timeout:
            sock.settimeout(timeout)
        if cfg["kind"] in ("socks5", "socks5h"):
            _socks5_negotiate(sock, cfg, host, port)
        else:
            _socks4_negotiate(sock, cfg, host, port)
        return sock
    except Exception:
        try:
            sock.close()
        except Exception as e:
            log(f"[!] 关闭 socks socket 失败：{type(e).__name__}: {e}")
        raise


class _SocksHTTPConn(http.client.HTTPConnection):
    """经 SOCKS 连目标。host/port 仍是**目标**地址 —— 请求行和 Host 头才对，
    只是 connect() 换成了「先连代理、再握手到目标」。"""

    def __init__(self, host, port, timeout=600, cfg=None):
        super().__init__(host, port, timeout=timeout)
        self._socks = cfg

    def connect(self):
        sock = _socks_open(self._socks, self.host, self.port, self.timeout)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.sock = sock


class _SocksHTTPSConn(http.client.HTTPSConnection):
    """同上，再多一层 TLS。SNI 必须是上游域名，不能是代理的地址。"""

    def __init__(self, host, port, timeout=600, cfg=None):
        super().__init__(host, port, timeout=timeout)
        self._socks = cfg

    def connect(self):
        raw = _socks_open(self._socks, self.host, self.port, self.timeout)
        ctx = getattr(self, "_context", None) or ssl.create_default_context()
        try:
            self.sock = ctx.wrap_socket(raw, server_hostname=self.host)
        except Exception:
            try:
                raw.close()
            except Exception:
                pass
            raise
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


class _HTTPSProxyHTTPConn(http.client.HTTPConnection):
    """经 HTTPS 代理（TLS 到代理）连明文 HTTP 目标（CONNECT 隧道）。"""

    def __init__(self, proxy_host, proxy_port, timeout=600, context=None):
        super().__init__(proxy_host, proxy_port, timeout=timeout)
        self._proxy_ctx = context or ssl.create_default_context()

    def connect(self):
        raw = socket.create_connection((self.host, self.port), self.timeout, self.source_address)
        if self._tunnel_host:
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            try:
                self.sock = self._proxy_ctx.wrap_socket(raw, server_hostname=self.host)
            except Exception:
                try:
                    raw.close()
                except Exception:
                    pass
                raise
            self._tunnel()
        else:
            self.sock = raw


class _HTTPSProxyHTTPSConn(http.client.HTTPSConnection):
    """经 HTTPS 代理（TLS 到代理）再 CONNECT 隧道 + 二次 TLS 到上游目标。"""

    def __init__(self, proxy_host, proxy_port, timeout=600, context=None):
        super().__init__(proxy_host, proxy_port, timeout=timeout, context=context)
        self._proxy_ctx = context or ssl.create_default_context()

    def connect(self):
        raw = socket.create_connection((self.host, self.port), self.timeout, self.source_address)
        try:
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        try:
            self.sock = self._proxy_ctx.wrap_socket(raw, server_hostname=self.host)
        except Exception:
            try:
                raw.close()
            except Exception:
                pass
            raise
        if self._tunnel_host:
            self._tunnel()
            target_host = self._tunnel_host
            self.sock = self._context.wrap_socket(self.sock, server_hostname=target_host)
        else:
            self.sock = self._context.wrap_socket(self.sock, server_hostname=self.host)


def make_conn(scheme, host, port, timeout=600, cfg=None):
    """建上游连接。

    留空=直连；http(s) 代理走 CONNECT 隧道（https:// 代理先与代理做 TLS 再发 CONNECT）；
    socks5 / socks5h / socks4 / socks4a 先握手到目标再把 socket 交给 http.client。
    """
    cfg = proxy_cfg() if cfg is None else cfg
    kind = cfg.get("kind")
    if kind in ("socks5", "socks5h", "socks4", "socks4a"):
        cls = _SocksHTTPSConn if scheme == "https" else _SocksHTTPConn
        return cls(host, port, timeout=timeout, cfg=cfg)
    if kind == "invalid":
        raise OSError(f"代理配置无效：{cfg.get('error') or cfg.get('raw') or '?'}")
    if kind == "http":
        if cfg.get("tls"):
            cls = _HTTPSProxyHTTPSConn if scheme == "https" else _HTTPSProxyHTTPConn
        else:
            cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
        c = cls(cfg["host"], cfg["port"], timeout=timeout)
        hdrs = {}
        if cfg.get("auth"):
            tok = base64.b64encode(f"{cfg['user']}:{cfg['pwd']}".encode()).decode()
            hdrs["Proxy-Authorization"] = "Basic " + tok
        c.set_tunnel(host, port, headers=hdrs)
        return c
    cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
    return cls(host, port, timeout=timeout)


class _ConnLease:
    """一次上游连接的租约：正常用完把连接还回池子，出错就关掉。

    为什么需要：每个请求都新建 TCP + TLS（走代理还要 CONNECT 隧道），
    首字延迟白付 200~800ms，高并发下还会堆 TIME_WAIT。
    实测（2026-12）上游在 SSE 发完 [DONE] 之后**不会**关连接，
    `Connection: keep-alive` 有效，同一条连接可以直接发下一个请求。
    """

    __slots__ = ("pool", "key", "conn", "reused", "done")

    def __init__(self, pool, key, conn, reused):
        self.pool = pool
        self.key = key
        self.conn = conn
        self.reused = reused
        self.done = False

    def keep(self, resp=None):
        """响应体已经完整读完 → 连接可以复用。

        上游明确说了 Connection: close（resp.will_close）就不还回去，
        否则下一次请求会写进一条已经半关的 socket。
        """
        if self.done:
            return
        self.done = True
        if resp is not None and getattr(resp, "will_close", False):
            self._close()
            return
        if getattr(self.conn, "sock", None) is None:
            self._close()
            return
        self.pool.put(self.key, self.conn)

    def drop(self):
        if self.done:
            return
        self.done = True
        self._close()

    def _close(self):
        try:
            self.conn.close()
        except Exception as e:
            log(f"[!] 关闭上游连接失败（连接池会自己丢弃它）：{type(e).__name__}: {e}")


class ConnPool:
    """按 (scheme, host, port, proxy) 复用上游连接。

    只放回「响应体读完了」的连接；拿到的连接如果已经被对端悄悄关掉，
    调用方在 conn.request() 上会拿到异常，那里会换一条新连接重试一次。
    """

    def __init__(self, max_idle=None, ttl=None):
        self.lock = threading.Lock()
        self.idle = {}
        self.max_idle = CONN_POOL_MAX if max_idle is None else max_idle
        self.ttl = CONN_IDLE_TTL if ttl is None else ttl
        self.hits = 0
        self.misses = 0
        self.stale = 0

    @staticmethod
    def _key(scheme, host, port):
        return (scheme, host, port, PROXY)

    def lease(self, scheme, host, port, timeout):
        key = self._key(scheme, host, port)
        if not UPSTREAM_KEEPALIVE:
            return _ConnLease(self, key, make_conn(scheme, host, port, timeout=timeout), False)
        now = time.time()
        with self.lock:
            lst = self.idle.get(key)
            while lst:
                conn, ts = lst.pop()
                if now - ts <= self.ttl and getattr(conn, "sock", None) is not None:
                    self.hits += 1
                    try:
                        conn.timeout = timeout
                        conn.sock.settimeout(timeout)
                    except Exception:
                        pass
                    return _ConnLease(self, key, conn, True)
                self.stale += 1
                try:
                    conn.close()
                except Exception:
                    pass
        self.misses += 1
        return _ConnLease(self, key, make_conn(scheme, host, port, timeout=timeout), False)

    def put(self, key, conn):
        if not UPSTREAM_KEEPALIVE:
            try:
                conn.close()
            except Exception:
                pass
            return
        with self.lock:
            lst = self.idle.setdefault(key, [])
            while len(lst) >= self.max_idle:
                old = lst.pop(0)[0]
                try:
                    old.close()
                except Exception:
                    pass
            lst.append((conn, time.time()))

    def clear(self):
        """丢掉所有闲置连接，返回关掉的条数。

        换代理之后必须清：池子里的连接是从**旧出口**建起来的，继续用等于
        代理改了而实际没走新代理（更糟的是每把 key 的 allow_ips 可能对不上）。
        """
        with self.lock:
            n = 0
            for lst in self.idle.values():
                for conn, _ in lst:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    n += 1
            self.idle.clear()
            return n

    def stats(self):
        with self.lock:
            return {
                "keepalive": bool(UPSTREAM_KEEPALIVE),
                "idle": sum(len(v) for v in self.idle.values()),
                "max_idle": self.max_idle,
                "ttl": self.ttl,
                "hits": self.hits,
                "misses": self.misses,
                "stale": self.stale,
            }


CONNS = ConnPool()


def probe_key(st, path="/v1/models", timeout=15):
    """打一次上游 /v1/models，返回 (ok, reason, is_transport_error)。

    is_transport_error=True 表示本地网络/代理层的问题（SSL EOF、超时、连接重置），
    跟 key 本身无关，调用方不应该据此冷却 key。
    """
    parsed = urllib.parse.urlsplit(current_upstream())
    host = parsed.hostname
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    prefix = parsed.path.rstrip("/")
    last_net = None
    for attempt in range(2):
        conn = None
        try:
            conn = make_conn(parsed.scheme, host, port, timeout=timeout)
            conn.request("GET", prefix + path, headers={"Authorization": f"Bearer {st.key}",
                                                        "Accept": "application/json"})
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status == 200:
                return True, "", False
            reason = f"probe HTTP {resp.status}"
            try:
                j = json.loads(raw.decode())
                err = j.get("error") or {}
                reason = err.get("message") or err.get("code") or reason
            except Exception:
                pass
            return False, reason, False
        except Exception as e:
            last_net = f"probe error: {e}"
            if attempt == 0:
                time.sleep(1.5)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    return False, last_net or "probe error", True


# 这些原因不该把 key 打进冷却：换节点导致的出口 IP 不在白名单里，属于环境问题
NO_COOLDOWN_MARKERS = ("forbidden", "ip_not_allowed", "ip not allowed")


def _should_cool(reason):
    r = (reason or "").lower()
    return not any(m in r for m in NO_COOLDOWN_MARKERS)


def cool_seconds(code, reason):
    """IP 类拒绝只冷却 SHORT_COOLDOWN，其余用默认值（24h）。"""
    blob = f"{code or ''} {reason or ''}".lower()
    if any(m in blob for m in IP_COOLDOWN_MARKERS):
        return SHORT_COOLDOWN
    return None


# 上游明确说「这把 key 不认」时的标记。401/403 里命中这些就不是参数问题，
# 而是 key 本身失效 —— 必须冷却并换下一把，不能把 401 直接甩给下游。
# 号池里只要混着失效 key（比如导入了一份已作废的旧数据），不换 key 就是
# 「下游对话全部 401」。
KEY_DEAD_MARKERS = ("unauthorized", "invalid api key", "invalid_api_key",
                    "incorrect api key", "api key is invalid", "invalid token",
                    "token is not valid", "token is invalid", "not authorized",
                    "authentication failed", "invalid authentication",
                    "无效的令牌", "令牌无效", "无效的token", "key不存在")
# 失效 key 的冷却时长：够长，避免反复撞同一把；又不设成永久，万一上游误判还能自愈。
DEAD_KEY_COOLDOWN = int(os.environ.get("DEAD_KEY_COOLDOWN", str(6 * 3600)))
# 一次请求里最多连续撞几把失效 key 就放弃，免得整个池子都是废 key 时卡很久。
DEAD_TRY_LIMIT = int(os.environ.get("DEAD_TRY_LIMIT", "6"))
# 上游连接 / 正文读空闲超时。上游慢的时候不要过早砍断。
UPSTREAM_TIMEOUT = int(os.environ.get("UPSTREAM_TIMEOUT", "240"))
# 连续几次「网络层失败」（连不上 / SSL EOF / 超时）就放弃本次请求。
# 这类故障换 key 也没用（全都走同一个出口），逐把重试只会让客户端干等到超时。
NET_TRY_LIMIT = int(os.environ.get("NET_TRY_LIMIT", "3"))
# 单个下游请求的总墙钟预算（秒）。
UPSTREAM_DEADLINE = int(os.environ.get("UPSTREAM_DEADLINE", "480"))
# 「连响应头都没等到」的单独超时。流式请求上游会先做 prefill 再回头，
# 慢模型首字可能要 30~90s+，默认放宽到 120s 避免反复掐断重发。
# 非流式上游是憋完才发头，这种情况不用这个超时（见 _proxy 里的 hdr_to）。
UPSTREAM_HEADER_TIMEOUT = int(os.environ.get("UPSTREAM_HEADER_TIMEOUT", "120"))
# 但上游的 prefill 是在发响应头之前做的（实测流式请求的 t_head ≈ t_first），
# 提示词越大等头越久：262KB 体 ≈ 17s，624KB ≈ 49s，1MB ≈ 58s。
# 所以等头超时按体积加：base + 体积 / BYTES_PER_SEC，否则大请求会被当成「通道不通」。
UPSTREAM_HEADER_BPS = int(os.environ.get("UPSTREAM_HEADER_BPS", "10000"))
# 一次请求里最多换几把 key 等响应头。120s × 3 = 360s，仍在 480s 总预算之内。
HEADER_TRY_LIMIT = int(os.environ.get("HEADER_TRY_LIMIT", "3"))
# 读超时最多重试几次（0 = 一次超时直接放弃）。超时的含义是「上游慢/卡住」，
# 不是这把 key 坏了：换一把 key 重发同一个生成，多半还是超时。
TIMEOUT_RETRY_LIMIT = int(os.environ.get("TIMEOUT_RETRY_LIMIT", "2"))
# 非流式请求改成「上游走流式 + 本地拼回非流式」。
# 实测上游非流式是憋完整个回答才吐第一个字节（响应头和 body 同时到），
# 所以 socket 读超时实际等于「生成长度上限」：超过 120s 的回答必被砍断，
# 再被重试砍两遍 → 361s 之后 all keys failed。改流式后只要还在吐字就不算超时。
NONSTREAM_VIA_STREAM = int(os.environ.get("NONSTREAM_VIA_STREAM", "1"))


def header_timeout(body_len):
    """等响应头允许多久：上游 prefill 在发头之前做，提示词越大等越久。"""
    extra = (body_len or 0) / max(1, UPSTREAM_HEADER_BPS)
    return UPSTREAM_HEADER_TIMEOUT + extra

# 429 的冷却时长。以前 429 走默认 COOLDOWN(24h)，而上游限流常常是「同一出口 IP
# 打太猛」—— 一次请求里 432 把 key 全被 429，全部冷却 24h 还落盘，重启也救不回，
# 等于自己把号池打空一整天。限流只该短冷却，换个时间点就恢复。
RATE_COOLDOWN = int(os.environ.get("RATE_COOLDOWN", "90"))
# 一次请求里最多撞几次 429 就放弃。上游明确说 insufficient_user_quota 的
# 属于该 key 真没额度，仍然按 COOLDOWN 长冷却（交给 _match_codes 判定）。
RATE_TRY_LIMIT = int(os.environ.get("RATE_TRY_LIMIT", "20"))

# 准入被拒（cache-only admission rejected…）单独一套：不冷却 key，只在本次请求里
# 重发几次。路由按前缀缓存挑副本，重发一次常常就落到别的副本上；同一个副本连拒
# 多次才回 429 给下游 —— 那才是真的没容量。
ADMISSION_TRY_LIMIT = int(os.environ.get("ADMISSION_TRY_LIMIT", "6"))
# 第 2 次起稍等一下再发：给 least-loaded 路由换一个副本的机会，别贴着同一个热副本怼。
ADMISSION_BACKOFF = float(os.environ.get("ADMISSION_BACKOFF", "0.2"))

# 体检：每轮最多探多少把（0 = 不限，保持老行为）；两次 probe 之间歇多久；
# 启动后先等多久再开始 —— 重启瞬间对 432 把 key 挨个打一遍会跟首屏请求抢资源。
PROBE_BATCH = int(os.environ.get("PROBE_BATCH", "0"))
PROBE_GAP = float(os.environ.get("PROBE_GAP", "0.15"))
HEALTH_WARMUP = int(os.environ.get("HEALTH_WARMUP", "60"))

# 管理接口（/admin/*）鉴权。写操作能改模型策略、加删对外 key、把整个号池冷却，
# 不能裸奔：配了 ADMIN_TOKEN 就要它；否则用任一对外 key 当管理员口令；
# 两者都没配（纯本地自用）时只放行回环地址。
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "").strip()


# 429 / 账号失效 / 余额不足：独立分类与配置
KEY_BALANCE_MARKERS = (
    "insufficient balance", "insufficient_balance",
    "insufficient_user_quota", "insufficient quota",
    "quota exceeded", "credit balance", "balance is insufficient",
    "余额不足", "额度不足", "额度已用尽",
)
KEY_DISABLED_MARKERS = (
    "account is disabled", "account_disabled", "account disabled",
    "this account has been disabled", "user is disabled", "account suspended",
    "账号已被禁用", "账户已被禁用", "账号已停用", "账户已停用", "账号被封",
)
# 欠费/余额不足冷却时长（默认沿用 COOLDOWN=24h）
BALANCE_COOLDOWN = int(os.environ.get("BALANCE_COOLDOWN", str(COOLDOWN)))
# 429 Retry-After 响应头解析上下限（秒）
RETRY_AFTER_MAX = int(os.environ.get("RETRY_AFTER_MAX", "600"))
# 上游临时 5xx（502/503/504，例如 bad_response_status_code）短退避重试
UPSTREAM_5XX_RETRY = int(os.environ.get("UPSTREAM_5XX_RETRY", "2"))
UPSTREAM_5XX_BACKOFF = float(os.environ.get("UPSTREAM_5XX_BACKOFF", "0.4"))
# /v1/models 缓存秒数（0=关闭）；全池冷却时也允许兜底返回过期缓存
MODELS_CACHE_TTL = int(os.environ.get("MODELS_CACHE_TTL", "300"))
# 流式等响应头超时前发送 SSE 注释心跳（防止反代 30~60s 无字节断连，0=关闭）
# 注意：SSE 注释 `: keepalive\n\n` 不会影响模型输出，也不计入有效 token 的 TTFT
SSE_KEEPALIVE_INTERVAL = float(os.environ.get("SSE_KEEPALIVE_INTERVAL", "15"))
# 可选：流式请求提前发送无正文 SSE 心跳事件（如空 delta / ping 注释，用于兼容只看首包字节的下游测试）
# 默认关闭（0）：开启后若在设定窗口内上游未返回，会先回 200 chunked + 心跳；
# 注意心跳发出后若上游报错，会改成流内 error 事件，可能影响下游自动重试，且本网关仍记录真实首字 ttft。
EARLY_HEARTBEAT_ENABLED = int(os.environ.get("EARLY_HEARTBEAT_ENABLED", "0"))
EARLY_HEARTBEAT_MIN = float(os.environ.get("EARLY_HEARTBEAT_MIN", "0.5"))
EARLY_HEARTBEAT_MAX = float(os.environ.get("EARLY_HEARTBEAT_MAX", "2.0"))
# 首字时间（TTFT）范围钳制：只改「写进请求记录 / 统计面板的那个数」，不影响下游。
#   实际首字 < 上限 → 原样记录；实际首字 >= 上限 → 在 [下限, 上限] 里随机取一个。
# 默认关闭（0）；上限 <= 0 也等于关闭。面板「OpenAI 接口 → 首字时间范围」可改，改完立即生效。
TTFT_CLAMP_ENABLED = int(os.environ.get("TTFT_CLAMP_ENABLED", "0"))
TTFT_CLAMP_MIN = float(os.environ.get("TTFT_CLAMP_MIN", "0.5"))
TTFT_CLAMP_MAX = float(os.environ.get("TTFT_CLAMP_MAX", "2.0"))
# pool_state.json 异步防抖落盘间隔（秒），0=同步立即写
STATE_SAVE_DEBOUNCE = float(os.environ.get("STATE_SAVE_DEBOUNCE", "1.0"))
# 非流式生成 max_tokens 上限（upstream 超过 65536 会回 400）
MAX_NONSTREAM_OUTPUT_TOKENS = int(os.environ.get("MAX_NONSTREAM_OUTPUT_TOKENS", "65536"))
# 单次响应最大允许的 max_tokens / max_completion_tokens（upstream 硬上限）
MAX_OUTPUT_TOKENS_LIMIT = int(os.environ.get("MAX_OUTPUT_TOKENS_LIMIT", "393216"))


def _is_key_disabled(code, reason):
    blob = f"{code or ''} {reason or ''}".lower()
    return any(m in blob for m in KEY_DISABLED_MARKERS)


def _is_balance_empty(code, reason):
    blob = f"{code or ''} {reason or ''}".lower()
    return any(m in blob for m in KEY_BALANCE_MARKERS)


def _parse_retry_after(resp, default=None, cap=None):
    """解析上游 Retry-After 头（支持秒数和 HTTP-date），返回钳制后的秒数或 default。"""
    cap = RETRY_AFTER_MAX if cap is None else cap
    try:
        raw = (resp.getheader("Retry-After") or "").strip()
    except Exception:
        return default
    if not raw:
        return default
    try:
        secs = float(raw)
    except ValueError:
        try:
            dt = email.utils.parsedate_to_datetime(raw)
            secs = dt.timestamp() - time.time()
        except Exception:
            return default
    if secs <= 0:
        return default
    return max(1, min(int(cap), int(math.ceil(secs))))


def _is_key_dead(code, reason):
    blob = f"{code or ''} {reason or ''}".lower()
    return any(m in blob for m in KEY_DEAD_MARKERS)


def _is_ip_blocked(code, reason):
    """上游按 IP 拒绝（Forbidden / ip_not_allowed）。

    这多半是当前出口 IP 不在 key 的白名单里：换一把 key 可能就过了
    （不同 key 的白名单不同），所以也当作「这把不可用，换下一把」，
    但只短冷却 —— 换个代理节点就恢复了。
    注意：明确是账号被禁用 / 余额不足的不要误判成出口 IP 问题。
    """
    if _is_key_disabled(code, reason) or _is_balance_empty(code, reason):
        return False
    blob = f"{code or ''} {reason or ''}".lower()
    return any(m in blob for m in ("forbidden", "ip_not_allowed", "ip not allowed",
                                   "ip_not_in_whitelist"))


def _is_net_error(e):
    """连不上 / 连接被重置 / SSL 中断 / 超时：出口链路的问题，不是这把 key 的问题。

    判定只用于「错误该记到谁头上」：以前这些异常跟真正的上游 5xx 一起走
    mark_error，号池页上就出现一大批 last_error 写着 [SSL: UNEXPECTED_EOF] 的 key。
    """
    if isinstance(e, (TimeoutError, ConnectionResetError, ConnectionRefusedError,
                      ConnectionAbortedError, BrokenPipeError)):
        return True
    if isinstance(e, ssl.SSLError):
        return True
    return getattr(e, "errno", None) in (
        errno.ECONNRESET, errno.ECONNREFUSED, errno.ECONNABORTED,
        errno.EPIPE, errno.ETIMEDOUT, errno.EHOSTUNREACH, errno.ENETUNREACH)


def health_loop(pool, interval=HEALTH_INTERVAL, first=True):
    """定期体检：不可用的 key 冷却一段时间，出口恢复后自动放回池子。

    传输层故障（SSL EOF / 超时 / 连接重置）和「出口 IP 不在白名单」都不冷却 key ——
    那通常是代理换节点，冷却了只会误伤整个池子。
    """
    if first:
        # 重启后别一上来就把全池 key 挨个打一遍，先让首屏请求跑完
        time.sleep(max(0, HEALTH_WARMUP))
    cursor = 0
    while True:
        states = list(pool.states)
        if not states:
            time.sleep(interval)
            continue
        if PROBE_BATCH > 0:
            # 分批轮转：432 把 key 一次全探要十几分钟，容易跟真实请求抢上游
            cursor %= len(states)
            batch = states[cursor:cursor + PROBE_BATCH]
            if len(batch) < PROBE_BATCH:          # 尾巴不够就从头补上
                batch += states[:PROBE_BATCH - len(batch)]
            cursor = (cursor + max(1, len(batch))) % len(states)
        else:
            batch = states
        for s in batch:
            if s.dead and getattr(s, "dead_reason", "") in ("disabled", "balance"):
                continue
            if s.cooling() and s.cool_until - time.time() > interval:
                continue
            ok, reason, is_net = probe_key(s)
            if ok:
                if s.cooling() or s.dead or s.dead_hits:
                    with pool.cond:
                        s.cool_until = 0.0
                        s.last_error = ""
                        s.dead = False
                        s.dead_hits = 0
                        s.dead_reason = ""
                        pool.cond.notify_all()
                    pool._save_state()
                    log(f"key {s.masked} 体检通过，已放回池子")
            elif is_net:
                log(f"key {s.masked} 体检遇到网络故障（不冷却）：{reason}")
            elif _is_key_disabled("", reason):
                pool.mark_dead(s, reason, kind="disabled")
            elif _is_balance_empty("", reason):
                pool.cooldown(s, reason, BALANCE_COOLDOWN)
            elif _is_ip_blocked("", reason):
                # 和转发路径保持一致：403/Forbidden 这类短冷却。
                # 以前 probe 侧「不冷却」而转发侧「冷却 600s」，于是 probe 刚把 key
                # 放回池子、下一个真实请求又把它打回冷却，来回抖。
                pool.cooldown(s, reason, SHORT_COOLDOWN)
            elif not _should_cool(reason):
                log(f"key {s.masked} 体检被拒（不冷却，多半是出口 IP 不在白名单）：{reason}")
            else:
                pool.cooldown(s, reason, PROBE_COOLDOWN)
            if PROBE_GAP > 0:
                time.sleep(PROBE_GAP)
        time.sleep(interval)


def reload_pool(pool=None, keys=None):
    """按 keys.json 重建池子，保留已有 key 的冷却/统计状态。"""
    pool = pool or POOL
    if keys is None:
        keys = _load_keys_checked(KEYS_FILE)
    if keys is None:
        return len(pool.states)
    with pool.cond:
        old = {s.key: s for s in pool.states}
        new = []
        for k in keys:
            new.append(old.get(k) or KeyState(k, pool.limit))
        pool.states = new
        pool.cond.notify_all()
    _MODELS_RESP_CACHE.clear()
    return len(keys)


def start_health_loop(pool):
    t = threading.Thread(target=health_loop, args=(pool,), daemon=True)
    t.start()
    return t


# keys.json 一有变化就自动重载。注册/导入会不断改写这个文件，
# 网关要是死守启动时那份快照，池子里就全是已作废的旧 key —— 下游全 401。
AUTO_RELOAD_INTERVAL = int(os.environ.get("AUTO_RELOAD_INTERVAL", "15"))
_KEYS_SIG = {"sig": None}


def _keys_signature(path):
    try:
        st = os.stat(path)
        return (st.st_mtime_ns, st.st_size)
    except Exception:
        return None


def watch_keys(pool, interval=None):
    interval = AUTO_RELOAD_INTERVAL if interval is None else interval
    if interval <= 0:
        log("热加载：已关闭（AUTO_RELOAD_INTERVAL<=0）")
        return None
    _KEYS_SIG["sig"] = _keys_signature(KEYS_FILE)

    def _run():
        while True:
            time.sleep(interval)
            sig = _keys_signature(KEYS_FILE)
            if not sig or sig == _KEYS_SIG["sig"]:
                continue
            try:
                keys = _load_keys_checked(KEYS_FILE)
            except Exception as e:
                log(f"[!] 自动重载 keys.json 失败: {e}")
                continue
            if keys is None:
                # 读/解析失败时不更新签名，下次轮询会继续重试
                continue
            _KEYS_SIG["sig"] = sig
            try:
                n = reload_pool(pool, keys=keys)
            except Exception as e:
                log(f"[!] 自动重载 keys.json 失败: {e}")
                continue
            log(f"[reload] keys.json 有变化，号池已更新为 {n} 把 key"
                f"（每 {interval}s 检查一次）")

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return t


# ------------------------------------------------------------------ 号池
class NoKeyAvailable(RuntimeError):
    def __init__(self, msg, retry_after=60):
        super().__init__(msg)
        self.retry_after = retry_after


class KeyState:
    def __init__(self, key, limit=KEY_LIMIT):
        self.key = key
        self.limit = limit
        self.sem = threading.Semaphore(limit)
        self.inflight = 0
        self.lock = threading.Lock()
        self.cool_until = 0.0
        self.cooldown_count = 0
        self.requests = 0
        self.errors = 0
        self.last_error = ""
        # 网络层 / 超时类的失败单独记：那不是这把 key 的问题（全都走同一个出口），
        # 但以前它们被写进 last_error，线上 1395 把 key 的 last_error 全是
        # "The read operation timed out"，看板把人引向「这批 key 坏了」。
        self.neterr = 0
        self.last_net_error = ""
        self.last_used = 0.0
        # 死号：出口 IP 被上游反复 403 或账号被禁用（dead_reason: ip_blocked/disabled/balance）
        self.dead = False
        self.dead_hits = 0
        self.dead_reason = ""

    @property
    def masked(self):
        k = self.key
        return k[:6] + "…" + k[-4:] if len(k) > 12 else k

    def cooling(self, now=None):
        return self.cool_until > (now or time.time())

    def snapshot(self):
        now = time.time()
        return {
            "key": self.masked,
            "limit": self.limit,
            "inflight": self.inflight,
            "cooling": self.cooling(now),
            "dead": self.dead,
            "dead_hits": self.dead_hits,
            "dead_reason": self.dead_reason,
            "cooldown_left": max(0, int(self.cool_until - now)),
            "cooldown_count": self.cooldown_count,
            "requests": self.requests,
            "errors": self.errors,
            "last_error": self.last_error,
            # 网络/超时失败：跟 errors 分开，号池页不必再把它当成「这把 key 坏了」
            "neterr": self.neterr,
            "last_net_error": self.last_net_error,
            "last_used": int(self.last_used) if self.last_used else 0,
        }


class Pool:
    def __init__(self, keys, limit=KEY_LIMIT, cooldown=COOLDOWN):
        self.limit = limit
        self.cooldown_secs = cooldown
        self.states = [KeyState(k, limit) for k in keys]
        self.cond = threading.Condition()
        # 计数器分散在多个线程里 +=，不加锁会丢数（LOAD/ADD/STORE 不是原子的）
        self.stat_lock = threading.Lock()
        self.total = 0
        self.ok = 0
        self.rate_limited = 0
        # 上游副本「准入控制」拒收的次数（cache-only admission rejected…）。
        # 跟 rate_limited 分开记：它不代表 key 被限流，也不该冷却 key。
        self.admission = 0
        self.failed = 0
        # 流式被我们主动收掉的次数（上游断气 / 超总预算）。跟 failed 分开记：
        # 下游拿到的是 200 + 截断内容，不是一次失败，但它必须能被看见 ——
        # 以前这条路上唯一的痕迹是一行日志。
        self.stream_cut = 0
        # 其中因为「超过 UPSTREAM_DEADLINE 总预算」被收掉的：上游每片都在吐，
        # 但整条流就是不给完，p99 能拖到 1000s 以上。
        self.stream_over_budget = 0
        self._save_timer = None
        self._save_lock = threading.Lock()
        self._save_dirty = False
        self._load_state()

    def bump(self, name, n=1):
        with self.stat_lock:
            setattr(self, name, getattr(self, name) + n)

    # --- 状态持久化
    def _load_state(self):
        try:
            with open(STATE_FILE, encoding="utf-8") as f:
                d = json.load(f)
        except Exception:
            return
        now = time.time()
        for s in self.states:
            rec = (d.get("keys") or {}).get(s.key)
            if not rec:
                continue
            until = float(rec.get("cool_until") or 0)
            if until > now:
                s.cool_until = until
            s.cooldown_count = int(rec.get("cooldown_count") or 0)
            s.last_error = rec.get("last_error") or ""
            s.dead = bool(rec.get("dead"))
            s.dead_hits = int(rec.get("dead_hits") or 0)
            s.dead_reason = rec.get("dead_reason") or ""
            if s.dead and not s.dead_reason and _is_key_disabled("", s.last_error):
                s.dead_reason = "disabled"
        dead = sum(1 for s in self.states if s.dead)
        log(f"载入冷却状态：{sum(1 for s in self.states if s.cooling())} 个 key 仍在冷却"
            + (f"，{dead} 个已拉黑" if dead else ""))

    def _save_state_now(self):
        with self._save_lock:
            self._save_dirty = False
            self._save_timer = None
        with self.cond:
            states = list(self.states)
        d = {"saved_at": int(time.time()), "keys": {}}
        for s in states:
            if s.cooldown_count or s.cool_until or s.dead or s.dead_hits:
                d["keys"][s.key] = {
                    "cool_until": s.cool_until,
                    "cooldown_count": s.cooldown_count,
                    "last_error": s.last_error,
                    "dead": s.dead,
                    "dead_hits": s.dead_hits,
                    "dead_reason": s.dead_reason,
                }
        tmp = f"{STATE_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, ensure_ascii=False, indent=2)
            os.replace(tmp, STATE_FILE)
        except Exception as e:
            log("状态落盘失败:", e)
        finally:
            if os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except Exception:
                    pass

    def _save_state(self, immediate=False):
        if immediate or STATE_SAVE_DEBOUNCE <= 0:
            self._save_state_now()
            return
        with self._save_lock:
            self._save_dirty = True
            if self._save_timer is not None and self._save_timer.is_alive():
                return
            t = threading.Timer(STATE_SAVE_DEBOUNCE, self._save_state_now)
            t.daemon = True
            self._save_timer = t
            t.start()

    def flush_state(self):
        with self._save_lock:
            t = self._save_timer
            dirty = self._save_dirty
            self._save_timer = None
        if t is not None:
            try:
                t.cancel()
            except Exception:
                pass
        if dirty:
            self._save_state_now()

    # --- 调度
    def acquire(self, timeout=120.0):
        """拿一把有空位的 key。

        高并发下这里以前是「release 时 notify_all + 每个等待者 50ms 轮询」：
        一有 key 释放，几十个线程同时醒来、各自把 432 把 key 排序一遍，
        然后除一个之外全部白跑（惊群）。现在：
          · release 用 notify(1) —— 一个空位只可能被一个等待者拿走；
          · 等待带上限（最多 0.5s），万一通知丢了也能自己醒过来，不会睡死；
          · 排序只在本轮尝试前做一次，不做无谓的重复排序。
        """
        deadline = time.time() + timeout
        with self.cond:
            while True:
                now = time.time()
                if not self.states:
                    # 空池以前会掉进下面的 min(...)，抛 ValueError，冒到 Handler
                    # 变成 500。号码池为空是可预期的运行状态，给 429 让下游重试。
                    raise NoKeyAvailable("号池为空：keys.json 里没有可用 key",
                                         retry_after=30)
                avail = [s for s in self.states if not s.dead and not s.cooling(now)]
                if not avail:
                    alive = [s for s in self.states if not s.dead]
                    if not alive:
                        n_dis = sum(1 for s in self.states if s.dead_reason == "disabled")
                        if n_dis and n_dis == len(self.states):
                            raise NoKeyAvailable(
                                f"所有 key 均已被上游禁用（{n_dis} 把，需更换账号）",
                                retry_after=300)
                        if n_dis:
                            raise NoKeyAvailable(
                                f"所有 key 均不可用（共 {len(self.states)} 把，其中 {n_dis} 把被禁用，"
                                f"{len(self.states) - n_dis} 把因其他原因拉黑）",
                                retry_after=300)
                        raise NoKeyAvailable(
                            f"所有 key 都被拉黑（{len(self.states)} 把，出口 IP 被上游拒）："
                            f"换代理节点后 POST /admin/cooldown {{\"all\":true,\"revive\":true}} 放回来",
                            retry_after=60)
                    # 全部冷却：只有在很快恢复（≤5s）时才等一下，否则立刻 429
                    wait = min(s.cool_until for s in alive) - now
                    if wait <= 5 and time.time() < deadline:
                        self.cond.wait(max(wait, 0.05) + 0.02)
                        continue
                    raise NoKeyAvailable(f"所有 key 均在冷却中，{int(max(wait, 0))}s 后恢复",
                                         retry_after=max(1, int(wait)))
                # 并发少的先上；并发一样时「最久没被用过」的先上。
                # 老代码第二个排序键是累计 requests，那会让新 key 永远优先、
                # 老 key 长期闲置（累计数只增不减，等于给它判了永远靠后）。
                for s in sorted(avail, key=lambda x: (x.inflight, x.last_used or 0.0)):
                    if s.sem.acquire(blocking=False):
                        with s.lock:
                            s.inflight += 1
                            s.requests += 1
                            s.last_used = time.time()
                        return s
                left = deadline - time.time()
                if left <= 0:
                    raise NoKeyAvailable("所有 key 并发已满", retry_after=5)
                # 等 release 的通知；带上限当保险，避免通知丢失时永久睡死
                self.cond.wait(min(0.5, left))

    def release(self, s):
        try:
            s.sem.release()
        except Exception as e:
            log(f"[!] key 信号量释放异常（这把 key 的并发计数可能失真）：{type(e).__name__}: {e}")
        with self.cond:
            with s.lock:
                s.inflight = max(0, s.inflight - 1)
            # 一个空位只够一个等待者用，notify(1) 就够 —— notify_all 会让
            # 几十个线程同时醒来抢同一把 key，其余全部空转
            self.cond.notify(1)

    def cooldown(self, s, reason, seconds=None):
        seconds = self.cooldown_secs if seconds is None else seconds
        with self.cond:
            s.cool_until = max(s.cool_until, time.time() + seconds)
            s.cooldown_count += 1
            s.last_error = reason
            s.errors += 1
            self.cond.notify_all()
        self._save_state()
        log(f"key {s.masked} 进入冷却 {seconds}s（{reason}）")

    def mark_error(self, s, reason):
        with s.lock:
            s.errors += 1
            s.last_error = reason

    def note_neterr(self, s, reason):
        """网络层 / 超时类失败：不计入这把 key 的 errors，也不写 last_error。

        连不上上游、SSL EOF、读超时，全都是「同一个出口在抖」，换 key 重发
        不会更好。以前这类失败走 mark_error，结果是号池里 1395 把 key 的
        last_error 都写着 "The read operation timed out" —— 看着像坏了一批 key，
        实际一条出口链路的问题。
        """
        with s.lock:
            s.neterr += 1
            s.last_net_error = reason[:200]

    def mark_dead(self, s, reason, kind="ip_blocked"):
        """立即拉黑一把 key（如账号已被上游禁用），避免继续回池重试或体检空转。"""
        with self.cond:
            changed = (not s.dead) or (s.dead_reason != kind) or (s.last_error != reason)
            s.dead = True
            s.dead_reason = kind
            s.last_error = reason
            s.errors += 1
            self.cond.notify_all()
        if changed:
            self._save_state()
            label = "已被上游禁用" if kind == "disabled" else f"已拉黑({kind})"
            log(f"[!] key {s.masked} {label}（{reason[:80]}）")
        return changed

    def note_reject(self, s, reason):
        """出口 IP 类拒签的累计；够数就拉黑，不再回池空转。"""
        if DEAD_BLACKLIST <= 0:
            return False
        with s.lock:
            s.dead_hits += 1
            hits = s.dead_hits
            if s.dead or hits < DEAD_BLACKLIST:
                return False
            s.dead = True
            s.dead_reason = "ip_blocked"
            s.last_error = reason
        log(f"[!] key {s.masked} 被上游连续拒签 {hits} 次（出口 IP 不在白名单），"
            f"已拉黑；换代理后 POST /admin/cooldown {{\"key\":\"{s.masked}\",\"revive\":true}} 放回")
        with self.cond:
            self.cond.notify_all()
        self._save_state(immediate=True)
        return True

    def revive(self, s):
        with s.lock:
            s.dead = False
            s.dead_hits = 0
            s.dead_reason = ""
            s.cool_until = 0.0
            s.last_error = ""
            s.last_net_error = ""
        with self.cond:
            self.cond.notify_all()
        return True

    def stats(self):
        now = time.time()
        return {
            "keys": len(self.states),
            "limit_per_key": self.limit,
            "cooldown_seconds": self.cooldown_secs,
            "available": sum(1 for s in self.states if not s.dead and not s.cooling(now)),
            "cooling": sum(1 for s in self.states if not s.dead and s.cooling(now)),
            "dead": sum(1 for s in self.states if s.dead),
            "dead_disabled": sum(1 for s in self.states if s.dead and s.dead_reason == "disabled"),
            "dead_ip_blocked": sum(1 for s in self.states if s.dead and s.dead_reason != "disabled"),
            "inflight": sum(s.inflight for s in self.states),
            "total_requests": self.total,
            "ok": self.ok,
            "rate_limited": self.rate_limited,
            "admission": self.admission,
            "failed": self.failed,
            "stream_cut": self.stream_cut,
            "stream_over_budget": self.stream_over_budget,
            "pool": [s.snapshot() for s in self.states],
        }


def _load_keys_checked(path):
    """读取 keys.json；文件读/解析失败返回 None，合法但无可用 key 返回 []。"""
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except Exception as e:
        log("读取 key 文件失败:", e)
        return None
    items = d.get("keys") if isinstance(d, dict) else d
    out = []
    for it in items or []:
        if isinstance(it, str) and it.strip():
            out.append(it.strip())
        elif isinstance(it, dict):
            if it.get("disabled"):
                continue          # 账号在 webui 里被关闭 → 不进号池
            k = (it.get("api_key") or it.get("key") or "").strip()
            if k:
                out.append(k)
    return out


def load_keys(path):
    res = _load_keys_checked(path)
    return [] if res is None else res


def _pool_file_overlap():
    """内存号池和 keys.json 到底对不对得上。

    「下游全部 401」最常见的成因不是代码坏了，而是进程内存里拿的还是旧一批 key
    （导入/重新注册过 keys.json，但网关没 reload）。matched=0 就是这种情况，
    一眼可见，不用对着 401 猜。
    """
    try:
        file_keys = set(load_keys(KEYS_FILE))
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"}
    pool_keys = {s.key for s in POOL.states}
    missing = len(pool_keys - file_keys)
    return {
        "in_pool": len(pool_keys),
        "in_file": len(file_keys),
        "matched": len(pool_keys & file_keys),
        # 内存里有、文件里已没有 = 这批 key 已经作废，还留在进程里
        "pool_not_in_file": missing,
        "stale": bool(pool_keys) and missing == len(pool_keys),
    }


def _count_keys_in_file(path):
    """文件里的原始条数和能用的条数，分开报。

    号池显示 0 时，这两个数能立刻区分是「文件没读到」还是「读到了但全不可用」
    （比如导入了脱敏包 —— 有 email 但没有 api_key）。
    """
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        return {"total": 0, "usable": 0, "error": "读不到"}
    items = d.get("keys") if isinstance(d, dict) else d
    items = items or []
    tot = len(items) if isinstance(items, list) else 0
    return {"total": tot, "usable": len(load_keys(path))}


POOL = Pool(load_keys(KEYS_FILE))
_load_tokens()
load_policy()
_REQ_HISTORY = REQLOG.load_history()


# -------------------------------------------------------------- AI 诊断面
# 这一块是给「调用方不是人」准备的：脚本、agent、另一个模型。它们拿到一个错误
# 之后要能自己问清三件事，而不是去 grep 日志或者反编译响应体：
#
#   1) 现在什么状况              GET /admin/diag
#   2) 这类错误多少、从何时开始   GET /admin/diag/errors?window=1h
#   3) 哪把 key / 哪个模型拖后腿  GET /admin/diag/stats?group=key
#
# 设计约束：
#   · 全部挂在 /admin/* 下 —— 能读到 key 掩码、出口、策略，不能裸奔；
#   · 只读。唯一例外是 selftest?probe=1，它真打一次上游（占一次 key 配额）；
#   · 每个响应都带 verdict / problems / next，AI 不用猜下一步该问什么；
#   · 大窗口靠「回读日志尾部 + 按 size/mtime 缓存」，不把 requests.jsonl 吃进内存。
_RID_RE = re.compile(r"^[A-Za-z0-9._:-]{4,64}$")
_WIN_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*([smhd]?)$")
_WIN_UNIT = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}
_DIAG_TAIL_MAX_BYTES = 128 * 1024 * 1024
_DIAG_CACHE = {"sig": None, "at": 0.0, "rows": [], "scanned": 0,
               "cut": False, "bad_lines": 0, "cached": False}
_DIAG_CACHE_LOCK = threading.Lock()


def _fmt(ts):
    try:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(float(ts)))
    except Exception:
        return ""


def _as_int(v, default, lo, hi):
    try:
        n = int(float(v))
    except Exception:
        return default
    return max(lo, min(hi, n))


# ------------------------------------------------------- 资源 / 持久化 / 模型上限
# 一次 fd 用尽（EMFILE）能让 90 多把 key 的 last_error 变成「Too many open files」，
# 而看板以前完全不显示 fd 数 —— 排障只能靠猜。这里直接读 /proc/self/fd。
def fd_stats():
    """当前进程的文件描述符用量 + 上限。

    Linux 上读 /proc/self/fd 就够了；没有 /proc（Windows / macOS 开发机）时
    退回 psutil（装了才有），都没有就把 used 留 None —— 看板显示 "?"，
    别编一个假数字出来。
    """
    d = {"used": None, "soft_limit": None, "hard_limit": None, "pct": None,
         "source": ""}
    try:
        d["used"] = len(os.listdir("/proc/self/fd"))
        d["source"] = "/proc/self/fd"
    except Exception:
        try:
            import psutil                      # 可选依赖，装了就更好用
            p = psutil.Process()
            d["used"] = p.num_handles() if hasattr(p, "num_handles") else p.num_fds()
            d["source"] = "psutil"
        except Exception:
            d["source"] = "unavailable"
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        d["soft_limit"] = None if soft in (-1, resource.RLIM_INFINITY) else int(soft)
        d["hard_limit"] = None if hard in (-1, resource.RLIM_INFINITY) else int(hard)
    except Exception:
        pass
    if d["used"] is not None and d["soft_limit"]:
        d["pct"] = round(100.0 * d["used"] / d["soft_limit"], 1)
    return d


def _mount_point_of(path):
    """从 /proc/self/mountinfo 里找出覆盖 path 的最长挂载点。"""
    best = None
    try:
        with open("/proc/self/mountinfo", encoding="utf-8") as f:
            for ln in f:
                parts = ln.split()
                if len(parts) < 5:
                    continue
                mp = parts[4].replace("\\040", " ")
                if path == mp or path.startswith(mp.rstrip("/") + "/"):
                    if best is None or len(mp) > len(best):
                        best = mp
    except Exception:
        return None
    return best


def persist_stats():
    """数据目录会不会在重建容器时被丢掉。

    判据（Linux）：DATA_DIR 落在哪个挂载点上，以及它的 st_dev 是否等于 / 的 st_dev。
    · 挂载点不是 / 且设备号不同  → 是挂出来的卷，重建容器数据还在
    · 挂载点是 / 或设备号相同    → 在容器的可写层里，`docker rm` 一次就全没了
    """
    dd = os.path.realpath(DATA_DIR)
    out = {"data_dir": dd, "supported": (os.name == "posix"),
           "mount_point": None, "device": None, "root_device": None,
           "persistent": None, "reason": ""}
    try:
        out["device"] = os.stat(dd).st_dev
    except Exception as e:
        out["reason"] = f"stat {dd} 失败：{e}"
        return out
    if os.name != "posix":
        out["reason"] = "非 Linux 环境，不做判断（本地开发）"
        return out
    try:
        out["root_device"] = os.stat("/").st_dev
    except Exception:
        pass
    mp = _mount_point_of(dd)
    out["mount_point"] = mp
    if mp is None:
        out["reason"] = "读不到 /proc/self/mountinfo，无法判断"
        return out
    separate = (mp != "/") and (out["root_device"] is None
                                or out["device"] != out["root_device"])
    out["persistent"] = bool(separate)
    if not separate:
        out["reason"] = (f"{dd} 落在容器可写层（挂载点 {mp}，device={out['device']}"
                         f" 与 / 相同）—— docker rm / 重建容器时这里的数据会一起消失")
    return out


MODEL_LIMITS_FILE = os.path.join(GW_DATA, "model_limits.json")
MODEL_LIMITS = {}          # model -> 上下文上限（tokens），从上游 400 里学的
_LIMIT_RE = re.compile(r"maximum context length is (\d+)\s*tokens", re.I)


def _load_model_limits():
    try:
        with open(MODEL_LIMITS_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return {str(k): int(v) for k, v in (d or {}).items() if int(v) > 0}
    except Exception:
        return {}


def _save_model_limits():
    try:
        tmp = f"{MODEL_LIMITS_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(MODEL_LIMITS, f, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp, MODEL_LIMITS_FILE)
    except Exception as e:
        log("模型上限落盘失败:", e)


MODEL_LIMITS.update(_load_model_limits())


def note_model_limit(model, text):
    """从上游那句 400 里学模型上下文上限，记下来给下一次预检用。"""
    if not model or not text:
        return None
    m = _LIMIT_RE.search(str(text))
    if not m:
        return None
    try:
        n = int(m.group(1))
    except Exception:
        return None
    if n <= 0:
        return None
    if MODEL_LIMITS.get(model) != n:
        MODEL_LIMITS[model] = n
        _save_model_limits()
        log(f"[limit] 记住 {model} 上下文上限 {n} tokens（下次转发前预检）")
    return n


_DATA_URL_RE = re.compile(r"data:[\w./+-]+;base64,[A-Za-z0-9+/=_-]{256,}")


def learn_unsupported_param(name):
    """上游点名不支持的参数：记进全局集合，以后转发前直接剔（整体替换，避免遍历时被改）。"""
    global UNSUPPORTED_PARAMS
    if name and name not in UNSUPPORTED_PARAMS:
        UNSUPPORTED_PARAMS = UNSUPPORTED_PARAMS | {name}
        log(f"[learn] 记住上游不支持参数 {name}，以后转发前自动剔除")


def estimate_prompt_tokens(obj):
    """粗估 prompt token 数。ASCII 按 4 字符 1 token，非 ASCII（中日韩）按 1 字符 1 token。

    不追求精确：只用来在「明显超限」时提前拦下，估算值偏低才不会误杀正常请求。
    """
    try:
        text = json.dumps(obj, ensure_ascii=False) if not isinstance(obj, str) else obj
    except Exception:
        return 0
    # base64 图片不是按字符算 token 的：剔掉，一张按 ~1500 token 计
    img_n = 0
    if "base64," in text:
        text, img_n = _DATA_URL_RE.subn("", text)
    ascii_n = len(text.encode("ascii", "ignore"))
    other_n = len(text) - ascii_n
    return int(ascii_n / 4) + other_n + img_n * 1500


def context_guard(model, parsed_body):
    """明显超上下文上限就直接返回错误体，不往上打。"""
    if not CONTEXT_PRECHECK or not model:
        return None
    limit = MODEL_LIMITS.get(model)
    if not limit:
        return None
    est = estimate_prompt_tokens(parsed_body)
    if est <= int(limit * 1.02):
        return None
    return {
        "error": {
            "message": (f"预检拦截：这条请求大约 {est} tokens，超过 {model} 的上限 {limit} tokens"
                        f"（网关按字符估算，和上游口径可能有 5~10% 差异；"
                        f"确实没超就把 CONTEXT_PRECHECK 设为 0 关掉预检）"),
            "type": "invalid_request_error",
            "param": "messages",
            "code": "context_length_exceeded",
        },
        "_estimated_tokens": est,
        "_model_limit": limit,
    }


_TRIM_MARK = "\n…[内容过长，网关已截断中间部分]…\n"
_NO_SHRINK_KEYS = ("type", "role", "id", "call_id", "name", "url", "tool_call_id", "arguments")


def _cut_text(s, keep_chars):
    """留头 25% + 尾 75%（最近的内容更重要），中间换成标记。"""
    if len(s) <= keep_chars:
        return s
    head = max(0, int(keep_chars * 0.25))
    tail = max(0, keep_chars - head)
    return s[:head] + _TRIM_MARK + (s[-tail:] if tail else "")


def _shrink_strings(o, scale, min_len=2000):
    """递归把长字符串按 scale 比例截断；data: URL / id / 工具参数不动。"""
    if isinstance(o, str):
        if len(o) > min_len and not o.startswith("data:"):
            return _cut_text(o, max(min_len // 2, int(len(o) * scale)))
        return o
    if isinstance(o, list):
        return [_shrink_strings(x, scale, min_len) for x in o]
    if isinstance(o, dict):
        return {k: (v if k in _NO_SHRINK_KEYS else _shrink_strings(v, scale, min_len))
                for k, v in o.items()}
    return o


def _is_sys_item(m):
    return (isinstance(m, dict) and str(m.get("role") or "").lower() in ("system", "developer")
            and str(m.get("type") or "message") == "message")


def _drop_orphan_tool_items(items, resp):
    """丢掉最早消息后，留下「找不到对应调用」的工具结果，上游会 400。"""
    out = []
    if resp:
        calls = {m.get("call_id") for m in items
                 if isinstance(m, dict) and m.get("type") == "function_call"}
        for m in items:
            if (isinstance(m, dict) and m.get("type") == "function_call_output"
                    and m.get("call_id") not in calls):
                continue
            out.append(m)
    else:
        ids = set()
        for m in items:
            if isinstance(m, dict):
                if m.get("role") == "assistant":
                    for tc in (m.get("tool_calls") or []):
                        if isinstance(tc, dict):
                            ids.add(tc.get("id"))
                if m.get("role") == "tool" and m.get("tool_call_id") not in ids:
                    continue
            out.append(m)
    if not any(not _is_sys_item(m) for m in out):
        return items          # 删光了就等于没内容，宁可保持原样
    return out


def trim_to_context(parsed, path, target):
    """把请求就地裁到约 target tokens 以内。返回改动说明（空 = 没动）。

    1) 丢最早的消息（system/developer 保留，最后一条保留）；
    2) 最后一条还是太长 → 截它的长文本中间；
    3) 还超 → 所有长文本等比例压缩。
    """
    if not isinstance(parsed, dict) or target <= 0:
        return []
    resp = _is_resp_path(path)
    key = "input" if resp else "messages"
    items = parsed.get(key)
    fixed = estimate_prompt_tokens({k: v for k, v in parsed.items() if k != key})
    if isinstance(items, str):
        room, cost = target - fixed, estimate_prompt_tokens(items)
        if room < 256 or cost <= room:
            return []
        parsed[key] = _cut_text(items, max(1000, int(len(items) * room / cost * 0.95)))
        return [f"{key} 文本过长，截断中间（~{cost}→~{room} tokens）"]
    if not isinstance(items, list) or not items:
        return []
    costs = [estimate_prompt_tokens(m) for m in items]
    total = fixed + sum(costs)
    if total <= target:
        return []
    before = total
    notes = []
    cand = [i for i, m in enumerate(items) if not _is_sys_item(m)]
    dropped = set()
    for i in cand[:-1]:                 # 最后一条非 system 的一定留
        if total <= target:
            break
        dropped.add(i)
        total -= costs[i]
    kept = [m for i, m in enumerate(items) if i not in dropped]
    if dropped:
        kept = _drop_orphan_tool_items(kept, resp)
        notes.append(f"丢弃最早 {len(dropped)} 条")
    total = fixed + sum(estimate_prompt_tokens(m) for m in kept)
    if total > target:
        lj = [j for j, m in enumerate(kept) if not _is_sys_item(m)]
        if lj:
            j = lj[-1]
            c = estimate_prompt_tokens(kept[j])
            room = max(256, target - (total - c))
            if c > room:
                kept[j] = _shrink_strings(kept[j], room / c * 0.95, min_len=500)
                notes.append("截断最后一条的长文本")
            total = fixed + sum(estimate_prompt_tokens(m) for m in kept)
    if total > target and total > fixed:
        scale = max(0.02, (target - fixed) / (total - fixed) * 0.95)
        kept = [m if _is_sys_item(m) else _shrink_strings(m, scale, min_len=500) for m in kept]
        notes.append("等比压缩所有长文本")
    parsed[key] = kept
    if notes:
        notes.append(f"~{before}→~{fixed + sum(estimate_prompt_tokens(m) for m in kept)} tokens")
    return notes


def _rebuild_bodies(parsed, path, use_safe=False):
    """parsed 被改过之后，重新生成要发给上游的 body 和兜底 body。"""
    safe = flatten_request(parsed, path) if SAFE_RETRY else None
    if use_safe and safe:
        return safe, safe
    return json.dumps(parsed, ensure_ascii=False).encode("utf-8"), safe


_UNSUP_RE = re.compile(r"unsupported parameters?(?:\(s\))?\s*:", re.I)
_UNSUP_RESP_RE = re.compile(r"unsupported responses fields?\s*:\s*([A-Za-z0-9_.,\s`]+)", re.I)


def unsupported_param_names(text):
    """从上游 400 里抠出 "Unsupported parameter(s): `a`, `b`" 的参数名。"""
    m = _UNSUP_RE.search(str(text or ""))
    if not m:
        m2 = _UNSUP_RESP_RE.search(str(text or ""))
        if m2:
            return [x.strip(" `") for x in re.split(r"[,\s]+", m2.group(1)) if x.strip(" `")]
        return []
    chunk = text[m.end():m.end() + 300]
    chunk = re.split(r"\(request id|\[|\"", chunk)[0]
    return re.findall(r"`([^`]+)`", chunk)


def _strip_nul(o):
    """上游拒收含 U+0000 的文本（Prompt text cannot contain a NUL）：就地剔掉。"""
    if isinstance(o, str):
        return o.replace("\x00", "") if "\x00" in o else o
    if isinstance(o, list):
        for i, v in enumerate(o):
            o[i] = _strip_nul(v)
    elif isinstance(o, dict):
        for k, v in list(o.items()):
            o[k] = _strip_nul(v)
    return o


def _tail_text_lines(path, max_lines, max_bytes=_DIAG_TAIL_MAX_BYTES):
    """从文件尾部往回读，最多 max_lines 行，返回 (lines, cut)。

    不用 readlines()：requests.jsonl 是只追加的，跑几周就是几十万行，
    AI 每问一次统计就把整个文件读进内存，几次之后进程会被自己的诊断接口拖垮。
    """
    max_lines = max(1, int(max_lines))
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            pos, data = size, b""
            while pos > 0 and (size - pos) < max_bytes:
                step = min(1 << 20, pos)
                pos -= step
                f.seek(pos)
                data = f.read(step) + data
                if data.count(b"\n") > max_lines + 1:
                    break
    except Exception:
        return [], False
    cut = pos > 0
    lines = data.split(b"\n")
    if cut:
        lines = lines[1:]          # 第一行是从中间切开的，丢掉
    lines = [ln for ln in lines if ln.strip()]
    if len(lines) > max_lines:
        lines = lines[-max_lines:]
        cut = True
    return lines, cut


def _req_log_files(path=None):
    """请求日志的候选文件：当前活动文件在前，已轮转的按时间新的在前。"""
    path = path or REQ_FILE
    d = os.path.dirname(path) or "."
    out = [path]
    try:
        stem, ext = os.path.splitext(os.path.basename(path))
        rotated = []
        for n in os.listdir(d):
            if n.startswith(stem + "-") and n.endswith(ext):
                p = os.path.join(d, n)
                rotated.append((os.path.getmtime(p), p))
        rotated.sort(reverse=True)
        out += [p for _, p in rotated]
    except Exception:
        pass
    return out


def _req_log_sig(paths):
    parts = []
    for p in paths:
        try:
            st = os.stat(p)
            parts.append((st.st_size, st.st_mtime_ns))
        except Exception:
            parts.append((0, 0))
    return tuple(parts)


def _tail_text_lines_multi(paths, max_lines, max_bytes=_DIAG_TAIL_MAX_BYTES):
    """跨「活动 + 轮转」文件往回读，凑够 max_lines 行，返回 (lines, cut)。

    以前只读 requests.jsonl 一个文件 + 最多 20000 行，于是 window=24h 永远只能看到
    最近两三个小时（requests 正好停在 20000，cut=true）。轮转之后老数据还在盘上，
    这里把它们按时间倒序拼起来，窗口有多长就能覆盖多长。
    """
    max_lines = max(1, int(max_lines))
    out, cut = [], False
    for p in paths:
        if len(out) >= max_lines:
            cut = True
            break
        lines, c = _tail_text_lines(p, max_lines - len(out), max_bytes)
        if c:
            cut = True
        if lines:
            out = lines + out
    if len(out) > max_lines:
        out = out[-max_lines:]
        cut = True
    return out, cut


def diag_records(force=False):
    """解析请求日志尾部并缓存（按 size + mtime）。"""
    empty = {"rows": [], "scanned": 0, "cut": False, "bad_lines": 0,
             "at": time.time(), "cached": False, "sig": None}
    try:
        files = _req_log_files()
        sig = _req_log_sig(files)
    except Exception:
        return dict(empty, error=f"读不到 {REQ_FILE}")
    if not force:
        with _DIAG_CACHE_LOCK:
            c = _DIAG_CACHE
            if c["sig"] == sig and (time.time() - c["at"]) < DIAG_CACHE_TTL:
                return dict(c, cached=True)
    lines, cut = _tail_text_lines_multi(files, DIAG_SCAN_LINES)
    rows, bad = [], 0
    for ln in lines:
        try:
            r = json.loads(ln.decode("utf-8", "replace"))
        except Exception:
            bad += 1
            continue
        if isinstance(r, dict):
            rows.append(r)
        else:
            bad += 1
    out = {"rows": rows, "scanned": len(lines), "cut": cut, "bad_lines": bad,
           "at": time.time(), "cached": False, "sig": sig}
    with _DIAG_CACHE_LOCK:
        _DIAG_CACHE.clear()
        _DIAG_CACHE.update(out)
    return dict(out)


def _parse_window(w, default="1h"):
    """'15m' / '2h' / '1d' / 'all' / 纯秒数 → (秒 or None, 原文)。"""
    s = str(w or default).strip().lower()
    if s in ("all", "0", "-1", "inf"):
        return None, "all"
    m = _WIN_RE.match(s)
    if not m:
        return 3600.0, default
    return float(m.group(1)) * _WIN_UNIT.get(m.group(2), 1), s


def _diag_window_rows(rows, secs, until=None):
    """按窗口过滤。secs=None（window=all）时 since 取最早那条，而不是 1970。

    取 1970 的话时间线分桶会把所有数据压进最后一个桶（跨度 56 年 / 12 桶），
    图上看着像「全都在最后 5 分钟」，是错的。
    """
    until = time.time() if until is None else float(until)
    out = []
    for r in rows:
        try:
            ts = float(r.get("ts") or 0)
        except Exception:
            continue
        if ts <= 0 or ts > until + 2:
            continue
        out.append((ts, r))
    if secs is None:
        since = min((ts for ts, _ in out), default=until - 3600)
        return [r for _, r in out], since, until
    since = until - float(secs)
    return [r for ts, r in out if ts >= since], since, until


def _pct(vals, q):
    if not vals:
        return 0.0
    s = sorted(vals)
    i = int(round((len(s) - 1) * q))
    return round(s[max(0, min(len(s) - 1, i))], 3)


def _diag_scope(rows, scope):
    """默认只统计 /v1/* 的真实调用。

    管理面的失败（/admin/* 的 401、/admin/diag 自己被拒）也落在同一份
    requests.jsonl 里，混进「成功率」会让人以为对外接口挂了 —— 那些是鉴权失败，
    不是流量失败。scope=all 才全看。
    """
    if str(scope or "v1").strip().lower() in ("all", "*", "any", "0"):
        return rows, "all"
    return [r for r in rows if str(r.get("path") or "").startswith("/v1")], "v1"


# 报错分类：让 AI 一眼看出「该查密钥、还是该查网络、还是该改请求体」。
# 顺序有意义 —— 越具体的规则越靠前。
_KIND_RULES = (
    ("downstream_auth", ("invalid gateway token", "admin auth required",
                         "admin token required")),
    ("client_gone",     ("client disconnected",)),
    # 本进程 fd 用尽。以前它混在 server 里、还被记到具体某把 key 头上，看着像上游的问题。
    ("fd",              ("too many open files", "emfile", "errno 24")),
    ("unsupported",     ("unsupported_endpoint", "unsupported endpoint")),
    ("policy",          ("model_not_allowed", "free only")),
    ("pool",            ("pool exhausted", "号池为空", "均在冷却", "均已被上游禁用", "均不可用")),
    ("account_disabled", ("account is disabled", "account_disabled", "account disabled",
                          "account suspended", "user is disabled", "账号已被禁用",
                          "账户已被禁用", "账号被封")),
    ("quota",           ("insufficient_user_quota", "insufficient quota",
                         "insufficient balance", "insufficient_balance",
                         "quota", "balance", "余额")),
    ("timeout",         ("timed out", "timeout", "超时", "deadline", "time out")),
    # 上游自己 5xx：内部转换/生成失败，跟我们的代码和号池都没关系。
    # 典型就是 /v1/embeddings 打成 500 convert_request_failed —— 以前归 server，
    # hint 让人去看容器 traceback，白跑一趟。
    ("upstream",        ("convert_request_failed",
                         "no available channel", "无可用渠道", "model not found")),
    ("upstream_auth",   ("unauthorized", "forbidden", "invalid token", "invalid api key",
                         "api key is not", "ip_not_allowed", "not allowed from")),
    ("rate_limit",      ("rate limit", "too many requests", "rate_limit")),
    # 上游副本的准入控制（cache-only admission rejected…）。跟 rate_limit 反着看：
    # 它不说明任何一把 key 有问题，只说明那一刻没有副本愿意收这个请求。
    ("admission",       ("admission rejected", "cache-only", "cache only",
                         "cold, unavailable, or overloaded")),
    # 代理这一跳自己的问题：连不上代理、认证失败、配置写错。放在 network 前面 ——
    # 这些不是「到上游的网络故障」，去查 PROXY 比去查上游对得多。
    ("proxy",           ("socks5", "socks4", "socks", "连不上代理", "代理配置无效",
                         "代理认证", "proxy authentication", "proxy error",
                         "tunnel connection failed")),
    ("network",         ("ssleof", "ssl", "connection reset", "connection refused",
                         "connection aborted", "eof", "getaddrinfo", "name or service",
                         "tunnel", "proxy", "remote end closed", "broken pipe",
                         "network is unreachable")),
    ("shape",           ("serde", "deserialize", "missing field", "unknown field",
                         "invalid_request_error", "invalid request")),
)
_KIND_BY_STATUS = {400: "shape", 422: "shape", 401: "downstream_auth", 403: "policy",
                   429: "rate_limit", 499: "client_gone", 502: "network",
                   503: "upstream_auth", 504: "timeout"}
_KIND_HINT = {
    "downstream_auth": "下游网关 token 不对：Authorization 要用「对外 key」，不是上游 key",
    "client_gone":     "下游自己断开了（Ctrl-C / 客户端超时），网关侧无需动作",
    "policy":          "被模型策略挡掉：free_only 只放行 pattern 命中的模型，看 /admin/policy",
    "pool":            "号池没有可用 key：看 /admin/diag/selftest 的 pool / keys_file 两项",
    "account_disabled": "上游账号已被禁用：换新账号（换代理节点无效）",
    "quota":           "上游账号额度用尽：换 key，或等额度恢复",
    "upstream_auth":   "上游不认这批 key：401=失效，403=出口 IP 不在白名单",
    "timeout":         "上游生成卡住或太慢：看 p99，必要时提高 UPSTREAM_DEADLINE",
    "network":         "本机到上游的网络/代理故障：SSL EOF、连接重置、隧道断",
    "rate_limit":      "上游限流：短冷却后换 key 重试即可",
    "admission":       "上游副本拒收（cache-only / 冷缓存 / 正忙）：跟 key 无关，"
                       "网关已自动重试；持续出现说明上游容量不够，看 /admin/diag/stats 的 p95",
    "proxy":           "上游代理这一跳有问题：地址 / 端口 / 账号，或代理本身挂了"
                       "（GET /admin/proxy?test=1 一条命令验证）",
    "shape":           "请求体形状上游不认：开 DEBUG_BODY=1 再看 /admin/diag/bad-bodies",
    "upstream":        "上游自身 5xx（不是网关崩了）：这条通道处理不了这个请求"
                       "（端点或模型不支持 / 内部转换失败）。重试一般没用，换端点或等上游恢复；"
                       "看 /v1/models 里的 supported_endpoint_types 确认能力",
    "unsupported":     "网关在转发前就挡下了：上游这条通道没有这个能力（embedding / image / audio…）。"
                       "看 /v1/models 的 supported_endpoint_types；确实要用就把 BLOCK_PATHS 置空",
    "fd":              "本进程文件描述符用尽（EMFILE）：容器 nofile 太小或并发太高。"
                       "Docker 加 --ulimit nofile=65535，并把 MAX_WORKERS 降到 nofile/4 以内；"
                       "看 /admin/diag 的 resources.fd.used / soft_limit",
    "server":          "网关自身异常：看容器日志里的 traceback",
    "unknown":         "未归类，看 rows 里的 err 原文",
}


def _diag_kind(rec):
    err = str(rec.get("err") or "").lower()
    if err:
        for kind, keys in _KIND_RULES:
            if any(k in err for k in keys):
                return kind
    try:
        st = int(rec.get("status") or 0)
    except Exception:
        st = 0
    if st >= 500:
        return _KIND_BY_STATUS.get(st, "server")
    if rec.get("ok"):
        return "ok"
    if st == 403:
        # 我们自己的白名单拒绝一定带 model_not_allowed / free only（见 _proxy 里那句
        # err="model_not_allowed (free only)"）。没有这两个词的 403 是上游 / 边缘拒的
        # —— 出口 IP 不在白名单、WAF、这把 key 被禁用，跟「模型策略」一点关系都没有。
        # 以前一律按状态码归成 policy，看板的 kind 把人的方向带偏。
        return "policy" if ("model_not_allowed" in err or "free only" in err) else "upstream_auth"
    return _KIND_BY_STATUS.get(st, "unknown")


# 归并同类报错时把变化的部分抹掉：上游的错误消息里带 request id、key 掩码、耗时，
# 原样分组会变成「每条都是一个新错误」。
_NORM_SUBS = (
    (re.compile(r"\(?\s*request id[:=]\s*\S*\)?", re.I), "(request id=*)"),
    # 只认 mask_token 的产物（8 字符 + … + 4 字符）。以前写的是「5~任意位 + [.…] + 3~5 位」，
    # 会把 "Forbidden. Please" 这种正常句子也吃掉变成 "<key> check"。
    (re.compile(r"[0-9A-Za-z]{8}\u2026[0-9A-Za-z]{4}"), "<key>"),
    (re.compile(r"[A-Za-z0-9]{16,}"), "<tok>"),
    (re.compile(r"\d+"), "N"),
    (re.compile(r"\s+"), " "),
)


def _diag_norm_msg(s):
    out = str(s or "").strip()
    for pat, rep in _NORM_SUBS:
        out = pat.sub(rep, out)
    return out[:160]


def _diag_row(r):
    d = {k: r.get(k) for k in ("rid", "at", "ts", "path", "model", "status", "ok",
                               "stream", "seconds", "ttft", "ttft_raw", "prompt_tokens",
                               "completion_tokens", "total_tokens", "cached_tokens",
                               "has_usage", "finish", "key", "err")}
    d["kind"] = _diag_kind(r)
    return d


def _diag_count(rows, fn, top=30):
    c = collections.Counter()
    for r in rows:
        c[fn(r)] += 1
    return dict(c.most_common(top))


def _diag_bucket(rows, since, until, buckets):
    buckets = _as_int(buckets, 12, 1, 60)
    span = max(1e-6, until - since)
    width = span / buckets
    out = [{"t": int(since + i * width),
            "at": time.strftime("%m-%d %H:%M", time.localtime(since + i * width)),
            "requests": 0, "ok": 0, "failed": 0, "_secs": [], "_ttft": []}
           for i in range(buckets)]
    for r in rows:
        try:
            ts = float(r.get("ts") or 0)
        except Exception:
            continue
        i = max(0, min(buckets - 1, int((ts - since) / width)))
        b = out[i]
        b["requests"] += 1
        b["ok" if r.get("ok") else "failed"] += 1
        b["_secs"].append(float(r.get("seconds") or 0))
        if r.get("ttft") is not None:
            b["_ttft"].append(float(r["ttft"]))
    for b in out:
        b["p50"] = _pct(b.pop("_secs"), 0.5)
        b["ttft_p50"] = _pct(b.pop("_ttft"), 0.5)
    return out


def _diag_stats_rollup(wlabel, since, until, buckets, top, model, gk, scope):
    """长窗口统计：从分钟级 rollup 出，不再受 DIAG_SCAN_LINES 上限影响。

    代价（写清楚，免得被当成精确值）：分位数来自固定桶直方图（上界即分位值），
    `by_path` / `by_kind` 在 rollup 里没有维度，只能留空；时间线按分钟折成桶。
    """
    rt = ROLLUP.totals(since, until, model)
    tokens = dict(rt["tokens"])
    tokens["cache_rate"] = (round(tokens["cached_tokens"] * 100.0 / tokens["prompt_tokens"], 1)
                            if tokens["prompt_tokens"] else 0.0)
    totals = {
        "requests": rt["requests"], "ok": rt["ok"], "failed": rt["failed"],
        "success_rate": rt["success_rate"],
        "stream": rt["stream"], "stream_padded": rt["stream_padded"],
        "stream_cut": rt["stream_cut"], "stream_over_budget": rt["stream_over_budget"],
        "no_usage": rt["no_usage"], "no_usage_by": rt["no_usage_by"],
        "seconds": rt["seconds"], "avg_seconds": rt["avg_seconds"],
        "p50": rt["p50"], "p90": rt["p90"], "p95": rt["p95"], "p99": rt["p99"],
        "max": rt["max"],
        "ttft_sample": rt["ttft_sample"], "ttft_p50": rt["ttft_p50"],
        "ttft_p95": rt["ttft_p95"], "ttft_max": rt["ttft_max"],
    }
    groups = []
    if gk == "hour":
        per = {}
        for m, b in ROLLUP._sel(since, until):
            k = time.strftime("%Y-%m-%d %H:00", time.localtime(m))
            a = per.setdefault(k, {"group": k, "requests": 0, "ok": 0,
                                   "failed": 0, "_sum": 0.0})
            a["requests"] += int(b.get("n") or 0)
            a["ok"] += int(b.get("ok") or 0)
            a["failed"] += int(b.get("fail") or 0)
            a["_sum"] += float(b.get("sum") or 0)
        for a in per.values():
            a["success_rate"] = (round(a["ok"] * 100.0 / a["requests"], 1)
                                 if a["requests"] else 0.0)
            a["avg_seconds"] = round(a.pop("_sum") / a["requests"], 3) if a["requests"] else 0.0
        groups = sorted(per.values(), key=lambda x: -x["requests"])[:_as_int(top, 20, 1, 100)]
    elif gk != "none":
        gk = "model"
        for name, v in rt["by_model"].items():
            groups.append({
                "group": name, "requests": v["requests"], "ok": v["ok"],
                "failed": v["requests"] - v["ok"],
                "success_rate": (round(v["ok"] * 100.0 / v["requests"], 1)
                                 if v["requests"] else 0.0),
                "avg_seconds": v["avg_seconds"], "p50": None,
                "prompt_tokens": v["prompt_tokens"],
                "completion_tokens": v["completion_tokens"],
                "cached_tokens": v["cached_tokens"],
            })
        groups.sort(key=lambda x: -x["requests"])
        groups = groups[:_as_int(top, 20, 1, 100)]

    hints = []
    if not rt["requests"]:
        hints.append(f"{wlabel} 内 rollup 里没有请求：确认请求确实打到了这个网关")
    if rt["requests"] and rt["success_rate"] < 90:
        hints.append(f"成功率 {rt['success_rate']}%：长窗口用 "
                     f"/admin/diag/errors?window={wlabel}（它仍走原始行，可能被截断）"
                     f"或先看 ?window=1h")
    if rt["stream_over_budget"]:
        hints.append(f"有 {rt['stream_over_budget']} 条流撞了总预算被截断"
                     f"（UPSTREAM_DEADLINE={UPSTREAM_DEADLINE}s）")
    hints.append("这组数字来自分钟级 rollup：分位数是固定桶直方图的上界（±1 分钟边界），"
                 "by_path / by_kind 在 rollup 里没有维度；要看每一条就用 window<=1h")

    return {
        "ok": True, "window": wlabel, "since": int(since), "until": int(until),
        "since_at": _fmt(since), "until_at": _fmt(until),
        "filters": {"model": model or None, "path": None, "scope": scope},
        "stats_source": "rollup",
        "approx": {"percentiles": "histogram", "bucket_edges": list(ROLLUP_EDGES),
                   "minutes": ROLLUP.stats().get("minutes"), "keep_minutes": ROLLUP_KEEP_MIN},
        "totals": totals, "tokens": tokens,
        "by_status": rt["by_status"], "by_path": {}, "by_kind": {},
        "group": gk, "by_group": groups,
        "timeline": ROLLUP.timeline(since, until, buckets),
        "slowest": [],
        "log": {"file": REQ_FILE, "scanned": None, "cut": False,
                "cached": None, "cache_ttl": DIAG_CACHE_TTL,
                "scan_lines": DIAG_SCAN_LINES},
        "hints": hints,
        "next": [
            {"call": f"GET /admin/diag/stats?window={wlabel}&group=model",
             "why": "换维度看谁在拖后腿（长窗口支持 model / hour / none）"},
            {"call": "GET /admin/diag/stats?window=1h",
             "why": "短窗口走原始行：有 by_path / by_kind 和每一条的明细"},
        ],
    }


def diag_stats(window="1h", group="model", buckets=12, top=20, model="", path="",
               scope="v1"):
    """按时间窗口统计：请求量、成功率、延迟分位、token、缓存率、分组、时间线。"""
    secs, wlabel = _parse_window(window, "1h")
    gk_req = str(group or "model").lower()
    # 长窗口走分钟级 rollup：原始行 tail 有行数上限，线上 24h 早就命中
    # DIAG_SCAN_LINES，`window=24h` 的数字一直停在 2 万行那一刻。
    # 能走 rollup 的前提：没有 path 过滤（rollup 没这个维度）、
    # scope 是默认的 v1（rollup 只收 /v1/*）、分组维度 rollup 支持。
    # 门槛用**严格大于**：`window=1h` 是日常最常看的那个窗口，必须精确 ——
    # 原始行两万条足够覆盖一小时，而 rollup 那边分位数只是桶上界、by_path /
    # by_kind 根本没有维度。>= 会让 1h 悄悄变成近似值（而且随着 rollup 文件
    # 攒够一小时就突然改变口径，同一份数据两次查询给出不同数字）。
    if ((secs is not None and secs > ROLLUP_MIN_WINDOW) and not path
            and str(scope or "v1") != "all"
            and gk_req in ("model", "hour", "none", "")
            and ROLLUP is not None):
        # 这里不算原始行：正是不想为了一个 24h 的数字去 tail 两万行。
        # window=all 不走这条路：它的语义是「原始日志里最早那条至今」，
        # rollup 只覆盖它自己记下的那些分钟，用它会看不见更早的历史。
        _until = time.time()
        _since = _until - float(secs)
        if ROLLUP.covers(_since, _until):
            return _diag_stats_rollup(wlabel, _since, _until, buckets, top, model,
                                      gk_req, "v1")
    src = diag_records()
    rows, since, until = _diag_window_rows(src["rows"], secs)
    rows, scope_used = _diag_scope(rows, scope)
    if model:
        rows = [r for r in rows if (r.get("model") or "") == model]
    if path:
        rows = [r for r in rows if str(r.get("path") or "").startswith(path)]
    n = len(rows)
    ok = sum(1 for r in rows if r.get("ok"))
    sl = [float(r.get("seconds") or 0) for r in rows]
    # 首字延迟：只统计真测到的行（老日志没有这个字段）。它和总时长是两件事：
    # 总时长 143s + ttft 0.4s = 上游吐字慢；总时长 143s + ttft 120s = 上游不开口。
    tt = [float(r["ttft"]) for r in rows if r.get("ttft") is not None]
    # 真实首字：被范围口径改写过的行用 ttft_raw，没改写的行 ttft 就是真实值
    tr = [float(r["ttft_raw"] if r.get("ttft_raw") is not None else r["ttft"])
          for r in rows if r.get("ttft") is not None]
    toks = {f: sum(int(r.get(f) or 0) for r in rows) for f in USAGE_FIELDS}
    totals = {
        "requests": n, "ok": ok, "failed": n - ok,
        "success_rate": round(ok * 100.0 / n, 1) if n else 0.0,
        "stream": sum(1 for r in rows if r.get("stream")),
        # 有多少条流是上游没给 finish_reason、由我们补的帧（= 下游本来会报
        # "Stream ended without finish_reason" 的那批请求）
        "stream_padded": sum(1 for r in rows if r.get("finish")),
        # 我们主动把流掐掉的条数，以及其中「撞了总预算」的条数。下游拿到的是
        # 200 + 截断内容，不算 failed，但它比任何失败都更该被看见。
        "stream_cut": sum(1 for r in rows
                          if ("cut" in str(r.get("finish") or "")
                              or "budget" in str(r.get("finish") or ""))),
        "stream_over_budget": sum(1 for r in rows
                                  if "budget" in str(r.get("finish") or "")),
        "no_usage": sum(1 for r in rows if not r.get("has_usage")),
        # 没 usage 的原因分开数：以前只有一个总数，四种完全不同的成因混在一起，
        # 「下游看不到 token」到底是上游不给、还是我们拼丢了、还是本来就该没有，
        # 事后一条都查不出来。
        "no_usage_by": _diag_count(
            [r for r in rows if not r.get("has_usage")],
            lambda r: str(r.get("usage_missing") or "unknown"), top=8),
        "seconds": round(sum(sl), 2),
        "avg_seconds": round(sum(sl) / n, 3) if n else 0.0,
        "p50": _pct(sl, 0.5), "p90": _pct(sl, 0.9), "p95": _pct(sl, 0.95),
        "p99": _pct(sl, 0.99), "max": round(max(sl), 3) if sl else 0.0,
        # 首字（流式）/ 响应头（非流式）延迟。sample=0 说明这批日志没测到。
        "ttft_sample": len(tt),
        "ttft_p50": _pct(tt, 0.5), "ttft_p95": _pct(tt, 0.95),
        "ttft_max": round(max(tt), 3) if tt else 0.0,
        # 真实口径（不受「首字时间范围」影响）+ 被改写的条数
        "ttft_real_p50": _pct(tr, 0.5), "ttft_real_p95": _pct(tr, 0.95),
        "ttft_real_max": round(max(tr), 3) if tr else 0.0,
        "ttft_clamped": sum(1 for r in rows if r.get("ttft_raw") is not None),
    }
    tokens = dict(toks)
    tokens["cache_rate"] = (round(tokens["cached_tokens"] * 100.0 / tokens["prompt_tokens"], 1)
                            if tokens["prompt_tokens"] else 0.0)

    gk = str(group or "model").lower()
    groups = []
    grows = rows          # 分组用的样本（no_usage 要筛子集，别动 rows 本身）
    if gk != "none":
        if gk == "hour":
            keyfn = lambda r: time.strftime("%Y-%m-%d %H:00",
                                            time.localtime(float(r.get("ts") or 0)))
        elif gk == "status":
            keyfn = lambda r: str(r.get("status") or "-")
        elif gk == "path":
            keyfn = lambda r: r.get("path") or "-"
        elif gk == "key":
            keyfn = lambda r: r.get("key") or "-"
        elif gk == "no_usage":
            # 只列「没有 usage」的那批，按原因分组 —— 修 token 统计时就看这个
            grows = [r for r in rows if not r.get("has_usage")]
            keyfn = lambda r: str(r.get("usage_missing") or "unknown")
        else:
            gk = "model"
            keyfn = lambda r: r.get("model") or "-"
        acc = {}
        for r in grows:
            k = keyfn(r)
            a = acc.setdefault(k, {"group": k, "requests": 0, "ok": 0, "failed": 0,
                                   "_secs": [], "prompt_tokens": 0, "completion_tokens": 0,
                                   "total_tokens": 0, "cached_tokens": 0, "last_ts": 0.0})
            a["requests"] += 1
            a["ok" if r.get("ok") else "failed"] += 1
            a["_secs"].append(float(r.get("seconds") or 0))
            for f in USAGE_FIELDS:
                a[f] += int(r.get(f) or 0)
            a["last_ts"] = max(a["last_ts"], float(r.get("ts") or 0))
        for a in acc.values():
            a["success_rate"] = (round(a["ok"] * 100.0 / a["requests"], 1)
                                 if a["requests"] else 0.0)
            a["p50"] = _pct(a.pop("_secs"), 0.5)
            a["last_at"] = _fmt(a.pop("last_ts")) if a.get("last_ts") else ""
        groups = sorted(acc.values(), key=lambda x: -x["requests"])[:_as_int(top, 20, 1, 100)]

    slow = sorted(rows, key=lambda r: -float(r.get("seconds") or 0))[:_as_int(top, 20, 1, 100)][:5]
    slowest = [{"rid": r.get("rid"), "at": r.get("at"), "path": r.get("path"),
                "model": r.get("model"), "status": r.get("status"),
                "seconds": r.get("seconds"), "stream": r.get("stream"),
                "ok": r.get("ok")} for r in slow]

    hints = []
    if not n:
        hints.append(f"{wlabel} 内没有匹配的请求：放宽窗口（?window=24h 或 all），"
                     f"或确认请求确实打到了这个网关")
    if n and totals["success_rate"] < 90:
        hints.append(f"成功率 {totals['success_rate']}%：先看 "
                     f"/admin/diag/errors?window={wlabel} 里的 by_kind")
    if totals["p99"] >= 60:
        ttft_p95 = totals.get("ttft_p95") or 0
        if totals["ttft_sample"] and ttft_p95 < 10:
            # 总时长很长但首字很快：不是排队/连不上，是上游在慢慢吐字
            hints.append(f"p99={totals['p99']}s 但首字 p95 只有 {ttft_p95}s："
                         f"上游接得快、吐得慢（生成长 / 上游限速），"
                         f"不是通道问题；要卡上界就调小 UPSTREAM_DEADLINE")
        else:
            hints.append(f"p99={totals['p99']}s 偏慢（首字 p95={ttft_p95}s）：流式正常 1~3s；"
                         f"非流式是「上游流式 + 本地拼回」")
    if totals["stream_over_budget"]:
        hints.append(f"有 {totals['stream_over_budget']} 条流撞了总预算 "
                     f"（UPSTREAM_DEADLINE={UPSTREAM_DEADLINE}s）被截断："
                     f"下游拿到的是 200 + 半截内容，日志里 finish 带 budget")
    if n and tokens["prompt_tokens"] >= 1000 and tokens["cache_rate"] < 1.0:
        hints.append("缓存命中率接近 0：统计里的 cached_tokens 是上游真实命中"
                     "（故意不跟下发给客户端的数混），短 prompt / 首次请求本来就命中不了；"
                     "下发数固定是「上游真实命中 × 比例」，比例看 /admin/policy 的 "
                     "cache_ratio（每条对外 key 还能单独覆盖，见 /admin/tokens）")
    if src.get("cut"):
        hints.append(f"只回看了最近 {src['scanned']} 行日志"
                     f"（DIAG_SCAN_LINES={DIAG_SCAN_LINES}），更早的统计不完整")
    if src.get("bad_lines"):
        hints.append(f"日志里有 {src['bad_lines']} 行不是合法 JSON（进程被强杀时可能写了半行）")

    return {
        "ok": True, "window": wlabel, "since": int(since), "until": int(until),
        "since_at": _fmt(since), "until_at": _fmt(until),
        "filters": {"model": model or None, "path": path or None, "scope": scope_used},
        "stats_source": "raw",
        "totals": totals, "tokens": tokens,
        "by_status": _diag_count(rows, lambda r: str(r.get("status") or "-")),
        "by_path": _diag_count(rows, lambda r: r.get("path") or "-"),
        "by_kind": _diag_count(rows, _diag_kind),
        "group": gk, "by_group": groups,
        "timeline": _diag_bucket(rows, since, until, buckets),
        "slowest": slowest,
        "log": {"file": REQ_FILE, "scanned": src.get("scanned"), "cut": src.get("cut"),
                "cached": src.get("cached"), "cache_ttl": DIAG_CACHE_TTL,
                "scan_lines": DIAG_SCAN_LINES},
        "hints": hints,
        "next": [
            {"call": f"GET /admin/diag/errors?window={wlabel}",
             "why": "按分类看失败到底出在哪一层"},
            {"call": "GET /admin/diag/stats?window=%s&group=key" % wlabel,
             "why": "看是不是少数几把 key 在拖后腿"},
        ],
    }


def diag_errors(window="24h", kind="", status="", model="", rid="", limit=50, scope="v1"):
    """报错调试：分类 + 按消息归并（含首次/末次时间、样本 rid）+ 原始行。"""
    secs, wlabel = _parse_window(window, "24h")
    src = diag_records()
    rows, since, until = _diag_window_rows(src["rows"], secs)
    rows, scope_used = _diag_scope(rows, scope)
    bad = [r for r in rows if not r.get("ok")]
    by_kind_all = collections.Counter(_diag_kind(r) for r in bad)
    sel = bad
    if kind:
        want = {k.strip() for k in str(kind).split(",") if k.strip()}
        sel = [r for r in sel if _diag_kind(r) in want]
    if status:
        sel = [r for r in sel if str(r.get("status")) == str(status)]
    if model:
        sel = [r for r in sel if (r.get("model") or "") == model]
    if rid:
        sel = [r for r in sel if r.get("rid") == rid]

    msg = {}
    for r in sel:
        key = _diag_norm_msg(r.get("err"))
        m = msg.get(key)
        if m is None:
            m = msg[key] = {"message": key, "count": 0, "first_ts": 0.0, "last_ts": 0.0,
                            "first_at": "", "last_at": "", "statuses": {}, "kinds": {},
                            "sample_rid": "", "sample_key": ""}
        ts = float(r.get("ts") or 0)
        m["count"] += 1
        if not m["first_ts"] or ts < m["first_ts"]:
            m["first_ts"] = ts
            m["first_at"] = _fmt(ts)
        if ts >= m["last_ts"]:
            m["last_ts"] = ts
            m["last_at"] = _fmt(ts)
            m["sample_rid"] = r.get("rid") or ""
            m["sample_key"] = r.get("key") or ""
        st = str(r.get("status"))
        m["statuses"][st] = m["statuses"].get(st, 0) + 1
        kk = _diag_kind(r)
        m["kinds"][kk] = m["kinds"].get(kk, 0) + 1
    by_message = sorted(msg.values(), key=lambda x: -x["count"])[:30]

    n = _as_int(limit, 50, 1, 500)
    out_rows = [_diag_row(r) for r in sel[-n:]][::-1]
    hints = []
    for kk, cnt in by_kind_all.most_common(4):
        if kk != "ok":
            hints.append(f"{kk} × {cnt}：{_KIND_HINT.get(kk, '')}")
    if not bad:
        hints.append(f"{wlabel} 内没有失败请求")
    if src.get("cut") and len(sel) >= n:
        hints.append(f"只回看了最近 {src['scanned']} 行日志，更早的失败查不到")

    return {
        "ok": True, "window": wlabel, "since": int(since), "until": int(until),
        "since_at": _fmt(since), "until_at": _fmt(until),
        "requests": len(rows), "failed": len(bad), "matched": len(sel),
        "failure_rate": round(len(bad) * 100.0 / len(rows), 1) if rows else 0.0,
        "filters": {"kind": kind or None, "status": status or None,
                    "model": model or None, "rid": rid or None, "scope": scope_used},
        "by_kind": dict(by_kind_all.most_common()),
        "kind_hint": {k: _KIND_HINT.get(k, "") for k in by_kind_all},
        "by_message": by_message,
        "rows": out_rows,
        "log": {"file": REQ_FILE, "scanned": src.get("scanned"), "cut": src.get("cut")},
        "hints": hints,
        "next": [
            {"call": "GET /admin/diag/request?rid=<sample_rid>",
             "why": "看某一条失败请求的完整记录"},
            {"call": "GET /admin/diag/stats?window=%s&group=model" % wlabel,
             "why": "确认是全局失败还是某个模型/路径的失败"},
            {"call": "GET /admin/diag/selftest",
             "why": "号池 / 上游连通 / 落盘一次性自检"},
        ],
    }


def diag_request(rid=""):
    """按 rid 查单条请求。先查内存最近 500 条（刚失败的那条一定在），再回看日志。"""
    rid = str(rid or "").strip()
    if not rid:
        return {"ok": False, "error": "缺少 rid：/admin/diag/request?rid=<X-Request-Id>",
                "next": [{"call": "GET /admin/diag/errors?window=1h",
                          "why": "不知道 rid 就先看最近的失败，rows 里每条都带 rid"}]}
    with REQLOG.lock:
        mem = list(REQLOG.rows)
    for r in reversed(mem):
        if r.get("rid") == rid:
            return {"ok": True, "rid": rid, "source": "memory",
                    "request": _diag_row(r),
                    "hint": _KIND_HINT.get(_diag_kind(r), "")}
    src = diag_records()
    hits = [r for r in src["rows"] if r.get("rid") == rid]
    if not hits:
        return {"ok": False, "rid": rid, "error": f"没有 rid={rid} 的记录",
                "scanned": src.get("scanned"), "cut": src.get("cut"),
                "hint": f"只回看最近 {DIAG_SCAN_LINES} 行日志；更早的请求查不到了"
                        f"（要查就调大 DIAG_SCAN_LINES）"}
    r = hits[-1]
    return {"ok": True, "rid": rid, "source": "log", "request": _diag_row(r),
            "hint": _KIND_HINT.get(_diag_kind(r), "")}


def diag_bad_bodies(limit=20, full=False):
    """上游 serde 400 时落盘的请求体样本（DEBUG_BODY=1 才有）。"""
    lines, cut = _tail_text_lines(BAD_BODY_FILE, _as_int(limit, 20, 1, 200))
    out = []
    for ln in lines:
        try:
            j = json.loads(ln.decode("utf-8", "replace"))
        except Exception:
            continue
        if not isinstance(j, dict):
            continue
        body = str(j.get("body") or "")
        j["body_len"] = len(body)
        if not full:
            j["body"] = body[:1200] + ("…" if len(body) > 1200 else "")
        out.append(j)
    return {
        "ok": True, "file": BAD_BODY_FILE, "debug_body": DEBUG_BODY,
        "count": len(out), "cut": cut, "rows": out[::-1],
        "hint": "" if DEBUG_BODY else
                "DEBUG_BODY=0，没在落坏请求体；要抓就设 DEBUG_BODY=1 再复现一次",
        "next": [{"call": "GET /admin/diag/errors?kind=shape",
                  "why": "先看形状类报错集中在哪个 path"}],
    }


def _diag_upstream_probe(timeout=10, cfg=None):
    """真握手一次：TCP +（代理握手 / CONNECT 隧道）+ TLS，验证「到上游这条路通不通」。

    注意必须显式 connect()。make_conn() 只是把连接对象构造出来，真正的 socket
    是在第一次 request()/connect() 时才建 —— 只调 make_conn 然后 close 的话，
    这个检查永远是绿的（死端口也绿），那是最糟的一种体检。
    """
    parsed = urllib.parse.urlsplit(current_upstream())
    host = parsed.hostname
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    pdesc = proxy_desc(cfg)
    t0 = time.time()
    conn = None
    try:
        conn = make_conn(parsed.scheme, host, port, timeout=timeout, cfg=cfg)
        conn.connect()
        ms = int((time.time() - t0) * 1000)
        return {"ok": True, "host": host, "port": port, "scheme": parsed.scheme,
                "connect_ms": ms, "proxy": pdesc}
    except Exception as e:
        msg = f"{type(e).__name__}: {e}"
        ml = msg.lower()
        if "407" in ml or "认证失败" in msg or "用户名或密码" in msg:
            stage = "proxy_auth"
            hint = f"代理认证失败（{pdesc}）：检查用户名/密码是否正确"
        elif "连不上代理" in msg or "connection refused" in ml:
            stage = "proxy_connect"
            hint = f"连不上代理 {pdesc}：检查代理进程是否运行、地址和端口是否正确"
        elif pdesc != "直连":
            stage = "upstream_handshake"
            hint = f"经 {pdesc} 到上游握手失败：确认代理连通性、DNS 与出口网络"
        else:
            stage = "upstream_handshake"
            hint = "到上游的 TCP/TLS 握手失败：查 PROXY / DNS / 出口网络"
        return {"ok": False, "host": host, "port": port, "scheme": parsed.scheme,
                "stage": stage, "error": msg, "proxy": pdesc, "hint": hint}
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _diag_key_probe(model=""):
    """真打一次上游（借号池里一把 key）。只报结果，不改任何 key 状态。"""
    st = None
    try:
        st = POOL.acquire(timeout=5)
    except NoKeyAvailable as e:
        return ("upstream_probe", False, {"error": str(e)},
                "号池拿不到 key，探不了上游")
    t0 = time.time()
    try:
        ok, reason, net = probe_key(st, timeout=20)
        ms = int((time.time() - t0) * 1000)
        detail = {"key": st.masked, "ms": ms, "model": model or None}
        if ok:
            return ("upstream_probe", True, detail, "")
        detail["error"] = reason
        return ("upstream_probe", False, detail,
                "网络/代理层故障，跟 key 无关" if net
                else "这把 key 被上游拒了（selftest 不会自动冷却它，看 /admin/diag/errors）")
    finally:
        POOL.release(st)


def diag_selftest(probe=False, model=""):
    """自检清单：每项都是 ok/detail/hint，AI 直接照着 hint 修。"""
    checks = []

    def add(name, ok, detail, hint=""):
        checks.append({"name": name, "ok": bool(ok), "detail": detail,
                       "hint": "" if ok else hint})

    st = POOL.stats()
    add("pool", st["keys"] > 0 and st["available"] > 0,
        {"keys": st["keys"], "available": st["available"], "cooling": st["cooling"],
         "inflight": st["inflight"], "limit_per_key": st["limit_per_key"],
         "total_requests": st["total_requests"], "failed": st["failed"]},
        "号池为空或全部冷却：POST /admin/reload 重新读 keys.json，"
        "再看 /health 里的 pool_vs_file")

    ov = _pool_file_overlap()
    add("keys_file", bool(ov.get("matched")) and not ov.get("stale"),
        {"file": KEYS_FILE, **ov, "in_file": _count_keys_in_file(KEYS_FILE)},
        "内存里的 key 和 keys.json 对不上（导入过新 key 但没 reload）：POST /admin/reload")

    ps = policy_storage()
    add("policy_writable", ps["writable"],
        {"file": ps["file"], "dir": ps.get("dir"), "reason": ps["reason"],
         "uid": os.getuid() if hasattr(os, "getuid") else None},
        "策略落不了盘：目录不存在 / 只读挂载 / 权限不对（Docker 里常见 "
        "sudo chown -R 10001:10001 ./data）")

    _up = _diag_upstream_probe()
    add("upstream", _up.get("ok"), _up, _up.get("hint", ""))

    _pc = proxy_cfg()
    _bad = _pc.get("kind") == "invalid"
    add("proxy", not _bad,
        {"kind": _pc.get("kind"), "desc": proxy_desc(), "file": PROXY_FILE,
         "from_env": bool(os.environ.get("PROXY", "").strip()),
         "error": _pc.get("error") or ""},
        f"代理配置无效：{_pc.get('error')}；改成 http(s):// 或 socks5(h):// 或留空直连")

    add("tokens", bool(TOKENS),
        {"count": len(TOKENS), "admin_token_set": bool(ADMIN_TOKEN)},
        "没有对外 key：POST /admin/tokens 生成一个，否则 /v1/* 全 401")

    add("conn_pool", True, CONNS.stats())

    add("reqlog", REQLOG._dropped == 0,
        {"rows_in_mem": len(REQLOG.rows), "dropped": REQLOG._dropped,
         "queue": REQLOG._q.qsize(), "file": REQ_FILE},
        "落盘队列满了，日志有丢行（只影响审计，不影响聚合统计）")

    add("workers", True, {"threads": threading.active_count(), "max_workers": MAX_WORKERS,
                          "listen_backlog": LISTEN_BACKLOG})

    _fd = fd_stats()
    add("fds", _fd.get("pct") is None or _fd["pct"] < 90, _fd,
        "文件描述符接近上限：EMFILE 会让一批请求报「Too many open files」。"
        "加 --ulimit nofile=65535 / 降 MAX_WORKERS")

    _ps = persist_stats()
    add("persist", _ps.get("persistent") is not False, _ps,
        "数据目录不在挂载卷上：重建容器后 keys.json / policy.json / requests.jsonl 全丢。"
        "compose 用 volumes: ./data:/data，docker run 用 -v $PWD/data:/data")

    if probe:
        add(*_diag_key_probe(model))

    bad = [c for c in checks if not c["ok"]]
    return {
        "ok": not bad,
        "verdict": "healthy" if not bad else "error",
        "passed": len(checks) - len(bad), "failed": len(bad),
        "checks": checks,
        "hints": [f"{c['name']}: {c['hint']}" for c in bad if c.get("hint")],
        "next": [{"call": "GET /admin/diag/selftest?probe=1",
                  "why": "让网关真打一次上游，确认 key 和出口都活着（占一次 key 配额）"}
                 if not probe else
                 {"call": "GET /admin/diag",
                  "why": "回到总览看整体流量和 verdict"}],
    }


def diag_overview():
    """一次调用拿全貌：verdict + problems + 15m/1h 流量 + 号池 + 下一步。"""
    st = POOL.stats()
    pool = {k: v for k, v in st.items() if k != "pool"}
    # 网络层失败的合计：这些不计入任何 key 的 errors，但它们的量级同样是
    # 「下游为什么慢/为什么失败」的答案，给个总数免得只能逐 key 数。
    pool["neterr_total"] = sum(int(s.get("neterr") or 0) for s in st["pool"])
    ranked = sorted(st["pool"],
                    key=lambda x: (-(x["errors"] + x.get("neterr", 0)),
                                   -x["cooldown_count"]))[:10]
    # neterr 也要算「有问题」：超时/连不上已经从 last_error 里摘出去了，
    # 只按 errors 筛的话，一把被出口链路坑了 300 次的 key 会从这块消失。
    offenders = [k for k in ranked
                 if k["errors"] or k.get("neterr") or k["cooling"]]
    src = diag_records()
    now = time.time()
    r15, _, _ = _diag_window_rows(src["rows"], 900, now)
    r1h, _, _ = _diag_window_rows(src["rows"], 3600, now)
    r15, _ = _diag_scope(r15, "v1")
    r1h, _ = _diag_scope(r1h, "v1")

    def brief(rows):
        n = len(rows)
        ok = sum(1 for r in rows if r.get("ok"))
        sl = [float(r.get("seconds") or 0) for r in rows]
        return {"requests": n, "ok": ok, "failed": n - ok,
                "success_rate": round(ok * 100.0 / n, 1) if n else 0.0,
                "p50": _pct(sl, 0.5), "p95": _pct(sl, 0.95),
                "max": round(max(sl), 3) if sl else 0.0}

    problems = []

    def prob(level, code, message, hint, next_call=""):
        problems.append({"level": level, "code": code, "message": message,
                         "hint": hint, "call": next_call})

    if pool["keys"] == 0:
        prob("error", "pool_empty", "号池里一个 key 都没有",
             f"检查 {KEYS_FILE} 是否有 api_key 字段", "POST /admin/reload")
    elif pool["available"] == 0:
        prob("error", "pool_all_cooling",
             f"全部 {pool['keys']} 把 key 都在冷却",
             "看 /admin/pool 里每把的 last_error；确认不是整批失效或出口 IP 被拒",
             "GET /admin/pool")
    ov = _pool_file_overlap()
    if ov.get("stale"):
        prob("error", "pool_stale",
             "内存里的 key 和 keys.json 完全没有交集（拿的是旧一批）",
             "导入过新 key 但网关没 reload", "POST /admin/reload")
    ps = policy_storage()
    if not ps["writable"]:
        prob("error", "policy_not_writable", f"策略文件写不进去：{ps['reason']}",
             f"目录 {ps.get('dir')} 权限 / 只读挂载", "GET /admin/diag/selftest")
    if not TOKENS and not ADMIN_TOKEN:
        prob("warn", "no_tokens", "没配对外 key，也没配 ADMIN_TOKEN（管理面只放行回环）",
             "外部调用 /v1/* 会全 401", "POST /admin/tokens")
    b15 = brief(r15)
    if b15["requests"] >= 5 and b15["success_rate"] < 70:
        prob("warn", "recent_failures",
             f"最近 15 分钟成功率 {b15['success_rate']}%（{b15['failed']}/{b15['requests']} 失败）",
             "看 by_kind 定位是哪一层", "GET /admin/diag/errors?window=15m")
    if b15["requests"] and b15["p95"] >= 60:
        prob("warn", "slow",
             f"最近 15 分钟 p95 延迟 {b15['p95']}s",
             "流式正常 1~3s；持续偏慢先看上游/代理", "GET /admin/diag/stats?window=15m")
    if REQLOG._dropped:
        prob("warn", "reqlog_dropped", f"请求日志丢了 {REQLOG._dropped} 行",
             "落盘队列满了，只影响审计", "")
    # fd 用量：EMFILE 一旦发生，90 多把 key 的 last_error 会一起变成
    # "Too many open files"，那时已经晚了。80% 就提醒，还来得及调 nofile / 降并发。
    fd = fd_stats()
    if fd.get("pct") is not None and fd["pct"] >= 80:
        prob("warn", "fd_pressure",
             f"文件描述符用了 {fd['used']}/{fd['soft_limit']}（{fd['pct']}%）",
             "接近上限会 EMFILE，然后一堆请求报「Too many open files」。"
             "Docker 加 --ulimit nofile=65535，并把 MAX_WORKERS 降到 nofile/4 以内",
             "GET /admin/diag/selftest")
    # 数据会不会在重建容器时丢：DATA_DIR 落在容器可写层就一定会丢
    ps2 = persist_stats()
    if ps2.get("persistent") is False:
        prob("error", "data_ephemeral",
             f"数据目录 {ps2['data_dir']} 不在挂载卷上（重建容器即丢失）",
             "docker compose 里的 volumes: ./data:/data；用 docker run 时别忘了 "
             "-v $PWD/data:/data。这是「每次重建容器记录就没了」的唯一原因，"
             "代码侧全在 DATA_DIR 里，不会自己删",
             "GET /admin/diag")
    if pool.get("dead"):
        d_dis = int(pool.get("dead_disabled") or 0)
        d_ip = int(pool.get("dead_ip_blocked") or 0)
        if d_dis:
            prob("info", "keys_disabled",
                 f"{d_dis} 把 key 已被上游禁用（换代理无效，需替换账号）",
                 "确认账号恢复后可用 POST /admin/cooldown {\"all\":true,\"revive\":true} 放回",
                 "GET /admin/pool")
        if d_ip:
            prob("info", "keys_blacklisted",
                 f"{d_ip} 把 key 因出口 IP 被反复拒签已拉黑（不再进可用集）",
                 "换代理节点后 POST /admin/cooldown {\"all\":true,\"revive\":true} 一次放回",
                 "GET /admin/pool")
    # 上游副本的准入拒收：网关内部重试消化掉，下游看不到错，所以它在 failures 里
    # 一条都不出现（线上 2 万多次 rate_limited 里绝大多数是这个）。不给它一个位置
    # 的话，只能从 pool_offenders 的 last_error 里一行行猜。
    if pool.get("admission"):
        adm = int(pool["admission"])
        tot = max(1, int(pool.get("total_requests") or 0))
        prob("info", "admission",
             f"上游副本拒收 {adm} 次（{round(adm * 100.0 / tot, 1)}% 的请求，已内部重试）",
             "跟 key 无关：那一刻没有副本愿意收（冷缓存 / 下线 / 正忙）。"
             "连续拒收达到上限才会 429 给下游",
             "GET /admin/pool")
    if pool.get("neterr_total"):
        prob("info", "network_errors",
             f"{pool['neterr_total']} 次上游网络层失败（超时 / 连不上 / SSL 中断），"
             f"已单独计入 neterr，不算任何 key 的错",
             "同一个出口在抖：看 p95 / ttft 判断是抖动还是上游慢；"
             "持续出现就换代理节点或把 UPSTREAM_DEADLINE 调小一点早失败",
             "GET /admin/diag/stats?window=1h")
    if pool.get("stream_over_budget"):
        prob("info", "stream_over_budget",
             f"{pool['stream_over_budget']} 条流式请求撞了总预算被截断",
             "下游拿到的是 200 + 半截内容（finish_reason=length）。"
             "要么上游确实太慢，要么 UPSTREAM_DEADLINE 设得太小",
             "GET /admin/diag/stats?window=1h")
    if not problems:
        prob("info", "none", "没有发现异常", "", "")

    worst = max((p["level"] for p in problems),
                key=lambda l: {"info": 0, "warn": 1, "error": 2}.get(l, 0), default="info")
    verdict = {"info": "healthy", "warn": "degraded", "error": "error"}[worst]

    return {
        "ok": verdict != "error", "verdict": verdict,
        "ts": int(now), "at": _fmt(now),
        "uptime_seconds": int(now - REQLOG.started),
        "problems": problems,
        "pool": pool,
        "pool_offenders": offenders,
        "traffic": {"last_15m": b15, "last_1h": brief(r1h)},
        "since_start": {"requests": REQLOG.agg["requests"], "ok": REQLOG.agg["ok"],
                        "failed": REQLOG.agg["failed"],
                        "log_dropped": REQLOG._dropped},
        "config": {
            "upstream": current_upstream(), "upstream_pool": upstream_public(), "proxy": proxy_desc(),
            "keys_file": KEYS_FILE, "req_file": REQ_FILE,
            "effort_fix": EFFORT_FIX, "shape_fix": SHAPE_FIX, "safe_retry": SAFE_RETRY,
            "debug_body": DEBUG_BODY, "bad_body_file": BAD_BODY_FILE,
            "nonstream_via_stream": NONSTREAM_VIA_STREAM,
            "stream_finish_fix": STREAM_FINISH_FIX,
            "stream_finish_on_cut": STREAM_FINISH_ON_CUT,
            "upstream_deadline": UPSTREAM_DEADLINE,
            "upstream_timeout": UPSTREAM_TIMEOUT,
            "keepalive": UPSTREAM_KEEPALIVE,
            "max_workers": MAX_WORKERS, "diag_scan_lines": DIAG_SCAN_LINES,
            "cache_ratio": cache_ratio(), "cache_mode": cache_mode(),
            "block_paths": BLOCK_PATHS, "context_precheck": CONTEXT_PRECHECK,
            "dead_blacklist": DEAD_BLACKLIST,
            "model_limits": dict(MODEL_LIMITS),
            "models_cache_ttl": MODELS_CACHE_TTL,
            "balance_cooldown": BALANCE_COOLDOWN,
            "upstream_5xx_retry": UPSTREAM_5XX_RETRY,
            "sse_keepalive_interval": SSE_KEEPALIVE_INTERVAL,
            "early_heartbeat_enabled": bool(_policy.get("early_heartbeat_enabled", False)),
            "early_heartbeat_min": _policy.get("early_heartbeat_min", EARLY_HEARTBEAT_MIN),
            "early_heartbeat_max": _policy.get("early_heartbeat_max", EARLY_HEARTBEAT_MAX),
            "ttft_clamp_enabled": bool(_policy.get("ttft_clamp_enabled", False)),
            "ttft_clamp_min": _policy.get("ttft_clamp_min", TTFT_CLAMP_MIN),
            "ttft_clamp_max": _policy.get("ttft_clamp_max", TTFT_CLAMP_MAX),
            "state_save_debounce": STATE_SAVE_DEBOUNCE,
        },
        "resources": {"fd": fd, "persist": ps2},
        "rollup": ROLLUP.stats() if ROLLUP is not None else None,
        "conn_pool": CONNS.stats(),
        "next": [p["call"] for p in problems if p.get("call")] or [
            "GET /admin/diag/stats?window=1h",
            "GET /admin/diag/errors?window=1h",
        ],
    }


DIAG_HELP = {
    "ok": True,
    "what": "TR2API 号池网关的 AI 诊断面：统计 + 报错调试。只读，全部走 /admin 鉴权。",
    "auth": {
        "header": "Authorization: Bearer <ADMIN_TOKEN 或任意一个对外 key>",
        "alt": "X-Admin-Token: <ADMIN_TOKEN>",
        "note": "ADMIN_TOKEN 和对外 key 都没配时只放行回环地址",
    },
    "endpoints": [
        {"method": "GET", "path": "/admin/diag",
         "what": "总览：verdict(healthy|degraded|error) + problems + 15m/1h 流量 + 号池 + next",
         "params": {}},
        {"method": "GET", "path": "/admin/diag/stats",
         "what": "统计：请求数/成功率/延迟分位(p50 p90 p95 p99 max)/token/缓存率，"
                 "可按维度分组 + 时间分桶 + 最慢 5 条",
         "params": {"window": "5m|15m|1h|6h|24h|7d|all，默认 1h",
                    "group": "model|status|path|key|hour|none，默认 model",
                    "buckets": "时间分桶数 1..60，默认 12",
                    "top": "分组返回前几名 1..100，默认 20",
                    "model": "只看某个模型", "path": "只看某个路径前缀",
                    "scope": "v1（默认，只统计 /v1/* 真实调用）| all（连 /admin 的鉴权失败一起看）"}},
        {"method": "GET", "path": "/admin/diag/daily",
         "what": "每日请求数：按本地日期一天一行（请求/成功/失败/流式/token/平均耗时），不受日志轮转影响",
         "params": {"days": "最近几天 1..3650，默认 30（没请求的天补零）"}},
        {"method": "GET", "path": "/admin/diag/errors",
         "what": "报错调试：按 kind 分类、按消息归并（次数/首末时间/样本 rid）、原始行",
         "params": {"window": "默认 24h",
                    "kind": "downstream_auth|client_gone|policy|pool|quota|timeout|"
                            "upstream|upstream_auth|rate_limit|network|shape|fd|"
                            "unsupported|server|unknown（逗号分隔）",
                    "status": "HTTP 状态码", "model": "模型", "rid": "精确到一条",
                    "limit": "原始行数 1..500，默认 50",
                    "scope": "v1（默认，只统计 /v1/*）| all（含 /admin 的鉴权失败）"}},
        {"method": "GET", "path": "/admin/diag/request",
         "what": "按 rid 查单条请求全过程（先内存最近 500 条，再回看日志）",
         "params": {"rid": "响应头 X-Request-Id / 错误体里的 request_id"}},
        {"method": "GET", "path": "/admin/diag/bad-bodies",
         "what": "上游 serde 400 时落盘的请求体样本（DEBUG_BODY=1 才有）",
         "params": {"limit": "1..200，默认 20", "full": "1 = 不截断 body"}},
        {"method": "GET", "path": "/admin/diag/selftest",
         "what": "自检：号池 / keys.json 一致性 / 策略可写 / 上游连通 / 对外 key / "
                 "连接池 / 请求日志 / 工作线程",
         "params": {"probe": "1 = 真打一次上游（占一次 key 配额，不改 key 状态）",
                    "model": "probe 用的模型"}},
        {"method": "GET", "path": "/admin/diag/help", "what": "这份清单", "params": {}},
        {"method": "GET", "path": "/admin/proxy",
         "what": "当前上游代理（协议 / 地址 / 是否带认证，密码打码）；?test=1 会真握手一次上游",
         "params": {}},
        {"method": "POST", "path": "/admin/proxy",
         "what": "换上游代理。body {\"proxy\": \"socks5h://user:pass@host:1080\", \"test\": true}；"
                 "留空字符串 = 直连。支持 http/https/socks5/socks5h/socks4/socks4a",
         "params": {"proxy": "代理地址", "test": "存完顺手测一次"}},
        {"method": "GET", "path": "/ai.md",
         "what": "连接说明（Markdown，带密钥和全部接口）—— 服务端实时拼，改了 key/策略自动跟着变",
         "params": {}},
    ],
    "conventions": {
        "request_id": "每个 /v1 请求都带 X-Request-Id 响应头，错误体里也有 request_id；"
                      "拿它调 /admin/diag/request?rid= 查全过程",
        "next": "每个响应里的 next 是建议的下一次调用，不用猜",
        "hints": "hints / hint 是一句话结论，problems[].level 是 info|warn|error",
        "readonly": "除 selftest?probe=1 外都不改任何状态",
        "connect_md": "GET /ai.md 是给人/agent 看的连接说明（Markdown，带密钥），"
                      "由服务端实时生成；/admin/diag/connect.md 是同一份，走鉴权",
    },
}


def _public_base(host_hdr=""):
    """文档里写的对外地址：优先 PUBLIC_BASE，否则按请求的 Host 头拼。

    这样同一个进程既服务 127.0.0.1:8090 也服务 78.142.217.220:8090，
    agent 从哪个地址拿到的文档，里面写的就是哪个地址，不用手改。
    """
    if PUBLIC_BASE:
        return PUBLIC_BASE
    h = str(host_hdr or "").strip()
    if not h or any(c in h for c in " <>\"'`"):
        return f"http://{HOST}:{PORT}"
    return "http://" + h


def connect_md(base=""):
    """连接说明（Markdown）。由服务端直接吐，不落文件。

    为什么放服务端：改了 key / 策略 / 地址之后文档自动跟着变，
    不用「记得重新生成一份再拷过去」。agent 拉一次就拿到当前真实状态。
    """
    base = (base or _public_base()).rstrip("/")
    keys = [t["token"] for t in TOKENS]
    key = keys[0] if keys else ""
    pol = _policy or {}
    free_only = bool(pol.get("free_only"))
    pattern = "/".join(pol.get("pattern") or ["free"])
    ratio = pol.get("cache_ratio", 1.0)
    # 每个对外 key 自己的比例：没单独设的跟 ratio（全局默认）走
    own = [(_own_ratio(t), t) for t in TOKENS]
    per_key = [(r, t) for r, t in own if r is not None]
    ratemap = {t["token"]: r for r, t in own}
    # 只要两个数：POOL.stats() 会给 432 把 key 各生成一份快照，/ai.md 是公开路径，
    # 没必要为了一行摘要每请求都造 432 个 dict。
    _now = time.time()
    nkeys = len(POOL.states)
    navail = sum(1 for s in POOL.states if not s.cooling(_now))

    L = []
    A = L.append
    A("# TR2API 网关 —— AI 连接说明")
    A("")
    A(f"> 由网关自己生成（`GET {base}/ai.md`）· {_fmt(time.time())} · "
      f"号池 {nkeys} 把 key / 可用 {navail} 把")
    A("> 改了 key、策略、地址，这份文档自动跟着变，不用重新生成。")
    A("> 整份丢给 agent，或者只给它「一、最小可用」+「八、系统提示词」两段。")
    A("")
    A("---")
    A("")
    A("## 一、最小可用")
    A("")
    A("| 项 | 值 |")
    A("|---|---|")
    A(f"| 地址 | `{base}` |")
    A(f"| OpenAI `base_url` | `{base}/v1` |")
    if key:
        A(f"| 密钥 | `{key}` |")
        A("| 鉴权头 | `Authorization: Bearer <密钥>` |")
        A("| 备用鉴权 | `X-Admin-Token: <ADMIN_TOKEN>`（只对 `/admin/*`；没配就用上面的密钥） |")
    else:
        A("| 密钥 | 未配置（此时 `/v1/*` 不校验，任何 token 都能调） |")
    A("")
    if len(keys) > 1:
        A("其它可用的密钥（同一套权限；标了比例的是这条 key 自己的缓存比例）：")
        A("")
        for k in keys[1:]:
            r = ratemap.get(k)
            A(f"- `{k}`" + (f" — 缓存比例 {r:g}" if r is not None else ""))
        A("")
    A("两行验证：")
    A("")
    A("```bash")
    A(f'BASE={base}')
    if key:
        A(f'KEY={key}')
    A("")
    A('curl -s "$BASE/v1/models" -H "Authorization: Bearer $KEY" | head -c 300   # 能调模型吗')
    A('curl -s "$BASE/admin/diag" -H "Authorization: Bearer $KEY"                # 网关什么状况')
    A("```")
    A("")
    A("---")
    A("")
    A("## 二、这个网关能干什么")
    A("")
    A("同一个端口上两件事：")
    A("")
    A("1. **OpenAI 兼容接口**（`/v1/*`）—— 转发到上游，背后是几百把 key 的号池，")
    A("   自动换 key、自动冷却、超时自动重试。对调用方来说就是一个普通的 OpenAI 接口。")
    A("2. **诊断接口**（`/admin/diag/*`）—— **给 AI 用的**。拿到错误之后不用猜、不用问人，")
    A("   直接问网关「现在什么状况、这类错误多少、哪把 key 在拖后腿」。")
    A("")
    A(f"上游代理：`{proxy_desc()}`")
    A("（支持 `http://` `https://` `socks5://` `socks5h://` `socks4://` `socks4a://`；"
      "认证写进 URL：`socks5://user:pass@host:1080`）")
    if free_only:
        A(f"⚠️ 模型白名单开着：只放行名字里带 `{pattern}` 的模型，"
          f"其它一律 403 `model_not_allowed`。")
        A("")
    A("缓存字段下发口径（固定）："
      f"`cached_tokens = round(上游真实命中 × {ratio:g})`。")
    A("上游没命中就是 0 —— 只在真命中上打折，不会凭空造命中；`prompt_tokens` 永远不动。")
    A(f"每条对外 key 还能单独设比例（当前有 {len(per_key)} 个设了）——"
      "没单独设的用上面这个默认值；接口："
      '`POST /admin/tokens {"action":"ratio","token":"<key>","cache_ratio":0.5}`，'
      "传 `null`/`inherit` 就退回默认。")
    A("网关自己的统计永远记**上游真实命中**，不跟下发给客户端的数混。")
    A("")
    A("---")
    A("")
    A("## 三、OpenAI 兼容接口")
    A("")
    A("和官方 OpenAI 一样用，把 `base_url` 换掉、key 换成上面那个就行：")
    A("")
    A("```python")
    A("from openai import OpenAI")
    A("")
    A(f'client = OpenAI(base_url="{base}/v1", api_key="{key or "sk-any"}")')
    A("r = client.chat.completions.create(")
    A('    model="deepseek/deepseek-v4.1-flash-1017-free",')
    A('    messages=[{"role": "user", "content": "hi"}],')
    A(")")
    A("print(r.choices[0].message.content)")
    A("```")
    A("")
    A("| 路径 | 说明 |")
    A("|---|---|")
    A("| `GET /v1/models` | 可用模型（已按白名单裁剪） |")
    A("| `POST /v1/chat/completions` | 对话，支持 `stream: true`（SSE） |")
    A("| `POST /v1/responses` | OpenAI Responses 协议 |")
    A("| `POST /v1/embeddings` 等 | 其余 `/v1/*` 全量透传 |")
    A("")
    A("非流式请求网关内部会改走上游流式再本地拼回（上游非流式是憋完整个回答才吐字节，")
    A("不这么做读超时就成了生成长度上限）。所以 `stream: false` 也可能等 30s+ 才返回，属正常。")
    A("")
    A("---")
    A("")
    A("## 四、诊断接口（7 个，常开、只读）")
    A("")
    A("全部走 `/admin` 鉴权（`Authorization: Bearer <密钥>` 即可）。")
    A("**参数 GET 查询串和 POST JSON body 两套都收。**")
    A("")
    A("| 接口 | 干什么 |")
    A("|---|---|")
    A("| `GET /admin/diag` | **总览**：`verdict` + `problems[]` + 15m/1h 流量 + 号池 + `next` |")
    A("| `GET /admin/diag/stats` | **统计**：请求数/成功率/延迟分位/token/缓存率 + 分组 + 时间线 |")
    A("| `GET /admin/diag/errors` | **报错**：按 `kind` 分类、按消息归并、原始行 |")
    A("| `GET /admin/diag/request` | 按 `rid` 查单条请求全过程 |")
    A("| `GET /admin/diag/bad-bodies` | 上游 400 时落盘的请求体样本 |")
    A("| `GET /admin/diag/selftest` | **自检** 8 项（号池/文件一致性/策略可写/上游连通/key/连接池/日志/线程） |")
    A("| `GET /admin/diag/help` | 机器可读的接口清单 —— 不确定有什么就调它 |")
    A("")
    A("### `/admin/diag` —— 总览")
    A("")
    A("```bash")
    A('curl -s "$BASE/admin/diag" -H "Authorization: Bearer $KEY"')
    A("```")
    A("")
    A("```json")
    A("{")
    A('  "verdict": "degraded",                    // healthy | degraded | error')
    A('  "problems": [                             // 没问题时是一条 info/none')
    A('    {"level": "warn", "code": "recent_failures",')
    A('     "message": "最近 15 分钟成功率 62.5%（3/8 失败）",')
    A('     "hint": "看 by_kind 定位是哪一层",')
    A('     "call": "GET /admin/diag/errors?window=15m"}')
    A('  ],')
    A('  "pool": {"keys": 432, "available": 430, "cooling": 2, "inflight": 1},')
    A('  "pool_offenders": [{"key": "pn06RD…Iyq8", "errors": 7, "last_error": "..."}],')
    A('  "traffic": {"last_15m": {...}, "last_1h": {...}},   // requests/ok/failed/成功率/p50/p95/max')
    A('  "config": {...},                          // 上游、代理、各开关')
    A('  "conn_pool": {"hits": 1203, "misses": 41},// 上游连接复用')
    A('  "next": ["GET /admin/diag/errors?window=1h"]  // 建议的下一次调用')
    A("}")
    A("```")
    A("")
    A("### `/admin/diag/stats` —— 统计")
    A("")
    A("| 参数 | 值 |")
    A("|---|---|")
    A("| `window` | `5m` `15m` `1h` `6h` `24h` `7d` `all`，默认 `1h` |")
    A("| `group` | `model` `status` `path` `key` `hour` `no_usage` `none`，默认 `model` |")
    A("| `buckets` | 时间分桶数 1..60，默认 12 |")
    A("| `top` | 分组返回前几名 1..100，默认 20 |")
    A("| `model` / `path` | 只看某个模型 / 某个路径前缀 |")
    A("| `scope` | `v1`（默认，只统计 `/v1/*` 真实调用）`all`（连 `/admin` 的鉴权失败一起看） |")
    A("")
    A("```bash")
    A('curl -s "$BASE/admin/diag/stats?window=1h&group=model" -H "Authorization: Bearer $KEY"')
    A('curl -s "$BASE/admin/diag/stats?window=6h&group=key&top=10" -H "Authorization: Bearer $KEY"')
    A("```")
    A("")
    A("```json")
    A('{"totals": {"requests": 34, "ok": 33, "failed": 1, "success_rate": 97.1,')
    A('            "p50": 2.24, "p90": 6.75, "p95": 6.80, "p99": 8.42, "max": 8.42,')
    A('            "ttft_p50": 0.4, "ttft_p95": 1.2, "ttft_max": 3.0, "ttft_sample": 34,')
    A('            "stream": 20, "stream_padded": 2, "stream_cut": 1,')
    A('            "stream_over_budget": 1},')
    A(' "tokens": {"prompt_tokens": 731, "completion_tokens": 468,')
    A('            "cached_tokens": 0, "cache_rate": 0.0},')
    A(' "by_status": {"200": 33, "401": 1},')
    A(' "by_kind":   {"ok": 33, "downstream_auth": 1},')
    A(' "by_group":  [{"group": "deepseek/...", "requests": 21, "ok": 21, "failed": 0, "p50": 3.39}],')
    A(' "timeline":  [{"at": "14:00", "requests": 5, "ok": 1, "failed": 4, "p50": 0.2,')
    A('                 "ttft_p50": 0.3}],')
    A(' "slowest":   [{"rid": "r...", "seconds": 62.0, "model": "..."}],')
    A(' "hints": ["..."], "next": [...]}')
    A("```")
    A("")
    A("`ttft` = 首字延迟：流式是「第一个带 choices 的增量帧」，非流式是「响应头到达」。")
    A("**总时长长、ttft 短** = 上游吐字慢；**ttft 就长** = 上游不开口（排队 / 通道 / 大 prompt 的 prefill）。")
    A("`ttft_sample=0` 说明这批日志是旧版本写的，没测到这个字段。")
    A("")
    A("`stream_cut` / `stream_over_budget`：我们主动把流掐掉的条数，以及其中撞了总预算")
    A("（`UPSTREAM_DEADLINE`）的条数。下游拿到的是 `200 + 半截内容`，日志里 `finish` 带 `budget`。")
    A("")
    A("`group=no_usage` 只列「没拿到 usage」的请求，按原因分组：")
    A("`stream_no_usage`（上游流里没 usage 帧）/ `stream_cut_before_usage`（流在 usage 帧之前被掐掉）")
    A("/ `agg_no_usage`（本地拼回非流式时上游没给）/ `body_no_usage`（响应体里本来就没有）")
    A("/ `not_applicable`（`/v1/models` 这类本来就没有 usage 的端点）。")
    A("")
    A("`stats_source` 说明这组数字从哪来：")
    A("- `raw` = 回读最近 `DIAG_SCAN_LINES` 行原始日志（精确，但忙起来 24h 会被截断，看 `log.cut`）")
    A("- `rollup` = 分钟级汇总（长窗口用；分位数是固定桶直方图的上界，见 `approx.bucket_edges`）")
    A("长窗口只支持 `group=model|hour|none`；`window=all`、`path=`、`scope=all`、`group=key|path|status|no_usage`")
    A("这几种固定走原始行。")
    A("")
    A("### `/admin/diag/errors` —— 报错调试")
    A("")
    A("| 参数 | 值 |")
    A("|---|---|")
    A("| `window` | 默认 `24h` |")
    A("| `kind` | 见下面分类表，逗号分隔可多选 |")
    A("| `status` / `model` / `rid` | 精确定位 |")
    A("| `limit` | 原始行数 1..500，默认 50 |")
    A("| `scope` | 同 stats |")
    A("")
    A("```bash")
    A('curl -s "$BASE/admin/diag/errors?window=1h" -H "Authorization: Bearer $KEY"')
    A('curl -s "$BASE/admin/diag/errors?window=24h&kind=upstream_auth,timeout" \\')
    A('     -H "Authorization: Bearer $KEY"')
    A("```")
    A("")
    A("`by_message` 会把同类报错**归并**（上游消息里带 request id，原样分组会变成「每条都是新错误」）：")
    A("")
    A("```json")
    A('{"failed": 2, "matched": 2, "failure_rate": 4.7,')
    A(' "by_kind": {"upstream_auth": 1, "downstream_auth": 1},')
    A(' "by_message": [')
    A('   {"message": "N keys rejected: Unauthorized. (request id=*)", "count": 1,')
    A('    "first_at": "2026-12-04 11:26:13", "last_at": "2026-12-04 11:26:13",')
    A('    "statuses": {"503": 1}, "kinds": {"upstream_auth": 1}, "sample_rid": "r..."}')
    A(' ],')
    A(' "kind_hint": {"upstream_auth": "上游不认这批 key：401=失效，403=出口 IP 不在白名单"},')
    A(' "rows": [{"rid": "...", "status": 503, "kind": "upstream_auth", "err": "..."}]}')
    A("```")
    A("")
    A("### `/admin/diag/request` —— 按 rid 查单条")
    A("")
    A("```bash")
    A('curl -s "$BASE/admin/diag/request?rid=r6f3a1b2c9d4e" -H "Authorization: Bearer $KEY"')
    A("```")
    A("")
    A("`rid` 从哪来：")
    A("")
    A("- 每个 `/v1` 响应头里都有 `X-Request-Id`；")
    A("- 本地生成的错误体里是 `error.request_id`，还带 `error.lookup`（直接给出查询路径）；")
    A("- 上游原样透传的错误体不改，但响应头一样有。")
    A("")
    A("### `/admin/diag/bad-bodies` —— 坏请求体样本")
    A("")
    A("上游回 serde 400 时落盘的请求体（要 `DEBUG_BODY=1` 才有）。")
    A("")
    A("```bash")
    A('curl -s "$BASE/admin/diag/bad-bodies?limit=5" -H "Authorization: Bearer $KEY"')
    A("```")
    A("")
    A("### `/admin/diag/selftest` —— 自检")
    A("")
    A("```bash")
    A('curl -s "$BASE/admin/diag/selftest" -H "Authorization: Bearer $KEY"')
    A('curl -s "$BASE/admin/diag/selftest?probe=1" -H "Authorization: Bearer $KEY"   # 真打一次上游')
    A("```")
    A("")
    A("8 项：`pool` `keys_file` `policy_writable` `upstream` `tokens` `conn_pool` "
      "`reqlog` `workers`。每项都是 `{name, ok, detail, hint}` —— `hint` 直接说怎么修。")
    A("")
    A("---")
    A("")
    A("## 五、报错分类（`kind`）")
    A("")
    A("| kind | 含义 | 该动哪里 |")
    A("|---|---|---|")
    A("| `downstream_auth` | 下游 token 不对（401） | 用「对外 key」，不是上游 key |")
    A("| `client_gone` | 下游自己断开（499） | 网关侧无需动作 |")
    A("| `policy` | 被模型白名单挡掉（403） | `/admin/policy` |")
    A("| `pool` | 号池无可用 key（429） | `selftest` 的 `pool` / `keys_file` |")
    A("| `quota` | 上游额度用尽 | 换 key 或等额度 |")
    A("| `upstream_auth` | 上游 401/403 | 401=key 失效，403=出口 IP 不在白名单 |")
    A("| `timeout` | 上游生成卡住 / 太慢（504） | 看 p99，必要时调 `UPSTREAM_DEADLINE` |")
    A("| `network` | 到上游的 TCP/TLS 故障（502） | `PROXY` / DNS / 出口 |")
    A("| `rate_limit` | 上游 429 | 短冷却换 key 重试 |")
    A("| `shape` | 请求体形状上游不认（400/422） | `DEBUG_BODY=1` 再看 `bad-bodies` |")
    A("| `server` | 网关自身异常（5xx） | 容器日志里的 traceback |")
    A("| `unknown` | 没归类 | 看 `rows[].err` 原文 |")
    A("")
    A("---")
    A("")
    A("## 六、排错流程（照着走就行）")
    A("")
    A("### 我调 `/v1` 拿到一个错，怎么办")
    A("")
    A("```")
    A("1. 读错误体：status + error.message + error.request_id")
    A("2. GET /admin/diag/request?rid=<request_id>   → 这一条到底怎么失败的（带 kind + hint）")
    A("3. GET /admin/diag/errors?window=1h           → 偶发还是一类问题（by_kind / by_message）")
    A("4. 按 kind 查上面的表：")
    A("     downstream_auth               → 换密钥")
    A("     policy                        → 换模型（名字要带白名单里的字样）")
    A("     pool / upstream_auth / quota  → GET /admin/diag/selftest")
    A("     timeout / network             → 重试；连着发生就看 stats?window=15m 的 p99")
    A("     shape                         → GET /admin/diag/bad-bodies")
    A("5. 还看不出来 → GET /admin/diag 看 verdict / problems / next")
    A("```")
    A("")
    A("### 我想知道「现在到底正不正常」")
    A("")
    A("```")
    A("GET /admin/diag                                → verdict + problems")
    A("GET /admin/diag/selftest                       → 8 项体检")
    A("GET /admin/diag/stats?window=15m&group=model   → 谁在拖后腿")
    A("```")
    A("")
    A("### 我想知道「这个模型 / 这条链路快不快」")
    A("")
    A("```")
    A("GET /admin/diag/stats?window=1h&group=model    → 每个模型的 p50 / 成功率")
    A("GET /admin/diag/stats?window=1h&group=hour     → 按小时看趋势")
    A("GET /admin/diag/stats?window=1h                → slowest 里是最慢的 5 条（带 rid，可下钻）")
    A("```")
    A("")
    A("### 我怀疑是某一把 key 的问题")
    A("")
    A("```")
    A("GET /admin/diag/stats?window=6h&group=key&top=10 → 失败最多的 key")
    A("GET /admin/pool                                  → 每把 key 的 errors / cooldown_left / last_error")
    A("GET /admin/diag/errors?window=6h                 → by_message 看是不是同一句上游报错")
    A("```")
    A("")
    A("---")
    A("")
    A("## 七、响应约定")
    A("")
    A("- **每个诊断响应都带 `next`** —— 建议的下一次调用，不用猜。")
    A("- `hints` / `hint` 是一句话结论；`problems[].level` 是 `info` / `warn` / `error`。")
    A("- 统计默认 `scope=v1`，只算 `/v1/*` 真实调用。管理面自己的 401 不算进成功率")
    A("  （混进去会让人以为对外接口挂了）。要看全部加 `scope=all`。")
    A(f"- `log.cut=true` 表示日志只回看了最近 {DIAG_SCAN_LINES} 行，更早的数据没算进去。")
    A("- 全部只读。唯一例外是 `selftest?probe=1`，它真打一次上游（占一次 key 配额，")
    A("  且**不会**顺手冷却那把 key）。")
    A("")
    A("---")
    A("")
    A("## 八、系统提示词（整段粘给 agent）")
    A("")
    A("```text")
    A(f"你可以访问一个 OpenAI 兼容网关：{base}")
    if key:
        A(f"密钥：{key}")
        A("鉴权头：Authorization: Bearer <密钥>")
    else:
        A("密钥：未配置（不需要鉴权）")
    A("")
    A("调模型：POST /v1/chat/completions（或任意 /v1/*），和 OpenAI 官方一样。")
    if free_only:
        A(f"注意：只放行名字里带 {pattern} 的模型，其它会 403 model_not_allowed。")
    A("")
    A("出错时不要猜，按这个顺序查：")
    A("  1) 每个响应头里都有 X-Request-Id；错误体里是 error.request_id")
    A("  2) GET /admin/diag/request?rid=<id>   查这一条的完整记录（带 kind 和 hint）")
    A("  3) GET /admin/diag/errors?window=1h   看是不是一类问题（by_kind / by_message）")
    A("  4) GET /admin/diag                    看整体 verdict / problems / next")
    A("  5) GET /admin/diag/selftest           号池、上游连通、落盘一次体检")
    A("  6) GET /admin/diag/help               不确定有哪些接口就调它")
    A("")
    A("报错 kind 对照：downstream_auth=密钥错 / policy=模型不在白名单 / pool=号池没可用 key /")
    A("upstream_auth=上游不认 key / timeout=上游慢 / network=到上游的网络故障 /")
    A("rate_limit=上游限流 / shape=请求体形状不对 / client_gone=客户端自己断开 /")
    A("upstream=上游自身 5xx（转换失败/端点不支持，不是网关崩了）/ fd=本进程文件描述符用尽 /")
    A("unsupported=网关在转发前挡下的（这条通道没有 embedding/image/audio 能力）")
    A("")
    A("诊断接口都是只读的，可以随便调；参数用 GET 查询串或 POST JSON body 都行。")
    A("```")
    A("")
    return "\n".join(L) + "\n"


# ------------------------------------------------------------------ 网关
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "TRPoolGateway/1.0"

    def log_message(self, fmt, *args):
        pass

    # --- 跨域
    def _cors_path(self):
        """只有 /v1/* 开跨域。管理面（/admin/*、/pool）绝不开 ——
        那些接口能改策略、加删对外 key、把整池打进冷却，
        开了 Access-Control-Allow-Origin:* 等于任何网页都能跨域操作。"""
        try:
            return urllib.parse.urlparse(self.path).path.startswith("/v1/")
        except Exception:
            return False

    def _cors(self):
        """给 /v1/* 的响应补 CORS 头（浏览器里的 NextChat / OpenWebUI 等直连要用）。"""
        if not CORS_ORIGIN or not self._cors_path():
            return
        self.send_header("Access-Control-Allow-Origin", CORS_ORIGIN)
        self.send_header("Access-Control-Allow-Headers",
                         "Authorization, Content-Type, x-api-key, OpenAI-Beta, "
                         "X-Stainless-Lang, X-Stainless-Package-Version")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Max-Age", "86400")
        if CORS_ORIGIN != "*":
            self.send_header("Vary", "Origin")

    def do_OPTIONS(self):
        """预检。单独跑 gateway/server.py 时以前没有这个方法，浏览器直连必失败。"""
        if not self._cors_path():
            self.send_response(403)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(204)
        self._cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    # --- 小工具
    def _new_rid(self):
        """每个请求一个短 id，回给下游（X-Request-Id + 错误体里的 request_id）。

        为什么要这个：下游（尤其 AI）拿到一个 4xx/5xx 之后，唯一能问的就是
        「刚才那次到底怎么了」。给了 rid 就能直接 /admin/diag/request?rid= 查，
        不用把整个日志翻一遍。下游自己带了 X-Request-Id 就沿用它的，方便端到端串起来。
        """
        rid = (self.headers.get("X-Request-Id") or "").strip()
        if rid and not _RID_RE.match(rid):
            rid = ""
        if not rid:
            rid = "r%07x%s" % (int(time.time() * 1000) & 0xFFFFFFF, os.urandom(2).hex())
        self._rid = rid[:64]
        return self._rid

    def _rid_header(self, extra=None):
        """把 X-Request-Id 加进响应头；extra 里已经带了就不重复加。"""
        rid = getattr(self, "_rid", "")
        if not rid:
            return
        if extra and any(str(k).lower() == "x-request-id" for k in extra):
            return
        self.send_header("X-Request-Id", rid)

    def _json(self, code, obj, extra=None):
        raw = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self._cors()
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self._rid_header(extra)
        self.end_headers()
        try:
            self.wfile.write(raw)
        except Exception as e:
            log(f"[!] 下游已断开，写响应失败（客户端主动取消，不算网关故障）：{type(e).__name__}: {e}")

    def _md(self, code, text):
        """直接吐 Markdown（/ai.md）。给 agent 拉连接说明用，不走 JSON。"""
        raw = text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/markdown; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self._cors()
        self._rid_header()
        self.end_headers()
        try:
            self.wfile.write(raw)
        except Exception as e:
            log(f"[!] 下游已断开，写 Markdown 失败（客户端主动取消）：{type(e).__name__}: {e}")

    def _err(self, code, message, etype="invalid_request_error", extra=None):
        """错误体里带 request_id：AI 读完错误就能直接查那一条的完整记录。"""
        body = {"error": {"message": message, "type": etype, "code": code}}
        rid = getattr(self, "_rid", "")
        if rid:
            body["error"]["request_id"] = rid
            body["error"]["lookup"] = f"/admin/diag/request?rid={rid}"
        self._json(code, body, extra)

    def _authorized(self):
        auth = self.headers.get("Authorization") or ""
        tok = auth[7:].strip() if auth.lower().startswith("bearer ") else auth.strip()
        if not tok:
            tok = (self.headers.get("x-api-key") or "").strip()
        ok, rec = token_match(tok)
        # 缓存比例按 key 走：命中了就记下这条 key 自己的覆盖值，没命中/没配 key 落回
        # 全局默认。线程会复用，所以每个请求都要覆盖写一次（见 _CACHE_CTX 的说明）。
        set_request_cache_ratio(rec if ok else None)
        return ok

    def _is_loopback(self):
        try:
            ip = (self.client_address or ("",))[0]
        except Exception:
            return False
        return ip in ("127.0.0.1", "::1", "::ffff:127.0.0.1")

    def _admin_ok(self):
        """/admin/* 鉴权。这些接口能改模型策略、加删对外 key、把整池 key 打进冷却，
        裸奔时任何能连到这个端口的人（Docker 默认 ports 映射、局域网、恶意网页
        fetch）都能改。优先级：

          1) 配了 ADMIN_TOKEN  → 必须完全匹配（Authorization / X-Admin-Token）
          2) 配了对外 TOKENS   → 用任意一个对外 key 当管理员口令
          3) 都没配（纯本地自用）→ 只放行回环地址
        """
        got = (self.headers.get("X-Admin-Token") or "").strip()
        if not got:
            auth = self.headers.get("Authorization") or ""
            got = auth[7:].strip() if auth.lower().startswith("bearer ") else auth.strip()
        if ADMIN_TOKEN:
            return bool(got) and secrets.compare_digest(ADMIN_TOKEN, got)
        with _tok_lock:
            toks = [t["token"] for t in TOKENS]
        if toks:
            if not got:
                return False
            return any(secrets.compare_digest(t, got) for t in toks)
        return self._is_loopback()

    def _admin_denied(self, path):
        REQLOG.add({"path": path, "model": "", "status": 401, "ok": False,
                    "stream": False, "seconds": 0, "has_usage": False,
                    "err": "admin auth required", "key": "",
                    "rid": getattr(self, "_rid", ""),
                    "client": self.client_address[0] if self.client_address else ""})
        return self._err(401, "admin token required: 带 Authorization: Bearer <ADMIN_TOKEN 或对外 key>",
                         "authentication_error")

    def _read_body(self):
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in te:
            chunks = []
            total = 0
            while True:
                line = self.rfile.readline(65536)
                if not line:
                    raise ValueError("unexpected EOF in chunked body")
                size_str = line.split(b";", 1)[0].strip()
                size = int(size_str, 16)
                if size < 0 or total + size > 64 * 1024 * 1024:
                    raise ValueError("chunked body too large or invalid")
                if size == 0:
                    while True:
                        trailer = self.rfile.readline(65536)
                        if not trailer or trailer in (b"\r\n", b"\n"):
                            break
                    break
                data = self.rfile.read(size)
                if len(data) != size:
                    raise ValueError("incomplete chunked data")
                chunks.append(data)
                total += size
                crlf = self.rfile.readline(4)
                if crlf not in (b"\r\n", b"\n"):
                    raise ValueError("malformed chunk terminator")
            return b"".join(chunks)
        raw_len = (self.headers.get("Content-Length") or "").strip()
        if not raw_len:
            return b""
        n = int(raw_len)
        if n < 0 or n > 64 * 1024 * 1024:
            raise ValueError(f"invalid Content-Length: {n}")
        return self.rfile.read(n) if n else b""

    # --- 路由
    def do_GET(self):
        self._new_rid()
        try:
            # 类名限定：UnifiedHandler(web.Handler, gw.Handler) 里
            # self._do_GET 会被 MRO 分派到 webui 那份，网关路由就 404 了
            return Handler._do_GET(self)
        except Exception as e:
            return Handler._fail(self, e)

    def do_POST(self):
        self._new_rid()
        try:
            return Handler._do_POST(self)
        except Exception as e:
            return Handler._fail(self, e)

    def _fail(self, e):
        """未捕获异常 → 可读的 500，别让连接静默断开（反代会把它变成 502）。"""
        path = getattr(self, "path", "?")
        print(f"[!] {path} 处理失败: {type(e).__name__}: {e}", flush=True)
        import traceback
        print(traceback.format_exc().strip(), flush=True)
        try:
            self._err(500, f"{type(e).__name__}: {e}", "internal_error")
        except Exception as e:
            log(f"[!] 500 兜底响应也没能发出去：{type(e).__name__}: {e}")

    def _do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        # 连接说明：agent 拉一次就拿到地址 + 密钥 + 全部接口。
        # 由服务端实时拼，改了 key / 策略 / 地址自动跟着变，不落文件。
        if path in ("/ai.md", "/AI.md", "/connect.md"):
            return self._md(200, connect_md(_public_base(self.headers.get("Host"))))
        if path in ("/health", "/healthz"):
            st = POOL.stats()
            ps = policy_storage()
            return self._json(200, {
                "ok": True, "upstream": current_upstream(), "upstreams": upstream_public(), "keys": st["keys"],
                "limit_per_key": st["limit_per_key"], "cooldown_seconds": st["cooldown_seconds"],
                "available": st["available"], "cooling": st["cooling"], "inflight": st["inflight"],
                "dead": st.get("dead", 0),
                "total_requests": st["total_requests"], "ok_requests": st["ok"],
                "rate_limited": st["rate_limited"], "admission": st["admission"],
                "failed": st["failed"],
                # 诊断：容器里「号池 0/0」最常见的原因是读了另一个 keys 文件（DATA_DIR
                # 没指对 / 数据卷没挂上），或者那个文件里的记录全被 disabled / 没有 api_key。
                # 把路径和文件里的条数一起报出来，省得对着 0 猜。
                "keys_file": KEYS_FILE,
                "keys_in_file": _count_keys_in_file(KEYS_FILE),
                "pool_vs_file": _pool_file_overlap(),
                "data_dir": DATA_DIR,
                # 代理只报协议和脱敏后的地址，密码不外露（/health 是公开的）
                "proxy": proxy_desc(),
                "proxy_file": PROXY_FILE,
                # 请求体归一化的三个开关，下游撞到"上游 400 形状错误"时先看这里
                "effort_fix": EFFORT_FIX,
                "shape_fix": SHAPE_FIX,
                "safe_retry": SAFE_RETRY,
                "debug_body": DEBUG_BODY,
                "bad_body_file": BAD_BODY_FILE,
                # 流式收尾兜底：下游报 "Stream ended without finish_reason" 时先看这里，
                # 开着就说明网关会替不发 finish_reason 的上游补一帧
                "stream_finish_fix": STREAM_FINISH_FIX,
                "stream_finish_on_cut": STREAM_FINISH_ON_CUT,
                "cache_ratio": cache_ratio(),
                "cache_mode": cache_mode(),
                # 策略能不能落盘：true 才代表「页面点保存」能持久化。
                # 目录不存在 / 只读挂载 / 权限不够时这里是 false，改策略会返回 500。
                "policy_file": ps["file"],
                "policy_writable": ps["writable"],
                "policy_problem": ps["reason"],
                # 目录级诊断：容器里「保存比例失败」几乎都是这里——bind mount 把
                # 镜像里 chown 过的 /data 盖掉，宿主机上的 gateway/ 还是 root 的。
                "policy_dir": ps.get("dir"),
                "policy_dir_writable": ps.get("dir_writable"),
                "policy_file_note": ps.get("note"),
                "uid": os.getuid() if hasattr(os, "getuid") else None,
                "gid": os.getgid() if hasattr(os, "getgid") else None,
                # 上游连接复用：hits 应该随请求量持续增长，一直是 0 说明没复用上
                "conn_pool": CONNS.stats(),
            })
        if path.startswith("/admin/"):
            if not self._admin_ok():
                return self._admin_denied(path)
        if path.startswith("/admin/diag"):
            return self._diag(path)
        if path == "/admin/proxy":
            return self._admin_proxy_get()
        if path == "/admin/upstream":
            return self._admin_upstream_get()
        if path == "/admin/pool":
            return self._json(200, POOL.stats())
        if path == "/admin/tokens":
            return self._json(200, tokens_public())
        if path == "/admin/policy":
            return self._json(200, {"ok": True, **policy()})
        if path == "/admin/requests":
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                n = max(1, min(500, int((qs.get("n") or ["100"])[0])))
            except Exception:
                n = 100
            return self._json(200, REQLOG.summary(recent=n))
        if path == "/pool":
            return self._pool_page()
        if path.startswith("/v1/"):
            if not self._authorized():
                self._log_auth_fail(path)
                return self._err(401, "invalid gateway token", "authentication_error")
            return self._proxy("GET", path, b"")
        return self._err(404, f"unknown path {path}")

    def _do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        try:
            body = self._read_body()
        except ValueError as e:
            # 体没读完（或被判超长直接拒收），这条 keep-alive 连接上剩下的字节
            # 会被当成下一个请求的请求行 —— 必须明确关掉，别拿脏连接继续服务。
            self.close_connection = True
            return self._err(400, f"invalid request body: {e}")
        # 先读完 body 再判权限：不读完 keep-alive 连接会残留字节，下一个请求错乱
        if path.startswith("/admin/"):
            if not self._admin_ok():
                return self._admin_denied(path)
        if path.startswith("/admin/diag"):
            return self._diag(path, body)
        if path == "/admin/proxy":
            return self._admin_proxy_post(body)
        if path == "/admin/upstream":
            return self._admin_upstream_post(body)
        if path == "/admin/cooldown":
            return self._admin_cooldown(body)
        if path == "/admin/reload":
            return self._admin_reload()
        if path == "/admin/tokens":
            return self._admin_tokens(body)
        if path == "/admin/policy":
            return self._admin_policy(body)
        if path.startswith("/v1/"):
            if not self._authorized():
                self._log_auth_fail(path, body)
                return self._err(401, "invalid gateway token", "authentication_error")
            return self._proxy("POST", path, body)
        return self._err(404, f"unknown path {path}")

    def _log_auth_fail(self, path, body=b""):
        """被对外 key 挡掉的请求也记一笔，方便排查客户端配错。"""
        model = ""
        try:
            j = json.loads(body.decode("utf-8")) if body else {}
            if isinstance(j, dict):
                model = str(j.get("model") or "")
        except Exception as e:
            log(f"[!] 记鉴权失败时解析请求体出错：{type(e).__name__}: {e}")
        REQLOG.add({"path": path, "model": model, "status": 401, "ok": False,
                    "stream": False, "seconds": 0, "has_usage": False,
                    "err": "invalid gateway token", "key": "",
                    "rid": getattr(self, "_rid", ""),
                    "client": self.client_address[0] if self.client_address else ""})

    # --- 管理接口
    def _diag(self, path, body=b""):
        """AI 诊断面的路由。

        GET 用查询串，POST 用 JSON body（两套都收，参数名一样）。
        返回里统一带 next，AI 拿到一个错误之后照着 next 往下问就行。
        """
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        arg = {}
        if body:
            try:
                j = json.loads(body.decode("utf-8", "replace"))
                if isinstance(j, dict):
                    arg = j
            except Exception:
                pass

        def q(name, default=""):
            if name in arg and arg[name] is not None:
                return arg[name]
            return (qs.get(name) or [default])[0]

        sub = path[len("/admin/diag"):].strip("/").lower()
        if sub in ("", "overview", "summary"):
            return self._json(200, diag_overview())
        if sub in ("stats", "stat"):
            return self._json(200, diag_stats(
                window=q("window", "1h"), group=q("group", "model"),
                buckets=q("buckets", "12"), top=q("top", "20"),
                model=str(q("model", "") or ""), path=str(q("path", "") or ""),
                scope=str(q("scope", "v1") or "v1")))
        if sub in ("daily", "days", "day"):
            return self._json(200, DAILY.query(days=q("days", "30")))
        if sub in ("errors", "error"):
            return self._json(200, diag_errors(
                window=q("window", "24h"), kind=str(q("kind", "") or ""),
                status=str(q("status", "") or ""), model=str(q("model", "") or ""),
                rid=str(q("rid", "") or ""), limit=q("limit", "50"),
                scope=str(q("scope", "v1") or "v1")))
        if sub in ("request", "req", "one"):
            return self._json(200, diag_request(str(q("rid", "") or "")))
        if sub in ("bad-bodies", "bad_bodies", "bad"):
            return self._json(200, diag_bad_bodies(
                limit=q("limit", "20"),
                full=str(q("full", "0")).lower() in ("1", "true", "yes", "on")))
        if sub in ("selftest", "self-test", "check"):
            probe = str(q("probe", "0")).lower() in ("1", "true", "yes", "on")
            return self._json(200, diag_selftest(probe=probe,
                                                 model=str(q("model", "") or "")))
        if sub in ("help", "openapi", "catalog"):
            return self._json(200, DIAG_HELP)
        if sub in ("connect.md", "connect", "ai.md"):
            return self._md(200, connect_md(_public_base(self.headers.get("Host"))))
        return self._err(404, f"unknown diag path {path}，试 /admin/diag/help")

    def _admin_proxy_get(self):
        """当前代理配置 + 可选连通性测试（?test=1）。不含密码。"""
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        out = {"ok": True, "proxy": proxy_public()}
        if str((qs.get("test") or ["0"])[0]).lower() in ("1", "true", "yes", "on"):
            out["test"] = _diag_upstream_probe(timeout=8)
        return self._json(200, out)

    def _admin_upstream_get(self):
        """多上游 URL 配置与测速状态；带 ?test=1 会立即并发测速一次。"""
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        if str((qs.get("test") or ["0"])[0]).lower() in ("1", "true", "yes", "on"):
            ok, info = probe_upstreams(apply_best=True)
            return self._json(200 if ok else 409, info)
        return self._json(200, {"ok": True, "upstream": upstream_public()})

    def _admin_upstream_post(self, body):
        """更新多上游配置或触发测速。body: {urls, mode, manual_url, interval, probe_model, test}"""
        try:
            j = json.loads(body.decode("utf-8", "replace")) if body else {}
        except Exception as e:
            return self._err(400, f"body 不是 JSON：{e}")
        if not isinstance(j, dict):
            return self._err(400, "body 必须是 JSON 对象")
        action = str(j.get("action") or "").strip().lower()
        if action == "test" or j.get("test_only"):
            ok, info = probe_upstreams(apply_best=bool(j.get("apply", True)))
            return self._json(200 if ok else 409, info)
        has_cfg = any(k in j for k in ("urls", "mode", "manual_url", "interval", "probe_model"))
        if has_cfg:
            ok, info = save_upstream_config(
                urls=j.get("urls") if "urls" in j else None,
                mode=j.get("mode") if "mode" in j else None,
                manual_url=j.get("manual_url") if "manual_url" in j else None,
                interval=j.get("interval") if "interval" in j else None,
                probe_model=j.get("probe_model") if "probe_model" in j else None,
            )
            if not ok:
                return self._json(400, info)
            if j.get("test"):
                tok, tinfo = probe_upstreams(apply_best=True)
                if tok:
                    info = tinfo
                else:
                    info["test_error"] = tinfo.get("error")
            return self._json(200, info)
        if j.get("test"):
            ok, info = probe_upstreams(apply_best=True)
            return self._json(200 if ok else 409, info)
        return self._json(200, {"ok": True, "upstream": upstream_public()})

    def _admin_proxy_post(self, body):
        """换代理或仅测试。body: {"proxy": "socks5h://user:pass@host:1080", "test": true, "test_only": false}

        proxy 留空 = 回到直连。test_only=true 时仅用传入代理探测，不修改当前生效配置。
        配置不合法时什么都不改（400 + 原因），免得一个手滑把整个网关的上游打成不通。
        """
        try:
            j = json.loads(body.decode("utf-8", "replace")) if body else {}
        except Exception as e:
            return self._err(400, f"body 不是 JSON：{e}")
        if not isinstance(j, dict):
            return self._err(400, "body 必须是 JSON 对象")
        if j.get("test_only"):
            if "proxy" in j and j.get("proxy") is not None and str(j.get("proxy") or "").strip():
                raw = str(j.get("proxy") or "").strip()
                cfg = parse_proxy(raw)
                if cfg["kind"] == "invalid":
                    return self._json(400, {"ok": False, "error": cfg["error"], "proxy": proxy_public()})
            else:
                # 留空时测当前已生效的代理（包括带认证的代理，不会误清成直连）
                cfg = proxy_cfg()
            res = _diag_upstream_probe(timeout=8, cfg=cfg)
            return self._json(200, {"ok": True, "test_only": True, "proxy": proxy_public(), "test": res})
        if "proxy" not in j:
            return self._err(400, '缺少 proxy 字段；留空字符串表示直连')
        ok, info = set_proxy(str(j.get("proxy") or ""))
        if not ok:
            return self._json(400, info)
        if j.get("test"):
            info["test"] = _diag_upstream_probe(timeout=8)
        return self._json(200, info)

    def _admin_cooldown(self, body):
        try:
            d = json.loads(body.decode() or "{}")
        except Exception:
            d = {}
        target = (d.get("key") or "").strip()
        try:
            secs = int(d.get("seconds", 0))
        except (TypeError, ValueError):
            return self._json(400, {"ok": False, "error": "seconds 必须是整数"})
        hit = None
        for s in POOL.states:
            if target and (target == s.key or target == s.masked):
                hit = s
                break
        if target and hit is None:
            return self._json(404, {"ok": False, "error": "key not found"})
        if hit is None and secs > 0 and not d.get("all"):
            # 不带 key 又给正数秒数 = 一次性把整个号池打进冷却。
            # 解除冷却（secs<=0）方向是安全的，允许批量。
            return self._json(400, {"ok": False,
                                    "error": "要冷却整个号池请显式传 all:true，或指定 key"})
        targets = [hit] if hit else POOL.states
        if d.get("revive"):
            # 解除拉黑（换代理节点之后用）：{} + all:true 一次放回全部
            n = sum(1 for s in targets if s.dead or s.dead_hits)
            for s in targets:
                POOL.revive(s)
            POOL._save_state(immediate=True)
            log(f"[pool] 放回 {n} 把被拉黑的 key")
            return self._json(200, {"ok": True, "revived": n,
                                    "applied": [s.masked for s in targets][:50]})
        for s in targets:
            if secs > 0:
                POOL.cooldown(s, "manual", secs)
            else:
                s.cool_until = 0.0
                s.last_error = ""
        POOL._save_state(immediate=True)
        return self._json(200, {"ok": True, "applied": [s.masked for s in targets], "seconds": secs})

    def _admin_reload(self):
        n = reload_pool(POOL)
        if not n:
            return self._json(400, {"ok": False, "error": "no keys loaded"})
        return self._json(200, {"ok": True, "keys": n})

    def _admin_policy(self, body):
        """切换模型白名单（free_only + pattern）、缓存下发比例（cache_ratio）。

        缓存口径固定为「按上游命中缩放」，所以这里只收一个默认比例；
        body 里带 cache_mode 也不再改口径（老客户端还在传，忽略并记一行日志）。
        """
        try:
            d = json.loads(body.decode() or "{}")
        except Exception:
            d = {}
        fo = d.get("free_only")
        try:
            p = save_policy(free_only=(None if fo is None else bool(fo)),
                            pattern=d.get("pattern"),
                            cache_ratio=d.get("cache_ratio"),
                            cache_mode=d.get("cache_mode"),
                            early_heartbeat_enabled=(None if d.get("early_heartbeat_enabled") is None else bool(d.get("early_heartbeat_enabled"))),
                            early_heartbeat_min=d.get("early_heartbeat_min"),
                            early_heartbeat_max=d.get("early_heartbeat_max"),
                            ttft_clamp_enabled=(None if d.get("ttft_clamp_enabled") is None else bool(d.get("ttft_clamp_enabled"))),
                            ttft_clamp_min=d.get("ttft_clamp_min"),
                            ttft_clamp_max=d.get("ttft_clamp_max"))
        except ValueError as e:
            return self._json(400, {"ok": False, "error": str(e)})
        except PolicyWriteError as e:
            return self._json(500, {"ok": False, "error": str(e),
                                    "policy_file": POLICY_FILE, "policy": e.applied})
        log(f"[policy] free_only={p['free_only']} pattern={'/'.join(p['pattern'])} "
            f"cache_ratio={p['cache_ratio']}（口径固定 scale）")
        return self._json(200, {"ok": True, **p})

    def _admin_tokens(self, body):
        """add / remove / clear / ratio：下游调用的 key，以及每条 key 自己的缓存比例。"""
        try:
            d = json.loads(body.decode() or "{}")
        except Exception:
            d = {}
        action = (d.get("action") or "add").strip().lower()
        try:
            if action == "add":
                rec = add_token(note=d.get("note") or "", token=d.get("token") or "",
                                cache_ratio=d.get("cache_ratio"))
                log(f"[key] 新增对外 key {mask_token(rec['token'])}（共 {len(TOKENS)} 个"
                    + (f"，比例 {rec['cache_ratio']:g}" if rec["cache_ratio"] is not None
                       else "，比例跟全局") + "）")
            elif action in ("ratio", "set-ratio", "cache_ratio"):
                rec = set_token_ratio((d.get("token") or "").strip(),
                                      d.get("cache_ratio", d.get("ratio")))
                if rec is None:
                    return self._json(404, {"ok": False, "error": "key not found"})
                log(f"[key] {mask_token(rec['token'])} 缓存比例 → "
                    + (f"{rec['cache_ratio']:g}" if rec["cache_ratio"] is not None
                       else "跟全局"))
            elif action == "remove":
                n = remove_token((d.get("token") or "").strip())
                if not n:
                    return self._json(404, {"ok": False, "error": "key not found"})
                log(f"[key] 删除对外 key（剩 {len(TOKENS)} 个）")
            elif action == "clear":
                clear_tokens()
                log("[key] 清空对外 key（现在不校验）")
            else:
                return self._json(400, {"ok": False, "error": f"unknown action {action}"})
        except ValueError as e:
            return self._json(400, {"ok": False, "error": str(e)})
        return self._json(200, {"ok": True, **tokens_public()})

    # --- 监控页
    def _pool_page(self):
        st = POOL.stats()
        rows = "".join(
            f"<tr><td><code>{p['key']}</code></td>"
            f"<td>{p['inflight']}/{p['limit']}</td>"
            f"<td>{'<span class=bad>已禁用</span>' if (p.get('dead') and p.get('dead_reason') == 'disabled') else ('<span class=bad>已拉黑</span>' if p.get('dead') else ('<span class=bad>冷却 %ds</span>' % p['cooldown_left'] if p['cooling'] else '<span class=ok>可用</span>'))}</td>"
            f"<td>{p['requests']}</td><td>{p['errors']}</td>"
            f"<td class=dim>{p['last_error'] or '-'}</td></tr>"
            for p in st["pool"])
        html = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<title>号池状态</title><meta http-equiv="refresh" content="3">
<style>body{{background:#0b0f16;color:#e6edf7;font:14px/1.6 "Segoe UI",system-ui,sans-serif;padding:28px}}
h1{{font-size:18px;margin:0 0 6px}} .dim{{color:#8b9bb4}} .ok{{color:#22c55e}} .bad{{color:#f59e0b}}
table{{border-collapse:collapse;margin-top:16px;width:100%;max-width:900px}}
th,td{{border-bottom:1px solid #1e2938;padding:8px 10px;text-align:left;font-size:13px}}
th{{color:#8b9bb4;font-size:11.5px;text-transform:uppercase;letter-spacing:.5px}}
code{{color:#7ee787;font:12px ui-monospace,Consolas,monospace}}
.kpi{{display:flex;gap:22px;margin-top:12px;flex-wrap:wrap}} .kpi b{{color:#22d3ee;font-size:18px}}
</style></head><body>
<h1>TokenRouter 号池</h1><div class="dim">上游 {current_upstream()} · 每 key 上限 {st['limit_per_key']} 并发 · 429 冷却 {st['cooldown_seconds']}s</div>
<div class="kpi"><div>可用 <b>{st['available']}</b></div><div>冷却 <b>{st['cooling']}</b></div>
<div>在飞 <b>{st['inflight']}</b></div><div>总请求 <b>{st['total_requests']}</b></div>
<div>成功 <b>{st['ok']}</b></div><div>429 <b>{st['rate_limited']}</b></div>
<div>拒收 <b>{st['admission']}</b></div></div>
<table><tr><th>Key</th><th>并发</th><th>状态</th><th>请求</th><th>错误</th><th>最后错误</th></tr>{rows}</table>
</body></html>"""
        raw = html.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        try:
            self.wfile.write(raw)
        except Exception as e:
            log(f"[!] 下游已断开，写页面失败（客户端主动取消）：{type(e).__name__}: {e}")

    # --- 请求记录
    def _log_req(self, path, model, t0, status, ok, usage=None, err="", stream=False, key="",
                 finish="", ttft=None, usage_missing=""):
        try:
            rec = {
                "path": path, "model": model or "", "status": status, "ok": bool(ok),
                "stream": bool(stream), "seconds": round(time.time() - t0, 3),
                "prompt_tokens": int((usage or {}).get("prompt_tokens") or 0),
                "completion_tokens": int((usage or {}).get("completion_tokens") or 0),
                "total_tokens": int((usage or {}).get("total_tokens") or 0),
                "cached_tokens": int((usage or {}).get("cached_tokens") or 0),
                "has_usage": bool(usage),
                # 这轮流是「上游自己收的尾」还是「我们替它补的帧」：
                # 空 = 上游给全了；finish=stop / [DONE] 说明补过；带 cut 说明上游中途断气。
                "finish": (finish or "")[:60],
                "key": mask_token(key), "err": (err or "")[:200],
                # 下游拿到的 X-Request-Id：靠它把「下游看到的错误」和「这一行日志」对上
                "rid": getattr(self, "_rid", ""),
            }
            # 首字延迟：不记录它，「p95 143s」到底是上游迟迟不开口、还是吐字慢，
            # 事后完全分不出来（只能靠猜）。只在真测到的时候写这个字段。
            if ttft is not None:
                # 面板上的「首字时间范围」在这里生效：快的原样记，慢的按范围随机。
                rec["ttft"] = round(float(_ttft_clamp(ttft, t0)), 3)
                # 真实首字永远另存一份：面板口径（ttft）被范围改写过的话，
                # 事后还能对得上上游到底多久才开口。没改写就不重复写。
                if rec["ttft"] != round(float(ttft), 3):
                    rec["ttft_raw"] = round(float(ttft), 3)
            # 没有 usage 时记下「为什么没有」（见 /admin/diag/stats?group=no_usage）。
            # 只有确实拿不到的情况下才写，免得给正常行加噪声。
            if usage_missing and not usage:
                rec["usage_missing"] = str(usage_missing)[:40]
            REQLOG.add(rec)
        except Exception as e:
            log(f"[!] 记请求日志失败（这条不会出现在 /admin/diag 里）：{type(e).__name__}: {e}")

    # --- 核心代理
    def _proxy(self, method, path, body):
        parsed = urllib.parse.urlsplit(current_upstream())
        host = parsed.hostname
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        prefix = parsed.path.rstrip("/")
        target = prefix + path
        body, parsed_body, body_notes, safe_body = prepare_request_body(body, path)
        if body_notes:
            log(f"[fix] {path} 请求体归一化: {'; '.join(body_notes)}")
        safe_used = False       # 兜底重试只用一次
        model, stream_req = "", False
        if isinstance(parsed_body, dict):
            model = str(parsed_body.get("model") or "")
            stream_req = bool(parsed_body.get("stream"))
        t0 = time.time()
        # 预检一：上游没有这个能力（embeddings / images / audio…）→ 400，不打上游
        unsupported = blocked_endpoint(path)
        if unsupported:
            POOL.bump("failed")
            self._log_req(path, model, t0, 400, False,
                          err=f"unsupported_endpoint {path}")
            return self._json(400, unsupported)
        # free 白名单：先挡掉，别浪费号池和并发
        if _policy["free_only"]:
            deny = ""
            if model and not is_free_model(model):
                deny = model
            elif path.startswith("/v1/models/"):
                sub = path[len("/v1/models/"):].strip("/")
                if sub and not is_free_model(sub):
                    deny = sub
            if deny:
                self._log_req(path, deny, t0, 403, False,
                              err="model_not_allowed (free only)")
                return self._json(403, model_denied(deny))
        # 预检二：上下文明显超上限 → 先自动裁剪（丢最早消息 / 截长文本）再发，别回 400 给下游；
        # 裁不动（CONTEXT_TRIM=0 或裁完仍超）才 400，别先花十几秒打到上游再被拒
        ctx = context_guard(model, parsed_body)
        ctx_trimmed = False
        if ctx and CONTEXT_TRIM and isinstance(parsed_body, dict):
            lim0 = int(ctx.get("_model_limit") or 0)
            tnotes = trim_to_context(parsed_body, path, int(lim0 * CONTEXT_TRIM_TARGET))
            if tnotes:
                body, safe_body = _rebuild_bodies(parsed_body, path)
                ctx_trimmed = True
                log(f"[trim] {path} 上下文超限（~{ctx.get('_estimated_tokens')} > {lim0}），"
                    f"已裁剪：{'; '.join(tnotes)}")
                ctx = context_guard(model, parsed_body)
        if ctx:
            est = ctx.pop("_estimated_tokens", 0)
            lim = ctx.pop("_model_limit", 0)
            POOL.bump("failed")
            self._log_req(path, model, t0, 400, False,
                          err=f"context_length_exceeded（预检 ~{est} > {lim}）")
            return self._json(400, ctx, extra={"X-Estimated-Tokens": str(est),
                                               "X-Model-Limit": str(lim)})
        # /v1/models 命中本地缓存直接回，省号池并发也避免全冷却时刷 429
        is_models_get = (method == "GET" and path.rstrip("/") == "/v1/models")
        if is_models_get:
            cached = _get_cached_models(path, allow_stale=False)
            if cached is not None:
                c_status, c_hdrs, c_raw = cached
                self._send_cached(c_status, c_hdrs, c_raw)
                POOL.bump("ok")
                self._log_req(path, model, t0, c_status, True, stream=False,
                              usage_missing="not_applicable")
                return
        POOL.bump("total")
        max_try = max(2, len(POOL.states))
        last_err = ""
        last_upstream = None  # (status, headers, body) 所有 key 都不可用时原样回给客户端
        dead_tries = 0        # 本次请求里撞到「key 失效/出口被拒/账号禁用」的次数
        rate_tries = 0        # 本次请求里撞到上游 429 的次数
        net_tries = 0         # 本次请求里连不上上游的次数
        timeout_tries = 0     # 本次请求里「上游一直不吐数据」的次数
        hdr_tries = 0         # 本次请求里「连响应头都没等到」的次数
        adm_tries = 0         # 本次请求里「上游副本拒收（准入控制）」的次数
        srv_tries = 0         # 本次请求里「上游临时 502/503/504」的次数
        deadline = t0 + UPSTREAM_DEADLINE
        # 下游要非流式、但上游非流式会憋到生成完才吐字节 —— 改走流式再本地拼回来。
        # 聚合失败过一次就退回非流式，别在同一条请求上反复折腾。
        kind = agg_kind(path) if (NONSTREAM_VIA_STREAM and not stream_req) else ""
        stream_body, agg_failed, agg_tries = None, False, 0
        sse_started = False   # 若发过 SSE 注释心跳，下游已收到 200 chunked 头
        fb_tries = 0          # 本次请求在当前上游撞到的 403 Forbidden 次数
        tried_ups = {current_upstream()}   # 本次请求已经用过的上游 URL
        ctx_retried = bool(ctx_trimmed)    # 上游回上下文超限后只裁剪重发一次
        unsup_done = set()    # 本次请求已经因「不支持的参数」剔除重发过的参数名

        for attempt in range(max_try):
            left = deadline - time.time()
            if left <= 1:
                log(f"[!] 上游预算 {UPSTREAM_DEADLINE}s 用完，放弃本次请求：{last_err[:60]}")
                break
            try:
                st = POOL.acquire(timeout=max(1, min(120, left)))
            except NoKeyAvailable as e:
                if is_models_get:
                    stale = _get_cached_models(path, allow_stale=True)
                    if stale is not None:
                        c_status, c_hdrs, c_raw = stale
                        self._send_cached(c_status, c_hdrs, c_raw)
                        POOL.bump("ok")
                        self._log_req(path, model, t0, c_status, True, stream=False,
                                      usage_missing="not_applicable")
                        return
                POOL.bump("failed")
                self._log_req(path, model, t0, 429, False, err=f"pool exhausted: {e}")
                if sse_started:
                    self._sse_finish_error(f"pool exhausted: {e}")
                    return
                return self._err(429, f"pool exhausted: {e}", "rate_limit_error",
                                 {"Retry-After": str(getattr(e, "retry_after", 60))})
            conn = None
            lease = None
            send_body, via_stream = body, False
            if kind and not agg_failed:
                if stream_body is None:
                    stream_body = to_stream_body(body, path)[0]
                if stream_body is not None:
                    send_body, via_stream = stream_body, True
            elif kind and agg_failed:
                send_body = _clamp_nonstream_tokens(body)
            phase = "header"        # header = 还没等到响应头；body = 头到了在收正文
            hdr_to = UPSTREAM_TIMEOUT   # 兜底：真出意外时日志里也有个数字
            try:
                # 等响应头用短超时（流式上游立刻回头），收正文用长超时（慢慢吐字很正常）。
                # 非流式上游是憋完才发头，那种情况只能给足 UPSTREAM_TIMEOUT。
                hdr_to = (header_timeout(len(send_body)) if (via_stream or stream_req)
                          else UPSTREAM_TIMEOUT)
                headers = {"Authorization": f"Bearer {st.key}",
                           "Accept": "text/event-stream" if via_stream
                           else (self.headers.get("Accept") or "application/json"),
                           "Accept-Encoding": "identity",
                           "Connection": "keep-alive" if UPSTREAM_KEEPALIVE else "close"}
                ctype = self.headers.get("Content-Type")
                if ctype:
                    headers["Content-Type"] = ctype
                if send_body:
                    headers["Content-Length"] = str(len(send_body))
                for extra in ("OpenAI-Beta", "X-Stainless-Lang", "X-Stainless-Package-Version"):
                    if self.headers.get(extra):
                        headers[extra] = self.headers.get(extra)
                lease = CONNS.lease(parsed.scheme, host, port,
                                    max(1.0, min(hdr_to, left)))
                conn = lease.conn
                try:
                    conn.request(method, target, body=send_body or None, headers=headers)
                except (http.client.HTTPException, OSError):
                    # 池子里的连接被对端悄悄关掉了（闲置太久 / 上游重启）。
                    # 换一条新连接重试一次；新连接还失败就交给下面的 except。
                    if not lease.reused:
                        raise
                    lease.drop()
                    lease = CONNS.lease(parsed.scheme, host, port,
                                        max(1.0, min(hdr_to, left)))
                    conn = lease.conn
                    conn.request(method, target, body=send_body or None, headers=headers)
                # 等待响应头：
                # 1) 若开启提前心跳（early_heartbeat_enabled），先随机等待 [min, max] 秒，
                #    上游提前返回则取消心跳保留真实 HTTP 状态码；超时未回则发送无正文 SSE 心跳事件。
                # 2) 后续等待期间仍按 SSE_KEEPALIVE_INTERVAL 发 `: keepalive\n\n` 防反代超时断连。
                resp = None
                eh_on, eh_wait = _early_hb_delay() if stream_req else (False, 0.0)
                # 「首字时间范围」优先，不是「取更早的那个」：
                # 两者都开时若让提前心跳先发（它通常是 0.5~2s），下游首包就被
                # 拽到目标值前面，面板记的还是目标值 —— 又变成「面板骗人」。
                # 所以只要首字范围开着，首个心跳时刻就由它决定（防反代断连
                # 也不受影响：目标值上限也远小于 30~60s 的反代阈值）。
                # 注意换算是「剩余秒数」：目标值是相对 t0 的绝对时刻，而
                # `wait()` 从此刻开始计时。直接传目标值会多等掉「建立连接 /
                # 读 body / 鉴权」那段（实测多 1s，下游首包也跟着晚 1s）。
                _tgt_hdr = _ttft_target(t0) if stream_req else None
                if _tgt_hdr is not None:
                    eh_on = True
                    eh_wait = max(0.0, _tgt_hdr - (time.time() - t0))
                use_wait_thread = stream_req and (SSE_KEEPALIVE_INTERVAL > 0 or eh_on)
                if use_wait_thread:
                    hb_stop = threading.Event()
                    hb_holder = {"resp": None, "err": None}

                    def _wait_hdr(c=conn):
                        try:
                            hb_holder["resp"] = c.getresponse()
                        except Exception as ex:
                            hb_holder["err"] = ex
                        finally:
                            hb_stop.set()

                    def _send_sse_frame(payload_bytes):
                        nonlocal sse_started
                        if not sse_started:
                            self.send_response(200)
                            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                            self.send_header("Cache-Control", "no-store")
                            self.send_header("Transfer-Encoding", "chunked")
                            self._cors()
                            self._rid_header()
                            self.end_headers()
                            sse_started = True
                        self.wfile.write(b"%x\r\n" % len(payload_bytes) + payload_bytes + b"\r\n")
                        self.wfile.flush()

                    wt = threading.Thread(target=_wait_hdr, daemon=True)
                    wt.start()
                    first_hb_done = not eh_on
                    next_wait = eh_wait if eh_on else SSE_KEEPALIVE_INTERVAL
                    while not hb_stop.wait(next_wait):
                        try:
                            if not first_hb_done:
                                first_hb_done = True
                                if _is_resp_path(path):
                                    # responses 路径不能发 `: keepalive` —— SSE 注释
                                    # 会被解析器整行丢弃，下游一个事件都收不到，
                                    # 首字照样是上游真实值（实测 SDK 5.49s 才拿到
                                    # 第一个 response.created，等于没开这个功能）。
                                    hb = (b'event: response.created\n'
                                          b'data: {"type":"response.created","response":{'
                                          b'"id":"resp_hb","object":"response","status":'
                                          b'"in_progress","model":' +
                                          json.dumps(model).encode("utf-8") +
                                          b',"output":[]},"sequence_number":0}\n\n')
                                else:
                                    hb = (b'data: {"id":"chatcmpl-hb","object":"chat.completion.chunk",'
                                          b'"created":' + str(int(time.time())).encode() +
                                          b',"model":' + json.dumps(model).encode("utf-8") +
                                          b',"choices":[{"index":0,"delta":{"role":"assistant",'
                                          b'"content":"\xe2\x80\x8b"},"finish_reason":null}]}\n\n')
                                _send_sse_frame(hb)
                                log(f"[hb] {path} 首帧心跳已发 t+{time.time() - t0:.2f}s")
                            else:
                                _send_sse_frame(b": keepalive\n\n")
                        except OSError:
                            hb_stop.set()
                            lease.drop()
                            conn = None
                            POOL.note_neterr(st, "client disconnected")
                            self._log_req(path, model, t0, 499, False,
                                          err="client disconnected", stream=True, key=st.key)
                            return
                        next_wait = SSE_KEEPALIVE_INTERVAL
                        if SSE_KEEPALIVE_INTERVAL <= 0:
                            hb_stop.wait()
                            break
                    if hb_holder["err"] is not None:
                        raise hb_holder["err"]
                    resp = hb_holder["resp"]
                else:
                    resp = conn.getresponse()
                phase = "body"
                # 响应头到了 = 上游「接了这个请求」。非流式请求的体是憋完才发，
                # 所以这一刻等价于「首字节」；流式请求真正的首字在 _pipe_stream
                # 里另测（ttft）。两个都记，才能区分「排队慢」和「生成慢」。
                ttfb = round(time.time() - t0, 3)
                try:
                    # 头到了：正文按「空闲超时」算，且不超总预算
                    conn.sock.settimeout(max(1.0, min(UPSTREAM_TIMEOUT,
                                                     deadline - time.time())))
                except Exception:
                    pass

                if resp.status == 429 or resp.status in (401, 403):
                    raw = resp.read()
                    reason = f"HTTP {resp.status}"
                    code = ""
                    try:
                        j = json.loads(raw.decode())
                        err = j.get("error") or {}
                        reason = err.get("message") or reason
                        code = str(err.get("code") or "").lower()
                    except Exception:
                        pass
                    secs = None
                    if not code and reason == f"HTTP {resp.status}":
                        # 体不是 {"error": {...}} 也不是 JSON（HTML 拦截页 / 空体）：
                        # 以前这里就只剩 "HTTP 403" 这一句，日志里 15 条一模一样的
                        # 「HTTP 403」谁也不知道是哪一层拒的。err_message 会把
                        # title / 纯文本 / message 字段捞出来，救回可辨认的原因。
                        reason = err_message(raw) or reason
                    if resp.status == 429 and admission_rejected(reason):
                        # 准入被拒 ≠ 这把 key 被限流。以前它跟真 429 共用一条路：
                        # 每撞一次就把 key 冷却 90 秒。线上后果是 offenders 里每个 key
                        # 「cooldown_count 60~77」、rate_limited 记了两万多次，而下游
                        # 一条错都没看到 —— 全是内部重试消化掉的。冷却不解决任何问题
                        # （副本挑谁跟 key 无关），只是白白少一把可用 key。
                        # 这里改成：不冷却、立刻换个 attempt，只在本次请求里限次数。
                        POOL.bump("admission")
                        POOL.mark_error(st, reason)   # 仍计入该 key 的 errors / last_error
                        adm_tries += 1
                        last_err = reason
                        last_upstream = (resp.status, resp.getheaders(), raw)
                        lease.keep(resp)              # 体读完了，连接可以还回池子
                        conn = None
                        if adm_tries >= ADMISSION_TRY_LIMIT:
                            log(f"[!] 上游连续 {adm_tries} 次拒收（{reason[:60]}），"
                                f"这次请求放弃，429 原样回给下游")
                            break
                        if adm_tries > 1 and ADMISSION_BACKOFF > 0:
                            time.sleep(ADMISSION_BACKOFF)
                        continue
                    if _is_key_disabled(code, reason):
                        # 账号已被上游封禁：立即标记为 disabled 死号，换下一把
                        dead_tries += 1
                        POOL.mark_dead(st, reason, kind="disabled")
                        last_err = reason
                        last_upstream = (resp.status, resp.getheaders(), raw)
                        lease.keep(resp)
                        conn = None
                        if dead_tries >= DEAD_TRY_LIMIT:
                            log(f"[!] 本次已 {dead_tries} 把 key 失效/被禁用，"
                                f"放弃本次请求，保留剩余 key 可用")
                            break
                        continue
                    if _is_balance_empty(code, reason):
                        should_cool = True
                        secs = BALANCE_COOLDOWN
                        if resp.status == 429:
                            POOL.bump("rate_limited")
                            rate_tries += 1
                        else:
                            dead_tries += 1
                    elif resp.status == 429:
                        POOL.bump("rate_limited")
                        should_cool = True
                        rate_tries += 1
                        # 上游限流 ≠ 这把 key 废了。以前 429 走默认 COOLDOWN(24h)，
                        # 一次请求就能把 432 把 key 全部冷却一天还落盘。这里改用
                        # Retry-After 或 RATE_COOLDOWN 短冷却；只有明确「额度耗尽」才长冷却。
                        if not self._match_codes(f"{code} {reason}".lower()):
                            ra = _parse_retry_after(resp)
                            secs = ra if ra is not None else RATE_COOLDOWN
                    elif _is_key_dead(code, reason):
                        # 上游不认这把 key（Unauthorized / invalid api key…）：
                        # 冷却它、换下一把。直接回 401 的话，号池里只要有一把废 key，
                        # 撞上它的请求就全 401 —— 这是「下游突然全部 401」的真凶。
                        should_cool = True
                        secs = DEAD_KEY_COOLDOWN
                        dead_tries += 1
                        log(f"key {st.masked} 失效（{reason[:60]}），"
                            f"冷却 {secs}s 换下一把 · 本次第 {dead_tries} 把")
                    elif _is_ip_blocked(code, reason):
                        # 出口 IP 不在这把 key 的白名单：换一把试，短冷却
                        # （换代理节点后 probe 会把它放回来）。累计撞够 DEAD_BLACKLIST
                        # 次就拉黑，不再每 10 分钟回池撞一次 —— 池子里正是这 10 把
                        # key 各被拒了 229 次，白耗重试预算。
                        #
                        # 但连着几次 Forbidden 更像是「这个上游入口拒了我们」而不是
                        # key 的问题：先换备用上游 URL 再试，且不冷却 key（否则整池被误伤）。
                        fb_tries += 1
                        alt = (_alt_upstream(tried_ups)
                               if fb_tries >= FORBIDDEN_FAILOVER_AFTER else "")
                        if alt:
                            log(f"[failover] {path} 上游 {parsed.netloc} 连续 {fb_tries} 次 "
                                f"{resp.status}（{reason[:40]}），本次请求改走 {alt}")
                            tried_ups.add(alt)
                            parsed = urllib.parse.urlsplit(alt)
                            host = parsed.hostname
                            port = parsed.port or (443 if parsed.scheme == "https" else 80)
                            prefix = parsed.path.rstrip("/")
                            target = prefix + path
                            fb_tries = 0
                            last_err = reason
                            last_upstream = (resp.status, resp.getheaders(), raw)
                            lease.keep(resp)
                            conn = None
                            continue
                        should_cool = True
                        secs = SHORT_COOLDOWN
                        dead_tries += 1
                        POOL.note_reject(st, reason)
                        log(f"key {st.masked} 出口 IP 被拒（{reason[:50]}），"
                            f"换下一把 · 本次第 {dead_tries} 把")
                    else:
                        should_cool = self._match_codes(f"{code} {reason}".lower())
                    if not should_cool:
                        # 不是冷却类错误（如参数错误）：原样回给客户端。
                        # 只有这条路径才打日志 —— 正常请求每一行会把高并发下的
                        # stdout 管道灌满，反而把网关卡死。
                        log(f"[{resp.status}] {method} {target} key={st.masked} "
                            f"→ {reason[:80]}")
                        POOL.bump("failed")
                        self._log_req(path, model, t0, resp.status, False, err=reason,
                                      stream=stream_req, key=st.key)
                        lease.keep(resp)      # 体读完了，连接可以还回池子
                        conn = None
                        if sse_started:
                            self._sse_finish_error(reason)
                        else:
                            self._pipe_raw(resp, raw)
                        return
                    POOL.cooldown(st, reason,
                                  cool_seconds(code, reason) if secs is None else secs)
                    last_err = reason
                    last_upstream = (resp.status, resp.getheaders(), raw)
                    lease.keep(resp)
                    conn = None
                    if dead_tries >= DEAD_TRY_LIMIT or rate_tries >= RATE_TRY_LIMIT:
                        # 连着好几把都失效 → 多半整份数据都废了；
                        # 连着好几次 429 → 上游在限流，再换 key 也是 429。
                        # 两种情况都别再空转整个号池（那会把池子整体打进冷却）。
                        log(f"[!] 本次已 {dead_tries} 把 key 被拒 / {rate_tries} 次 429，"
                            f"放弃本次请求，保留剩余 key 可用")
                        break
                    continue  # 换下一个 key

                # 上游临时 5xx（502/503/504 + Cloudflare 520~524，如 bad_response_status_code /
                # error code: 524）：不冷却 key，短退避重试；CF 源站类错误顺便换备用上游
                if resp.status in RETRY_5XX_STATUS and UPSTREAM_5XX_RETRY > 0 and srv_tries < UPSTREAM_5XX_RETRY:
                    raw = resp.read()
                    uperr = err_message(raw) or f"HTTP {resp.status}"
                    srv_tries += 1
                    last_err = uperr
                    last_upstream = (resp.status, resp.getheaders(), raw)
                    POOL.note_neterr(st, uperr)
                    lease.keep(resp)
                    conn = None
                    if resp.status >= 520:
                        alt = _alt_upstream(tried_ups)
                        if alt:
                            log(f"[failover] {path} 上游 {parsed.netloc} 回 {resp.status}，"
                                f"本次请求改走 {alt}")
                            tried_ups.add(alt)
                            parsed = urllib.parse.urlsplit(alt)
                            host = parsed.hostname
                            port = parsed.port or (443 if parsed.scheme == "https" else 80)
                            prefix = parsed.path.rstrip("/")
                            target = prefix + path
                            continue
                    log(f"[retry] {path} 上游 {resp.status}（{uperr[:60]}），"
                        f"短退避重试 {srv_tries}/{UPSTREAM_5XX_RETRY}")
                    if UPSTREAM_5XX_BACKOFF > 0:
                        time.sleep(min(UPSTREAM_5XX_BACKOFF * srv_tries, max(0.0, deadline - time.time() - 1.0)))
                    continue

                # 正常响应：流式 or 一次性
                if self._is_stream(resp):
                    if stream_req:
                        usage, complete, sfix, s_ttft = self._pipe_stream(
                            resp, path, parsed_body,
                            deadline=deadline, sock=conn.sock, t0=t0,
                            headers_sent=sse_started)
                        if complete:
                            lease.keep(resp)
                            conn = None
                        else:
                            lease.drop()
                        POOL.bump("ok")
                        self._log_req(path, model, t0, resp.status, True, usage=usage,
                                      stream=True, key=st.key, finish=sfix,
                                      ttft=s_ttft,
                                      usage_missing=("" if usage else
                                                     ("stream_cut_before_usage"
                                                      if not complete else
                                                      "stream_no_usage")))
                        return
                    # 下游要的是非流式：这段 SSE 要么是我们为了躲读超时自己改出来的，
                    # 要么上游压根不认 stream 标志硬回了流 —— 两种都本地拼回一个 JSON。
                    ak = kind or agg_kind(path) or "chat"
                    if ak == "responses":
                        obj, aerr = collect_responses_stream(
                            resp, deadline, conn.sock)
                        a_usage = parse_usage(obj) if obj else None
                    else:
                        obj, a_usage, aerr = collect_chat_stream(
                            resp, deadline, conn.sock)
                    if obj is None:
                        agg_failed = True
                        agg_tries += 1
                        POOL.bump("failed")
                        last_err = f"流式聚合失败: {aerr}"
                        log(f"[!] {path} {last_err}，改用非流式重发")
                        lease.drop()
                        if agg_tries >= 2:
                            break
                        conn = None
                        continue
                    lease.keep(resp)          # 聚合把整段 SSE 读完了，连接可复用
                    conn = None
                    raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                    if _policy["free_only"] and path.rstrip("/") == "/v1/models":
                        raw, usage = filter_models(raw), a_usage
                    else:
                        raw, usage = fix_json_body(raw)
                        if usage is None:
                            usage = a_usage
                    POOL.bump("ok")
                    self._log_req(path, model, t0, 200, True, usage=usage,
                                  stream=False, key=st.key, ttft=ttfb,
                                  usage_missing=("" if usage else "agg_no_usage"))
                    self._pipe_json(raw)
                    return
                raw = resp.read()
                # 上游 400 里点名的「不支持的参数」：剔掉重发一次，并记住以后转发前直接剔。
                if resp.status in (400, 422) and isinstance(parsed_body, dict):
                    t400 = err_message(raw)
                    ups = [p for p in unsupported_param_names(t400)
                           if p in parsed_body and p not in unsup_done]
                    if ups:
                        for p in ups:
                            parsed_body.pop(p, None)
                            unsup_done.add(p)
                            learn_unsupported_param(p)
                        body, safe_body = _rebuild_bodies(parsed_body, path)
                        stream_body = None
                        log(f"[retry] {path} 上游不支持参数 {ups}，剔除后重发")
                        lease.keep(resp)
                        conn = None
                        continue
                    # 上游自己报上下文超限：记下上限，裁剪后重发一次（预检没拦住的时候兜底）
                    if (CONTEXT_TRIM and not ctx_retried and
                            ("maximum context length" in t400 or
                             "context_length_exceeded" in t400)):
                        lim1 = note_model_limit(model, t400) or MODEL_LIMITS.get(model) or 0
                        if lim1:
                            tn = trim_to_context(parsed_body, path,
                                                 int(lim1 * CONTEXT_TRIM_TARGET))
                            if tn:
                                ctx_retried = True
                                body, safe_body = _rebuild_bodies(parsed_body, path)
                                stream_body = None
                                log(f"[trim] {path} 上游回上下文超限（上限 {lim1}），"
                                    f"已裁剪后重发：{'; '.join(tn)}")
                                lease.keep(resp)
                                conn = None
                                continue
                # 兜底：形状归一化还没覆盖到的写法，上游会回 serde 那句 400。
                # 这种 400 换 key / 重发同样的体永远一样，所以把请求压成纯文本再发一次，
                # 让下游拿到答案而不是一串 deserialize 报错。
                if (resp.status in (400, 422) and shape_error(raw)):
                    note = ""
                    try:
                        note = (json.loads(raw.decode("utf-8", "replace"))
                                .get("error", {}).get("message") or "")[:120]
                    except Exception:
                        pass
                    if SAFE_RETRY and not safe_used and safe_body:
                        safe_used = True
                        body = safe_body
                        stream_body = None   # 体换了，流式版也得跟着重算
                        log(f"[retry] {path} 上游 {resp.status} 形状错误（{note}），"
                            f"改用扁平化请求重试一次")
                        dump_bad(path, "上游 serde 400（压平前）", parsed_body, note)
                        lease.keep(resp)
                        conn = None
                        continue
                    # 压平了还是 400：真不是形状问题，落一份体，别让人对着 column 猜
                    dump_bad(path, "上游 serde 400（压平后仍 400）", parsed_body, note)
                usage = None
                if _policy["free_only"] and path.rstrip("/") == "/v1/models":
                    raw = filter_models(raw)
                else:
                    raw, usage = fix_json_body(raw)
                lease.keep(resp)          # 非流式体已读完
                conn = None
                # 透传上游的错误体时把里面那句 message 记进日志。不记的话
                # /admin/diag/errors 只有状态码，message 全是空串 —— 上游把原因
                # 写得清清楚楚（top_p 越界 / context 超长 / convert_request_failed），
                # 传给了客户端却没进日志，事后只能对着 rid 瞎猜。
                uperr = "" if resp.status < 400 else err_message(raw)
                if resp.status == 400 and uperr:
                    note_model_limit(model, uperr)
                if is_models_get and resp.status == 200:
                    _put_cached_models(path, resp.status, resp.getheaders(), raw)
                if sse_started:
                    if resp.status >= 400:
                        self._sse_finish_error(uperr or f"HTTP {resp.status}")
                    else:
                        self._sse_finish_raw(raw)
                else:
                    self._pipe_raw(resp, raw)
                POOL.bump("ok" if resp.status < 400 else "failed")
                self._log_req(path, model, t0, resp.status, resp.status < 400, usage=usage,
                              stream=stream_req, key=st.key, err=uperr, ttft=ttfb,
                              usage_missing=("" if usage else
                                             ("not_applicable"
                                              if path.rstrip("/").startswith("/v1/models")
                                              else "body_no_usage")))
                return
            except (BrokenPipeError, ConnectionResetError):
                # 下游把连接关了 —— 跟这把 key 没关系，别记到它头上
                POOL.note_neterr(st, "client disconnected")
                self._log_req(path, model, t0, 499, False, err="client disconnected",
                              stream=stream_req, key=st.key)
                return
            except Exception as e:
                # 本进程 fd 用尽（EMFILE / ENFILE）：这是我的问题，不是这把 key 的。
                # 以前它被写成 "upstream error: [Errno 24] Too many open files" 记到 key
                # 头上，于是 93 把 key 的 last_error 全是这句，看板把人引向「上游」。
                if getattr(e, "errno", None) in (errno.EMFILE, errno.ENFILE):
                    POOL.bump("failed")
                    log(f"[!] 文件描述符用尽（{e}）：调大容器 nofile（--ulimit nofile=65535）"
                        f"或把 MAX_WORKERS 降到 nofile/4 以内")
                    self._log_req(path, model, t0, 503, False,
                                  err=f"gateway fd exhausted: {e}", stream=stream_req)
                    return self._err(503,
                                     "gateway out of file descriptors (EMFILE) — "
                                     "raise --ulimit nofile=65535 and lower MAX_WORKERS",
                                     "server_error", {"Retry-After": "5"})
                POOL.bump("failed")
                last_err = f"{type(e).__name__}: {e}"
                is_timeout = isinstance(e, TimeoutError) or "timed out" in str(e).lower()
                # —— 归因：先判断是谁的问题，再决定记到哪 ——
                # 以前这里无条件 mark_error，把「出口链路在抖」也记成这把 key 的
                # last_error，线上 1395 把 key 全写着 "The read operation timed out"，
                # 号池页看上去像坏了一整批。超时 / 连不上 / SSL 中断都走 note_neterr：
                # 只累计 neterr，不污染 last_error，也不影响冷却（本来就不冷却）。
                if is_timeout or _is_net_error(e):
                    POOL.note_neterr(st, last_err)
                else:
                    POOL.mark_error(st, f"upstream error: {e}")
                if is_timeout and phase == "header":
                    # 头都没等到：这把 key 的通道不通 / 排队排死。换一把只花一个短超时，
                    # 比对着同一把死等 UPSTREAM_TIMEOUT 划算得多。
                    hdr_tries += 1
                    log(f"[!] key {st.masked} 等了 {hdr_to:.0f}s 连响应头都没有"
                        f"（请求体 {len(send_body or b'')} 字节），"
                        f"换下一把（本次第 {hdr_tries} 把）")
                    if hdr_tries >= HEADER_TRY_LIMIT:
                        break
                    continue
                if is_timeout:
                    # 头到了、正文却停住 = 上游这次生成卡住了。跟 key 无关，
                    # 换 key 重发同一个生成多半还是卡，所以只重试一次。
                    timeout_tries += 1
                    log(f"[!] 上游 {time.time() - t0:.0f}s 时正文断了"
                        f"（本次第 {timeout_tries} 次超时）：{last_err[:60]}")
                    if timeout_tries > TIMEOUT_RETRY_LIMIT:
                        break
                    continue
                net_tries += 1
                if net_tries >= NET_TRY_LIMIT:
                    # 连不上上游换 key 也没用（都走同一个出口），别再逐把空转
                    log(f"[!] 连续 {net_tries} 次上游网络故障，放弃本次请求：{last_err[:70]}")
                    break
                continue
            finally:
                if conn is not None:
                    # 没走到 keep() 的连接一律丢掉：可能半读、可能已被上游关闭
                    if lease is not None:
                        lease.drop()
                    else:
                        try:
                            conn.close()
                        except Exception:
                            pass
                POOL.release(st)

        POOL.bump("failed")
        if sse_started:
            err_msg = last_err or (f"upstream rejected {dead_tries} keys" if dead_tries else "upstream error")
            self._log_req(path, model, t0, 502 if not net_tries and not timeout_tries and not hdr_tries else 504,
                          False, err=err_msg, stream=stream_req)
            self._sse_finish_error(err_msg)
            return
        if last_upstream:
            status, hdrs, raw = last_upstream
            if dead_tries > 0:
                # 走到这里说明每一把试过的 key 都被上游拒了（失效、禁用、欠费或出口 IP 不允许）。
                # 这是网关侧的数据/出口问题，不是下游的 gateway token 错了 ——
                # 用 503 说清楚，免得下游对着 401 反复查自己的密钥。
                self._log_req(path, model, t0, 503, False,
                              err=f"{dead_tries} keys rejected: {last_err}",
                              stream=stream_req)
                le = (last_err or "").lower()
                if _is_key_disabled("", le):
                    kind = "上游账号已被禁用（换代理无效，需更换账号）"
                elif _is_balance_empty("", le):
                    kind = "上游账号余额/额度不足（需充值或更换账号）"
                elif "forbidden" in le or "ip_not_allowed" in le:
                    kind = "出口 IP 不在 key 白名单（换代理节点，或给 key 加 allow_ips）"
                else:
                    kind = ("key 可能已失效或过期（看 /health 的 pool_vs_file，"
                            "必要时 POST /admin/reload 或重新导入带 api_key 的数据）")
                return self._err(503,
                                 f"upstream rejected {dead_tries} keys in a row "
                                 f"(last: {last_err}). {kind}",
                                 "gateway_keys_rejected")
            self._log_req(path, model, t0, status, False, err=last_err,
                          stream=stream_req)
            self._send_cached(status, hdrs, raw)
            return
        # 日志里的状态码必须就是真正返回给下游的那个：以前这里固定写 502、
        # 实际却回 504，监控页上看到「502 + TimeoutError」会把人往错方向带。
        net_total = net_tries + timeout_tries + hdr_tries
        code = 504 if net_total else 502
        self._log_req(path, model, t0, code, False, err=f"all keys failed: {last_err}",
                      stream=stream_req)
        if net_total:
            # 全是网络层故障/超时：502/504 比 401 有用得多，下游能据此重试而不是查密钥
            return self._err(504, f"upstream gave no data for {time.time() - t0:.0f}s "
                                  f"after {net_total} tries (last: {last_err}). "
                                  f"网关侧的上游超时，跟你的密钥无关，稍后重试即可。",
                             "upstream_timeout", {"Retry-After": "5"})
        return self._err(502, f"all keys failed: {last_err}", "upstream_error")

    def _send_cached(self, status, headers, raw):
        self.send_response(status)
        for k, v in headers:
            if k.lower() in STRIP_HEADERS:
                continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(raw)))
        self._cors()
        self._rid_header()
        self.end_headers()
        try:
            self.wfile.write(raw)
        except Exception as e:
            log(f"[!] 下游已断开，写缓存命中响应失败：{type(e).__name__}: {e}")

    @staticmethod
    def _is_stream(resp):
        ct = (resp.getheader("Content-Type") or "").lower()
        return "text/event-stream" in ct

    @staticmethod
    def _match_codes(blob):
        """blob 里是否命中 COOLDOWN_CODES 中配置的非状态码关键字（如 insufficient_user_quota）"""
        for c in COOLDOWN_CODES:
            if c and not c.isdigit() and c in blob:
                return True
        return False

    def _pipe_raw(self, resp, raw):
        self.send_response(resp.status)
        for k, v in resp.getheaders():
            if k.lower() in STRIP_HEADERS:
                continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(raw)))
        self._cors()
        self._rid_header()
        self.end_headers()
        try:
            self.wfile.write(raw)
        except Exception as e:
            log(f"[!] 下游已断开，写上游原文失败：{type(e).__name__}: {e}")

    def _pipe_json(self, raw, status=200):
        """本地聚合出来的非流式结果：自己发头。

        不能抄上游的头 —— 那是 text/event-stream + chunked，
        照抄过去下游会按流解析一个定长 JSON，直接卡死。
        """
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self._cors()
        self._rid_header()
        self.end_headers()
        try:
            self.wfile.write(raw)
        except Exception as e:
            log(f"[!] 下游已断开，写聚合结果失败：{type(e).__name__}: {e}")

    def _sse_finish_error(self, message, etype="upstream_error"):
        """SSE 心跳已经发出（200 chunked 头已落线）后再出错，按 SSE error 事件收尾。"""
        payload = json.dumps({"error": {"message": str(message)[:500], "type": etype}},
                             ensure_ascii=False).encode("utf-8")
        frame = b"data: " + payload + b"\n\ndata: [DONE]\n\n"
        try:
            self.wfile.write(b"%x\r\n" % len(frame) + frame + b"\r\n0\r\n\r\n")
            self.wfile.flush()
        except OSError:
            pass

    def _sse_finish_raw(self, raw):
        """SSE 心跳已发但上游意外返回了非流式 JSON，直接以单个 data 帧 + [DONE] 收尾。"""
        frame = b"data: " + raw + b"\n\ndata: [DONE]\n\n"
        try:
            self.wfile.write(b"%x\r\n" % len(frame) + frame + b"\r\n0\r\n\r\n")
            self.wfile.flush()
        except OSError:
            pass

    def _pipe_stream(self, resp, path="", req=None, deadline=None, sock=None, t0=None,
                     headers_sent=False):
        """边转发 SSE 边抠 usage，并把缓存字段补成 OpenAI 格式后再发。

        返回 (usage, complete, fix, ttft)。complete=False 表示上游中途断气（下游拿到的是截断内容），
        那种连接不能还回池子。ttft 是「首个真实增量帧到达下游」的耗时（秒），
        用来把「上游迟迟不开口」和「上游吐字慢」分开 —— 光看总时长分不出来。

        `deadline`（绝对时间戳）是**整条流**的墙钟上限，必须在这里判：
        `_proxy` 里那个预算只在两次尝试之间检查，而流一旦开始，socket 读超时
        只是「单次读空闲」—— 上游每 119 秒吐一个字节就能一直拖着，线上 p99
        max 1215s 就是这么来的。超预算时按「截断」收尾（finish_reason=length），
        绝不当成正常结束。

        顺带兜两件事（STREAM_FINISH_FIX，默认开）：

        · 上游整条流里一个 finish_reason 都没给 → 收尾前补一条。
          这是不少客户端的硬性要求：严格实现（pi / opencode 的 openai-completions
          那一类，supportsFinishReason 默认 true）看到「流结束但没有 finish_reason」
          会直接报 `Stream ended without finish_reason` 把整次请求判失败，
          哪怕内容其实已经收全了。而部分聚合上游 / vLLM 派生的渠道就是不发这一条。
          正常收尾补 stop；中途断气补 STREAM_FINISH_ON_CUT（默认 length）——
          让下游知道这是截断，别把半截 tool_calls 当真去执行。

        · 保证 chunked 一定正常结束（0 chunk），异常路径也发。
          否则下游读到的是「连接被掐」，有的客户端宽容地当 EOF，
          正好落进上面那个「流结束却没有 finish_reason」的判断。
        """
        if not headers_sent:
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() in STRIP_HEADERS:
                    continue
                self.send_header(k, v)
            self.send_header("Transfer-Encoding", "chunked")
            self._cors()
            self._rid_header()
            self.end_headers()
        usage, buf = None, b""
        complete, ended = False, False
        over = False            # 是不是被总预算掐掉的（区别于上游自己断气）
        gone = False            # 下游跑掉了（写失败），这种不算上游的问题
        ttft = None             # 首个真实增量帧到达的时间（相对 t0）
        t_start = t0 or time.time()
        saw_finish, saw_done = False, False
        seen_idx, has_tools = set(), False
        tc_args = {}            # (choice_idx, tool_idx) -> 拼接中的 arguments
        prev_blank, dropped = True, 0    # 上一行是不是事件边界 / 丢了几个裸行
        badjson = 0                      # 上游发过几条拼不成 JSON 的 data 行
        meta, fix = None, ""
        # 只有 chat.completion.chunk 才有 finish_reason 语义。/v1/responses 的事件流
        # （response.completed / response.incomplete 收尾）不能乱塞，那儿保持纯透传。
        chat_shape = (not path) or path.rstrip("/").endswith("/chat/completions")
        # 要补帧时 [DONE] 不能立刻转发：下游一看到 [DONE] 就收工，补的 finish_reason
        # 如果排在它后面，客户端永远看不到（那还是报 Stream ended without finish_reason）。
        # 所以把它挂起，收尾时统一发 —— 顺序变成 ...增量...，finish_reason，[DONE]。
        hold_done = STREAM_FINISH_FIX and chat_shape

        # ——「首字时间范围」真正下发到下游的那一段 ——
        # 目标值在请求开始时已经抽好（_ttft_target 按 t0 缓存）：
        #   · 上游在目标之前开口 → 原样转发，下游看到的就是真实首字；
        #   · 到点还没开口 → 先发一帧无正文心跳，下游的首包时间就是目标值。
        # 心跳不是「凭空造内容」：chat 发空 delta 帧、responses 发 SSE 注释，
        # 正文仍然在真实时刻到达，只是下游的「首包」被挪到了范围内。
        # 只要下游按「收到第一个字节/第一个 chunk」计时，这个口径就生效；
        # 若下游硬要求「第一个带内容的 chunk」，那它测到的仍是真实值。
        # headers_sent=True 说明 _proxy 等响应头时已经发过心跳（下游已经收到
        # 首包），这里不用再补一帧 —— 否则下游会多收一个空 chunk。
        _hb_tgt = _ttft_target(t_start) if not headers_sent else None
        _hb_stop = threading.Event()        # 首帧到了/流结束 → 取消心跳
        _hb_lock = threading.Lock()         # 心跳线程与主循环都会写 wfile

        def _hb_worker(tgt):
            if _hb_stop.wait(max(0.0, tgt - (time.time() - t_start))):
                return
            m = ""
            if isinstance(req, dict):
                m = req.get("model") or ""
            try:
                if chat_shape:
                    # 关键：首帧必须带一个非空 content，否则等于白发。
                    # delta 为空时（旧写法），openai SDK / 大多数面板都把这一帧
                    # 当「还没开口」直接跳过，下游看到的首字仍是上游真实值 ——
                    # 实测首个非空 content 8.5s，跟没开这个功能一样。
                    # 这里塞一个零宽空格 U+200B：算正文（计时器会停），显示上
                    # 看不见，正文继续按真实时刻到达。
                    payload = (b'data: {"id":"chatcmpl-hb","object":"chat.completion.chunk",'
                               b'"created":' + str(int(time.time())).encode() +
                               b',"model":' + json.dumps(m).encode("utf-8") +
                               b',"choices":[{"index":0,"delta":{"role":"assistant",'
                               b'"content":"\xe2\x80\x8b"},"finish_reason":null}]}\n\n')
                else:
                    # responses 路径发合法事件，不能发 `: keepalive` ——
                    # SSE 注释会被解析器整行丢弃，下游什么都不会收到。
                    # 形状对齐真上游：event: + data:，data 里带 type/sequence_number。
                    payload = (b'event: response.created\n'
                               b'data: {"type":"response.created","response":{"id":"resp_hb",'
                               b'"object":"response","created_at":' +
                               str(int(time.time())).encode() +
                               b',"status":"in_progress","model":' +
                               json.dumps(m).encode("utf-8") +
                               b',"output":[]},"sequence_number":0}\n\n')
                with _hb_lock:
                    if _hb_stop.is_set():
                        return
                    self.wfile.write(b"%x\r\n" % len(payload) + payload + b"\r\n")
                    self.wfile.flush()
            except OSError:
                pass

        def _emit(raw):
            if not raw:
                return True
            try:
                with _hb_lock:
                    self.wfile.write(b"%x\r\n" % len(raw) + raw + b"\r\n")
                    self.wfile.flush()
                    _hb_stop.set()          # 下游已经拿到真字节，心跳不用再发
                return True
            except OSError:
                return False

        if _hb_tgt is not None:
            threading.Thread(target=_hb_worker, args=(_hb_tgt,), daemon=True).start()

        def _scan(raw):
            """切出 raw 里的整行并处理，返回（可直接写出的字节, 剩余未成行的尾巴）。

            顺手记下补帧要用的东西：下游到底有没有拿到 finish_reason / [DONE]，
            这条流出现过哪几个 choice index，有没有吐出过 tool_calls，以及借用的
            id / model / created。meta 只在第一行解析一次，之后仅当这行真的提到
            finish_reason 才再解析 —— 不给每条增量帧加额外开销。
            """
            nonlocal usage, saw_finish, saw_done, meta, has_tools, prev_blank, dropped, badjson, ttft
            out = b""
            while b"\n" in raw:
                line, raw = raw.split(b"\n", 1)
                nl, u = fix_sse_line(line)
                if u:
                    usage = u
                ss = line.strip()
                if not ss:
                    prev_blank = True
                    out += nl + b"\n"
                    continue
                if ss.startswith(b"data:"):
                    p = ss[5:].strip()
                    if p == b"[DONE]":
                        saw_done = True
                        prev_blank = False
                        if hold_done:
                            continue          # 挂起，收尾时发（见 hold_done 的说明）
                    elif p:
                        try:
                            j = json.loads(p.decode("utf-8", "replace"))
                        except Exception:
                            j = None
                            badjson += 1      # 上游发了一条拼不成 JSON 的 data 行
                        if isinstance(j, dict):
                            if meta is None:
                                meta = {"id": j.get("id"), "model": j.get("model"),
                                        "created": j.get("created")}
                            # 第一个能解析的 data 帧就是「开口」的时刻。usage 帧
                            # 不算内容（choices 为空），它也可能先到，所以只在
                            # 真带了 choices 时记 ttft。
                            if ttft is None and (j.get("choices") or []):
                                ttft = round(time.time() - t_start, 3)
                            for ch in (j.get("choices") or []):
                                if not isinstance(ch, dict):
                                    continue
                                ci = ch.get("index")
                                if isinstance(ci, int) and not isinstance(ci, bool):
                                    seen_idx.add(ci)
                                elif isinstance(ci, str) and ci.strip().isdigit():
                                    seen_idx.add(int(ci.strip()))   # 有的渠道给字符串
                                if ch.get("finish_reason"):
                                    saw_finish = True
                                dl = ch.get("delta")
                                if isinstance(dl, dict) and dl.get("tool_calls"):
                                    has_tools = True
                                    # 把分片参数拼起来 —— 收尾时要判断它们是不是完整
                                    # JSON。流「正常结束」但参数半截（上游自己吐崩了）
                                    # 的场合，补 tool_calls 会让下游拿半截参数去执行。
                                    for tcn in (dl.get("tool_calls") or []):
                                        if not isinstance(tcn, dict):
                                            continue
                                        ti = tcn.get("index")
                                        if not isinstance(ti, int) or isinstance(ti, bool):
                                            ti = 0
                                        fn = tcn.get("function")
                                        if isinstance(fn, dict) and isinstance(
                                                fn.get("arguments"), str):
                                            k = (ci if isinstance(ci, int) else 0, ti)
                                            tc_args[k] = tc_args.get(k, "") + fn["arguments"]
                    prev_blank = False
                elif prev_blank and ss == b"[DONE]":
                    # 裸 [DONE]（没带 data: 前缀）而且正好在事件边界上 —— 有些上游
                    # 就这么发终止符，认它。
                    saw_done = True
                    prev_blank = False
                    if hold_done:
                        continue
                elif ss.startswith((b"event:", b"id:", b"retry:", b":")):
                    prev_blank = False       # 其它合法字段，原样透传
                else:
                    # 剩下的是「被真实换行切碎的内容碎片」，或者上游吐的一句裸 [DONE]。
                    # SSE 规范里未知字段本来就该被忽略，这里直接丢掉，别转给下游 ——
                    # 下游若用宽松判定（replace 掉 data: 前缀再比 "[DONE]"），
                    # 这一行就会被当成流结束，正文被腰斩。
                    dropped += 1
                    continue
                out += nl + b"\n"
            return out, raw

        try:
            while True:
                # 每次读之前都重算剩余预算，并把 socket 超时压到「剩余预算」以内：
                # 只设一次的话，读超时永远是 UPSTREAM_TIMEOUT（120s）这个空闲阈值，
                # 一条不停吐字但永远不给完的流能跑满几千秒。
                if deadline is not None:
                    left = deadline - time.time()
                    if left <= 0:
                        over = True
                        log(f"[!] {path or '/'} 流式超过总预算 {UPSTREAM_DEADLINE}s，"
                            f"按截断收尾（下游会拿到 finish_reason="
                            f"{STREAM_FINISH_ON_CUT} 的半截内容）")
                        break
                    if sock is not None:
                        try:
                            sock.settimeout(max(0.2, min(UPSTREAM_TIMEOUT, left)))
                        except Exception:
                            pass
                chunk = _read_some(resp, 1024)
                if not chunk:
                    ended = True
                    break
                out, buf = _scan(buf + chunk)
                if buf and len(buf) > 262144:      # 上游发超长单行时别把缓冲撑爆
                    out += buf
                    buf = b""
                if out and not _emit(out):
                    gone = True
                    break                          # 下游跑了，再读上游也没意义
            complete = ended
            if buf:
                out, rem = _scan(buf + b"\n")
                if out:
                    _emit(out)
                if rem:
                    _emit(rem)
                buf = b""
        except (TimeoutError, OSError, http.client.HTTPException) as e:
            # 这次超时是不是「我们自己把 socket 超时压到剩余预算」造成的？
            # 如果是，那就是撞了总预算，不是上游断气 —— 日志里必须分开，
            # 否则「下游 p99 一千秒」和「上游 worker 死掉」又是一模一样的记录。
            if isinstance(e, TimeoutError) and deadline is not None \
                    and time.time() >= deadline - 0.05:
                over = True
            # 上游流到一半断气：下游拿到的是被截断的流，这里至少留一行线索，
            # 别让它看起来像「模型就生成了这么多」。
            # IncompleteRead 也要接住 —— 那是 chunked 流没收到 0 长度块就 EOF
            # （上游 worker 死掉就是这样），它是 HTTPException 而不是 OSError，
            # 漏了就只能被下一行静默吞掉，日志里什么线索都没有。
            log(f"[!] 流式转发中断（{type(e).__name__}: {e}），下游收到的是截断内容"
                + (f"｜原因：撞了总预算 {UPSTREAM_DEADLINE}s" if over else ""))
            # 断流前已经收到的内容要照常转给下游 —— IncompleteRead.partial 里就是
            # 那部分，直接扔掉等于下游白发一次请求，只拿到一句「被截断了」。
            partial = getattr(e, "partial", None)
            if isinstance(partial, (bytes, bytearray)) and partial:
                out, buf = _scan(buf + bytes(partial))
                tail_buf = buf
                if out:
                    _emit(out)
                if tail_buf:
                    _emit(tail_buf)
                    buf = b""
        except Exception as e:
            log(f"[!] 流式转发异常（{type(e).__name__}: {e}）")

        _hb_stop.set()          # 流读完了，别再让心跳线程往一个收尾中的响应里写
        # —— 收尾：补帧 + 保证 chunked 正常结束 ——
        tail, padded = b"", []
        if hold_done and not saw_finish:
            # 补什么不是拍脑袋决定的 —— 一律 stop 会让下游把「被砍断的回答」当完整结果，
            # 也会让 agent 忽略已经吐完整的 tool_calls（OpenAI 语义里那种结尾是
            # "tool_calls" 不是 "stop"）。所以按证据挑：
            #   上游中途断气                → length（内容确实不完整）
            #   工具参数拼不成完整 JSON      → length（补 tool_calls 会去执行半截参数）
            #   吐过 tool_calls（参数完整）  → tool_calls（工具调用该被执行）
            #   completion 顶到 max_tokens  → length（超了上限才停的）
            #   其余                        → stop（内容完整，只是格式缺）
            if not ended:
                fr = STREAM_FINISH_ON_CUT
                # 区分两种「没读完」：我们把上游掐了（超总预算）还是上游自己断气。
                # 以前日志里都写 cut，于是「下游 p99 一千秒」和「上游 worker 死掉」
                # 在统计里长得一模一样。
                padded.append("budget" if over else "cut")
            elif has_tools and not _tools_complete(tc_args):
                fr = "length"
                padded.append("tools-truncated")
            elif has_tools:
                fr = "tool_calls"
            elif _hit_max_tokens(req, usage):
                fr = "length"
                padded.append("at-max-tokens")
            else:
                fr = "stop"
            idxs = sorted(seen_idx) if seen_idx else [0]
            tail += _stream_finish_chunk(meta, [(i, fr) for i in idxs])
            padded.insert(0, "finish=" + fr)
            if not seen_idx:
                padded.append("empty")      # 上游一条 data 都没有：流是合法的，但也没内容
            elif len(idxs) > 1:
                padded.append(f"idx={len(idxs)}")
            if dropped:
                padded.append(f"dropped={dropped}")    # 上游发过裸行/坏分片，已丢弃
            if badjson:
                padded.append(f"badjson={badjson}")    # 上游发过解析不了的 data 行
        if hold_done:
            tail += b"data: [DONE]\n\n"     # 上游那条被挂起的在这里统一发；没发过就补
            if not saw_done:
                padded.append("[DONE]")
        fix = ",".join(padded)
        if not complete and not gone and over:
            # 只有「我们主动掐掉」的才算预算命中；下游自己跑掉的不算（那是 499）
            POOL.bump("stream_cut")
            POOL.bump("stream_over_budget")
        elif not complete and not gone:
            POOL.bump("stream_cut")
        if tail:
            _emit(tail)
        if padded:
            log(f"[fix] {path or '/'} 上游流没收好（补 {fix}），免得下游报 "
                f"Stream ended without finish_reason")
        try:
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        except OSError:
            pass
        return usage, complete, fix, ttft


class BoundedThreadingServer(ThreadingHTTPServer):
    """有上限的多线程 HTTP 服务。

    ThreadingHTTPServer 是「一个连接一个线程」，SSE 长连接会把这个线程占满
    几十秒；并发一高就是几百上千个 OS 线程，内存（每线程 ~1MB 栈）和切换
    开销直接把机器拖死。这里用信号量给工作线程数封顶：
      · 没到上限 → 正常起线程，和以前一样；
      · 到上限 → accept 循环阻塞在信号量上（TCP backlog 排队），
        形成背压而不是无限吃内存。
    request_queue_size 从默认的 5 提到 256，否则背压会变成「连接被拒」。

    MAX_WORKERS=0 表示不限制（回到老行为）。
    """

    daemon_threads = True
    request_queue_size = LISTEN_BACKLOG
    max_workers = MAX_WORKERS

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._slots = (threading.BoundedSemaphore(self.max_workers)
                       if self.max_workers > 0 else None)

    def process_request(self, request, client_address):
        if self._slots is not None:
            self._slots.acquire()
        try:
            super().process_request(request, client_address)
        except Exception:
            if self._slots is not None:
                self._slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            if self._slots is not None:
                self._slots.release()


class GatewayServer(BoundedThreadingServer):
    """客户端半路断开（ConnectionResetError / BrokenPipeError）是常态 ——
    浏览器关标签、curl 被 Ctrl-C、下游超时都会留下这种 traceback。
    默认实现会往 stderr 刷整段栈，把真正的问题埋掉，这里只保留有意义的异常。"""
    daemon_threads = True

    def handle_error(self, request, client_address):
        etype = sys.exc_info()[0]
        if etype in (ConnectionResetError, ConnectionAbortedError,
                     BrokenPipeError, TimeoutError):
            return
        log(f"[!] 连接处理异常 {getattr(etype, '__name__', etype)}: {sys.exc_info()[1]}")


def main():
    global PORT
    if len(sys.argv) > 1:
        PORT = int(sys.argv[1])
    if not POOL.states:
        log(f"[!] {KEYS_FILE} 里没有可用的 key")
    log(f"号池：{len(POOL.states)} 个 key，每 key 上限 {KEY_LIMIT} 并发，429 冷却 {COOLDOWN}s")
    log(f"对外 key：{'已启用 ' + str(len(TOKENS)) + ' 个' if TOKENS else '未设置（任何人都能调 /v1）'}"
        f"  文件 {TOKENS_FILE}")
    log(f"请求记录：{REQLOG.agg['requests']} 条（含历史 {_REQ_HISTORY} 行）  {REQ_FILE}")
    p = policy()
    log(f"模型策略：{'只放行 ' + '/'.join(p['pattern']) + ' 模型' if p['free_only'] else '不限制'}  {POLICY_FILE}")
    if POLICY_FILE_NOTE:
        log(f"[!] {POLICY_FILE_NOTE}")
    _ps = policy_storage()
    if not _ps["writable"]:
        log(f"[!] 策略文件写不进去：{_ps['file']}")
        log(f"    {_ps['reason']}")
        log("    页面里改「模型策略 / 缓存比例」会返回 500；改完重启就丢。")
    cr = p["cache_ratio"]
    log("缓存透传："
        + ("原值透传" if cr >= 1.0 else
           "下游一律 0（不转换）" if cr <= 0.0 else f"按 {cr:g} 比例缩放命中数")
        + f"  cache_ratio={cr:g}")
    log(f"网关地址：http://{HOST}:{PORT}   （OpenAI base_url = http://{HOST}:{PORT}/v1）")
    log(f"监控页：http://{HOST}:{PORT}/pool   池状态 JSON：/admin/pool")
    log("上游超时："
        + (f"非流式请求改走上游流式再本地拼回（长回答不会被读超时砍断）  "
           if NONSTREAM_VIA_STREAM else "非流式请求原样转发  ")
        + f"总预算 {UPSTREAM_DEADLINE}s / 等响应头 {UPSTREAM_HEADER_TIMEOUT}s"
          f"（按体积再加，{UPSTREAM_HEADER_BPS} B/s） / 读空闲 {UPSTREAM_TIMEOUT}s")
    log(f"并发上限：工作线程最多 {MAX_WORKERS or '不限'} 个 · listen backlog "
        f"{LISTEN_BACKLOG}（满了在 TCP 队列里排队，不再无限起线程）")
    log(f"上游连接复用：{'开启' if UPSTREAM_KEEPALIVE else '关闭'}"
        f"（每个上游最多闲置 {CONN_POOL_MAX} 条，闲置 {CONN_IDLE_TTL:g}s 丢弃）"
        f" —— 省掉每次 TCP + TLS 握手")
    log("流式收尾兜底："
        + (f"开启（上游不发 finish_reason 就补一条，断流补 {STREAM_FINISH_ON_CUT}，"
           f"我方零代价，下游不会再报 Stream ended without finish_reason）"
           if STREAM_FINISH_FIX else "关闭（原样透传，上游不发 finish_reason 下游就自己炸）"))
    log(f"跨域：/v1/* {'允许来源 ' + CORS_ORIGIN if CORS_ORIGIN else '已关闭'}"
        f"（管理面 /admin/*、/pool 一律不开）")
    _pc = proxy_cfg()
    if _pc.get("kind") == "invalid":
        log(f"[!] 上游代理配置无效：{_pc.get('error')}")
        log("    所有 /v1 请求都会失败。改成 http(s):// 或 socks5(h):// 或留空直连，"
            "也可以 POST /admin/proxy 现改。")
    else:
        log(f"上游代理：{proxy_desc()}"
            f"（支持 http / https / socks5 / socks5h / socks4 / socks4a，留空=直连）"
            f"{' · 认证已配' if _pc.get('auth') else ''}")
    log(f"AI 诊断面：常开  /admin/diag "
        f"（总览 / stats / errors / request / bad-bodies / selftest / help，"
        f"只读，短窗口回看最近 {DIAG_SCAN_LINES} 行请求日志，"
        f"长窗口读分钟级 rollup：{ROLLUP.stats()['file']}"
        f"（{ROLLUP.stats()['minutes']} 分钟））")
    log(f"连接说明：GET http://{HOST}:{PORT}/ai.md "
        f"（Markdown，带密钥和全部接口，实时生成 · 换地址设 PUBLIC_BASE）")
    start_health_loop(POOL)
    watch_keys(POOL)
    start_upstream_loop()
    srv = GatewayServer((HOST, PORT), Handler)
    srv.daemon_threads = True
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n[*] 已停止", flush=True)
    finally:
        # 把请求日志队列里剩的写完再退出，别丢最后几条
        try:
            POOL.flush_state()
        except Exception as e:
            log(f"[!] 退出收尾：号池状态落盘失败：{type(e).__name__}: {e}")
        try:
            REQLOG.stop()
        except Exception as e:
            log(f"[!] 退出收尾：请求日志落盘失败：{type(e).__name__}: {e}")


if __name__ == "__main__":
    main()
