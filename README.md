# TokenRouter 工具箱（注册机 + 号池网关，单端口）

```
app.py                    统一入口：一个端口同时提供注册机 UI 和 OpenAI 接口
start_app.cmd             双击启动（端口 8090）

tokenrouter_register.py   注册核心：临时邮箱 + go-captcha 滑动 + cap.js PoW/指纹 + emailRegister
mailapi.py                临时邮箱多后端（mailnesia / tempmail.plus / temp-mail.org / guerrillamail），含域名拉黑记忆
tr_login.py               密码登录换 ck（builderLogin + deviceId 受信后免验证码）
accounts.py               账号存储 + ck 复用 + 自动续 key
tr_rotate.py              出口 IP 轮换：切 Clash 节点躲 IP 限流 + 限流记账
clash_pipe.py             通过 mihomo 命名管道操作代理组（不走 TCP 端口）
webui/
  server.py               注册任务队列 / REST API / 自动换 IP 重试 / 续期线程 / 统计账本
  index.html              注册 UI（四个 tab：注册 / 账号统计 / 已生成密钥 / OpenAI 接口）
gateway/
  server.py               号池：OpenAI 协议透传 + 每 key 10 并发 + 429 冷却 24h + 健康体检
  mock_upstream.py        自测用假上游
  test_gateway.py         并发/冷却自测
  README.md               网关细节说明
fix_keys.py               批量修 key 的「有效期 + IP 白名单」
migrate_30d.py            把池内所有 key 一次性迁到「30 天 + 全放行」并补 ck
salvage_key.py            补救：账号已注册但 key 没拿到，登录后补建
probe_register.py         单步诊断注册链路（打印原始响应）
probe_throttle.py         判定限流维度（IP 级 vs 验证码级）
probe_ck.py               探测 ck 的真实寿命与鉴权组合
probe_login.py            诊断单个账号的密码/验证码登录返回
clash_scan_more.py        扫描全部节点，找出互不相同的出口 /24
test_resume.py            断点续跑 / 停止 的单元测试（打桩，不联网）
test_rotate_resume.py     伪造限流，验证「换 IP 只续跑、不重头来」
egress_map.json           扫描结果：网段 → 可用节点
keys.json                 号池 key、账号、ck
stats.json                注册/续期统计账本
ip_state.json             各出口网段的限流记账
```

## 启动

```bat
start_app.cmd
:: 或
set PROXY=http://127.0.0.1:7897
python app.py 8090
```

| 路径 | 用途 |
|---|---|
| `http://127.0.0.1:8090/` | 注册机 UI（四个 tab） |
| `http://127.0.0.1:8090/v1` | OpenAI 接口（base_url） |
| `http://127.0.0.1:8090/pool` | 号池监控页 |
| `http://127.0.0.1:8090/api/keys` | 已生成 key 列表 |
| `http://127.0.0.1:8090/api/stats` | 账号统计（成功/失败总数、失败环节、最近尝试） |
| `http://127.0.0.1:8090/api/openai` | OpenAI 接口信息（base_url、号池、模型数、每 key 状态） |
| `http://127.0.0.1:8090/api/accounts` | 账号、剩余天数、ck 状态、续期策略 |
| `http://127.0.0.1:8090/api/ip` | 当前出口 IP / 节点 / 限流记账 |

管理接口（POST）：`/api/renew`（立即续期）、`/api/capture-ck`（补存 ck）、
`/api/stop`（停止任务，body 支持 `{"id":…}` / `{"batch":…}` / `{"all":true}`）、
`/admin/reload`（热加载 keys.json）、`/admin/cooldown {"seconds":0}`（清冷却）。

注册机和号池共用一个端口，按路径分流：`/v1/*`、`/pool`、`/admin/*`、`/health` 归号池，其余归注册机。

## Linux / Docker 部署

代码只用 Python 标准库，加注册流程要的两个包（`numpy`、`Pillow`）和一个 `node` 可执行文件。

### 一条命令起

```bash
mkdir -p data
docker compose up -d --build
docker compose logs -f
```

打开 `http://<服务端IP>:8090/`。数据全在 `./data`：

```
data/
├── keys.json                 账号 + 密钥 + ck
├── stats.json                注册/续期账本
├── tokenrouter_key.json      最近一把 key
├── ip_state.json             被封网段记账
├── egress_map.json           节点 → 出口网段
├── auth.json                 网页登录密码（PBKDF2 哈希）
└── gateway/
    ├── gateway_tokens.json   对外 key
    ├── policy.json           模型白名单 + 缓存透传比例
    ├── requests.jsonl        请求记录
    └── pool_state.json       冷却状态
```

删容器不丢数据；换机器把整个 `data/` 复制过去就行（或页面上的「导出全部」）。

### 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `PORT` | `8090` | 单端口，UI 和 `/v1` 共用 |
| `HOST` | `0.0.0.0`（镜像内） | 容器里必须 0.0.0.0，否则宿主映射不进 |
| `DATA_DIR` | `/data` | 数据目录，挂卷到这里 |
| `PROXY` | 空 | 上游代理。留空直连。支持 `http://` `https://` `socks5://` `socks5h://` `socks4://` `socks4a://`，认证写进 URL（`socks5://user:pass@host:1080`）。详见下面「上游代理」一节 |
| `KEY_LIMIT` | `10` | 每个 key 的并发上限 |
| `COOLDOWN` | `86400` | 额度耗尽 / 被上游判定失效之外的长冷却秒数 |
| `RATE_COOLDOWN` | `90` | **429 的冷却秒数**。上游限流是出口 IP 打得猛，不是 key 废了，所以只用短冷却 |
| `RATE_TRY_LIMIT` | `20` | 一次请求最多撞几次 429 就放弃，别逐把换 key 把号池打穿 |
| `DEAD_KEY_COOLDOWN` | `21600` | 上游说 key 失效（Unauthorized / invalid api key）时的冷却 |
| `DEAD_TRY_LIMIT` | `6` | 一次请求最多撞几把失效 key 就放弃 |
| `SHORT_COOLDOWN` | `600` | 出口 IP 被拒（Forbidden / ip_not_allowed）的短冷却 |
| `UPSTREAM_TIMEOUT` | `120` | 上游 socket 超时（连接 + 每次 recv 的空闲上限） |
| `UPSTREAM_HEADER_TIMEOUT` | `25` | **等响应头的单独超时**。流式上游是立刻回头再慢慢吐字，所以 N 秒还没头 = 这把 key 的通道不通，换一把比干等划算 |
| `UPSTREAM_HEADER_BPS` | `10000` | 等头超时按请求体积再加 `体积 / BPS` 秒。上游的 prefill 在发响应头之前做，实测 262KB 体等头 17s、624KB 49s、1MB 58s —— 不按体积放宽，大提示词会被当成「通道不通」 |
| `UPSTREAM_DEADLINE` | `240` | **单个下游请求的总墙钟预算**。超了直接 `504`，不再逐把 key 空转 |
| `HEADER_TRY_LIMIT` | `4` | 一次请求最多换几把 key 等响应头（`25s × 4 ≈ 100s`，还在预算内） |
| `TIMEOUT_RETRY_LIMIT` | `1` | 头到了但正文停住时最多再试几次。这类超时跟 key 无关，换 key 也救不回来 |
| `NONSTREAM_VIA_STREAM` | `1` | 非流式请求改走上游流式 + 本地拼回。**这是长回答不被砍断的关键**，见下文；`0` = 原样转发 |
| `NET_TRY_LIMIT` | `3` | 网络层失败几次后放弃（换 key 没用，都走同一个出口） |
| `MAX_WORKERS` | `512` | **同时在线的工作线程上限**。SSE 长连接会一直占着线程，不封顶的话几百并发就是几百个 OS 线程；满了在 TCP 队列排队（背压），不是直接拒连。`0` = 不限 |
| `LISTEN_BACKLOG` | `256` | TCP accept 队列长度。默认 5 太小，背压时会变成「连接被拒」 |
| `UPSTREAM_KEEPALIVE` | `1` | **上游连接复用**。实测上游 SSE 发完 `[DONE]` 后不关连接，复用能省掉每次 TCP + TLS（走代理还要 CONNECT 隧道）握手，实测 `/v1/models` 从 2.04s 降到 1.11s。`0` = 每请求新建连接 |
| `CONN_POOL_MAX` | `128` | 每个上游地址最多闲置几条连接 |
| `CONN_IDLE_TTL` | `60` | 闲置超过多少秒的连接丢弃 |
| `CORS_ORIGIN` | `*` | `/v1/*` 的跨域来源。浏览器里的 NextChat / OpenWebUI 直连要靠它；**管理面 `/admin/*`、`/pool` 永远不开跨域**。设空字符串 = 完全关闭 |
| `HEALTH_INTERVAL` | `600` | 体检一轮的间隔 |
| `PROBE_BATCH` | `0` | 每轮最多探多少把 key，`0` = 全探 |
| `PROBE_GAP` | `0.15` | 两次 probe 之间歇多久，别跟真实请求抢上游 |
| `HEALTH_WARMUP` | `60` | 启动后先等多久再开始体检 |
| `ADMIN_TOKEN` | 空 | `/admin/*` 的管理口令（见下方「管理接口别裸奔」） |
| `RENEW_BEFORE` / `RENEW_DAYS` | `6` / `30` | ck 只有 7 天，所以 6 天换一把 30 天的新 key |
| `CLASH_API` | 空 | mihomo 控制端口；不设就不做换 IP |
| `CLASH_SECRET` | `set-your-secret` | mihomo 的 secret |
| `CACHE_RATIO` | 空（按 `1`） | 默认的缓存下发比例 `0~1`（下游 = 上游真实命中 × 比例）；留空用 `policy.json` 里的值。每条对外 key 可单独覆盖 |
| `CACHE_MODE` | — | **已废弃**：口径固定「按上游命中缩放」，传了也不生效 |
| `BLOCK_PATHS` | `embeddings,images,audio,moderations,files,fine_tuning,batches` | 上游没有的能力直接回 400，不打上游（以前是打过去换一个 `500 convert_request_failed`）。置空 = 关闭 |
| `CONTEXT_PRECHECK` | `1` | 转发前粗估 prompt，超模型上限直接 400。上限从上游那句 `maximum context length is N tokens` 学来，存 `model_limits.json`；`0` = 关闭 |
| `DEAD_BLACKLIST` | `3` | 同一把 key 因出口 IP 被上游 403 累计次数达到它就拉黑，不再回池空转；`0` = 不拉黑 |
| `EFFORT_FIX` | `1` | 转发前把三处 `reasoning_effort` / `reasoning.effort` 投到上游认的取值；`0` = 原样透传 |
| `SHAPE_FIX` | `1` | 把 `content` 块、`/v1/responses` 的 `input` 条目、`role` 捏成上游认的形状；`0` = 原样透传 |
| `SAFE_RETRY` | `1` | 万一还是撞上 serde 形状 400，压成纯文本最小请求重发一次（会打 `[retry]` 日志）；`0` = 不兜底 |
| `STREAM_FINISH_FIX` | `1` | 上游整条流不发 `finish_reason` 就替它补一条，免得下游报 `Stream ended without finish_reason`；`0` = 纯透传，见「流式收尾」 |
| `STREAM_FINISH_ON_CUT` | `length` | 上游中途断气时补什么：`length`（这轮不完整）/ `stop`（装成正常结束） |
| `AUTO_RELOAD_INTERVAL` | `15` | 每几秒检查一次 `keys.json`，变了就热加载号池；`<=0` 关闭 |

改 `docker-compose.yml` 的 `environment`，或者在旁边放一个 `.env`。

### 数据目录权限（接口 502 / 保存失败的常见原因）

容器里的应用跑在 uid **10001**（用户 `tr`）下，而宿主机上的 `./data` 如果是由 root
创建的，写不进去。表现是**设密码、注册存 key、存统计、保存缓存比例全部失败**；早期版本
因为异常没兜住会直接断连接，反代看到「后端没响应就断开」就回 **502 Bad Gateway**。

镜像里的 `docker-entrypoint.sh` 已经处理了这件事：以 root 启动 → 检测 `/data` **和
`/data/gateway`** 对 `tr` 是否可写 → 不可写就 `chown -R tr:tr` → 再 `setpriv` 降权到
`tr` 运行（进程本身不是 root）。

> 为什么两个目录都要查：`-v ./data:/data` 会把镜像里 `chown` 过的 `/data` **整个盖掉**。
> 宿主机上很可能 `/data` 可写、`/data/gateway` 却是 `root:root 755`。只检查顶层目录时
> 检查通过、chown 被跳过，结果 `policy.json` / `gateway_tokens.json` / `requests.jsonl`
> 全都写不进去 —— 这就是「保存缓存比例报 Permission denied」的真凶。

老镜像或手动起的容器，在宿主机上执行一次即可：

```bash
sudo chown -R 10001:10001 ./data
docker compose restart
```

判断当前是否正常：

```bash
curl -s http://127.0.0.1:8090/health | jq '{policy_file, policy_writable, policy_dir, policy_dir_writable, uid}'
# policy_writable 和 policy_dir_writable 都要是 true
```

保存失败时的 500 长这样，`error` 里直接带修法：

```json
{"ok": false,
 "error": "写 /data/gateway/policy.json 失败：PermissionError: [Errno 13] Permission denied: '/data/gateway/policy.json.7.124106053781184.tmp'；目录属主 0:0 权限 0o755，当前进程 uid=10001 gid=10001。容器里跑的是 uid 10001，宿主机执行 `sudo chown -R 10001:10001 ./data`（或 `docker compose exec -u root tokenrouter chown -R tr:tr /data`）后重试（本次改动已在本进程生效，重启后会丢）",
 "policy_file": "/data/gateway/policy.json", "policy": {"cache_ratio": 0.1, "cache_mode": "scale"}}
```

页面「模型策略」卡片也会把目录和那句 `chown` 直接显示出来，不用去翻日志。

#### 兜底：`gateway/` 不可写时自动换个落点

如果 `<DATA_DIR>/gateway` 目录不可写（只读挂载、属主改不了），网关会**自动退到
`<DATA_DIR>/policy.json`**，并在启动日志和 `/health.policy_file_note` 里说明：

```
[!] /data/gateway 不可写，策略改存 /data/policy.json（已把原位置的配置复制过来）
```

如果原位置已经有一份 `policy.json`，会**先把内容复制过去**再切换——已经配好的比例不会丢。
始终只有一个生效文件，不会出现「页面显示的」和「实际生效的」是两份的情况。

这样即使权限暂时修不了，比例也能存下来，重启不回默认值。想强制指定落点就设
`POLICY_FILE`，设了就不做任何兜底。

在 WSL 里按真实权限复现过三种情况（`/tmp` 下临时目录 + `mount -o ro,bind`，跑完清理）：

| 场景 | 结果 |
|---|---|
| `/data` 可写、`/data/gateway` 是 `root:root 755` | 旧脚本只查顶层 → 跳过 chown → 写失败（你遇到的）；新脚本查出 `gateway/` 单独 chown，写成功 |
| `gateway/` 只读挂载 | chown 失败，打印修法；应用退到 `/data/policy.json`，保存 0.1 成功，重启后仍是 0.1 |
| `gateway/` 只读且里面已有 `policy.json`（0.33/scale） | 读到 0.33，复制到 `/data/policy.json`，改成 0.1/rate 保存，重启后仍是 0.1/rate |

现在所有未捕获异常都会变成**可读的 500 JSON**（带异常类型和路径），不再是静默断连接：

```json
{"ok": false, "error": "PermissionError: ... —— 数据目录写不了。检查 /data 的挂载和权限（容器内 uid 10001 要有写权限）", "path": "/api/password"}
```

### 「每次重建容器，数据就没了」怎么查

代码侧不会自己删任何东西：`keys.json`、`policy.json`、`gateway_tokens.json`、
`requests.jsonl`、`pool_state.json` 全在 `DATA_DIR`（容器里是 `/data`）下，只追加/原子替换。
**重建容器丢数据只有一个原因：`/data` 没挂出来，数据在容器的可写层里，`docker rm` 一次就归零。**

现在这件事是可自证的，两个口子都会直接告诉你是哪一种：

```bash
# 1) 一条命令：是不是落在挂载卷上
curl -s -H "Authorization: Bearer <ADMIN_TOKEN>" http://127.0.0.1:8090/admin/diag | jq '.resources.persist'
```

```json
// 挂出来了（正常）
{"data_dir": "/data", "mount_point": "/data", "device": 271, "root_device": 264,
 "persistent": true, "reason": ""}

// 没挂出来（重建容器必然丢）
{"data_dir": "/data", "mount_point": "/", "device": 264, "root_device": 264,
 "persistent": false,
 "reason": "/data 落在容器可写层（挂载点 /，device=264 与 / 相同）—— docker rm / 重建容器时这里的数据会一起消失"}
```

2. 同一个结论也会进 `/admin/diag` 的 `problems`（`code=data_ephemeral`，level=error）和
   `/admin/diag/selftest` 的 `persist` 一项，容器一起来就能看见，不用等哪天丢数据才发现。

修法（任选其一，都是把 `/data` 变成真卷）：

```bash
# compose（本仓库默认就这么写，注意在 docker-compose.yml 所在目录执行）
docker compose up -d --build

# 裸 docker run：别漏 -v
docker run -d --name tokenrouter -p 8090:8090 -v $PWD/data:/data tokenrouter:latest
```

> 用 `docker compose` 还丢：先确认你在**同一个目录**执行的（`./data` 是相对 compose 文件的），
> 再 `docker inspect tokenrouter | jq '.[].Mounts'` 看 `/data` 那一条的 `Source` 是不是你以为的路径。
> 数据卷里已经有 `keys.json` 时，`docker compose up` 不会覆盖它 —— 覆盖只会发生在你新挂了一个空目录进去。

### 请求日志会按小时轮转

`requests.jsonl` 到整点就改名成 `requests-YYYYMMDD-HH.jsonl`，新文件从空开始写。
`/admin/diag/stats` 和 `/admin/diag/errors` 会把「活动文件 + 已轮转文件」按时间倒序拼起来读
（上限仍是 `DIAG_SCAN_LINES` 行，默认 20000）。以前只有一个文件 + 20000 行上限，
`window=24h` 永远停在 20000 行 —— 现在窗口多长就能覆盖多长。

### fd 上限与并发（EMFILE 是「一批 key 突然全是 Too many open files」的真凶）

线上出现过：93 把 key 的 `last_error` 一起变成 `[Errno 24] Too many open files`。
那不是上游的问题 —— 是本进程 fd 用尽，而我们当时根本没显示 fd 数，只能靠猜。
每个在飞请求占 2 个 fd（下游 socket + 上游 socket），所以：

* 容器 `nofile` 要远大于 `2 × MAX_WORKERS`（compose 里已经给到 65535）；
* `MAX_WORKERS` 建议不超过 `nofile / 4`；
* 现在 EMFILE **不再记到某把 key 头上**，也不再冷却它，而是直接回
  `503 gateway out of file descriptors` 并在日志里说清修法。

看用量：

```bash
curl -s -H "Authorization: Bearer <ADMIN_TOKEN>" http://127.0.0.1:8090/admin/diag \
  | jq '.resources.fd'      # {"used":192,"soft_limit":65535,"hard_limit":65535,"pct":0.3,"source":"/proc/self/fd"}
```

`pct >= 80` 进 `problems`（`code=fd_pressure`），`/admin/diag/selftest` 的 `fds` 一项也会变红。
没有 `/proc` 的开发机上 `used` 是 `null`（装 `psutil` 才读得到），不会被编造成 0。

### 死号拉黑（出口 IP 被上游 403 的 key）

同一把 key 被上游以 `Forbidden / ip_not_allowed` 拒签累计 `DEAD_BLACKLIST`（默认 3）次，
就标记成 `dead`：不再进可用集、不再每 10 分钟回池撞一次、`/pool` 页面显示「已拉黑」。
线上那 10 把 key 各自被拒了 229 次，就是这一条没做。

换代理节点后放回：

```bash
# 全部放回
curl -s -X POST -H "Authorization: Bearer <ADMIN_TOKEN>" -d '{"all":true,"revive":true}' \
  http://127.0.0.1:8090/admin/cooldown
# 只放一把
curl -s -X POST -H "Authorization: Bearer <ADMIN_TOKEN>" \
  -d '{"key":"sk-XXXX…xxxx","revive":true}' http://127.0.0.1:8090/admin/cooldown
```

健康体检（`HEALTH_INTERVAL`）探到某把 key 能通时，也会自动解除拉黑 —— 代理换对了不用手动放。

### 订阅 + 自动选优（推荐：让 mihomo 挑最优质节点）

`mihomo/config.template.yaml` 用的是**内核自带**的订阅能力（`proxy-providers`），
不需要 subconverter 之类的外挂：

```bash
cp .env.example .env
# 填 SUBSCRIPTION=https://.../client/subscribe?token=xxx&flag=clash
docker compose --profile proxy up -d --build
```

它做了两层代理组：

| 组 | 类型 | 作用 |
|---|---|---|
| `优质节点` | `url-test` | 每 5 分钟测一次延迟，**永远走最快的那台**，节点挂了自动剔除 |
| `PROXY` | `select` | 真正被规则命中的组，默认选中「优质节点」 |

所以上游质量由 mihomo 自己保证，应用侧只把 `PROXY=http://mihomo:7890` 指过去就行，
不用在应用里挑节点。

订阅相关的环境变量：

```env
SUBSCRIPTION=https://.../client/subscribe?token=xxx&flag=clash
BEST_GROUP=优质节点      # url-test 组名
SUB_INTERVAL=3600        # 多久重新拉订阅（秒）
CLASH_SECRET=set-your-secret
```

两个坑，已经处理掉了：

- **订阅链接里有 `&`**，用 `sed` 替换会被当分隔符 → `mihomo/entrypoint.sh` 用 `awk`
  做纯字符串替换。
- **`GEOIP` 规则要下 `country.mmdb`**，下不到整个配置校验就失败 → 模板里不带 GEOIP，
  并关掉 `geo-auto-update`。想国内直连自己加 `- GEOIP,CN,DIRECT`，代价是启动依赖网络。

配置用真实内核校验过（`verge-mihomo -t -f`，v1.19.34）：
`configuration file ... test is successful`。

### 上游代理支持哪些协议

`PROXY` 除了 HTTP 代理，也能直接填 SOCKS。三种入口都能改，改完立刻生效：

1. 环境变量 `PROXY`（优先级最高，设了就不读文件）；
2. 网页「OpenAI 接口 → 上游代理」直接填 + 一键测试；
3. `POST /admin/proxy {"proxy": "...", "test": true}`。

| 写法 | 说明 |
|---|---|
| `http://127.0.0.1:7897` | HTTP 代理，走 `CONNECT` 隧道（老行为） |
| `https://host:8443` | 到代理这一跳也走 TLS |
| `socks5://127.0.0.1:1080` | SOCKS5，**域名在本地解析**后发 IP |
| `socks5h://127.0.0.1:1080` | SOCKS5，**域名交给代理解析**（代理在境外 / 本地 DNS 被污染时用这个） |
| `socks4://host:1080` | SOCKS4（只认 IPv4） |
| `socks4a://host:1080` | SOCKS4a，支持域名 |

认证写进 URL：`socks5://user:pass@10.0.0.1:1080`（密码里的 `@` `:` 用 `%40` `%3A` 转义）。
老写法 `127.0.0.1:7897` 不带协议时仍按 HTTP 代理处理。

**为什么自己实现 SOCKS**：`http.client` 只有 `set_tunnel`（HTTP CONNECT），socks 得先把 socket 握到目标地址再交给它当普通连接用。引 PySocks 要多一个依赖，而且它的全局 monkey-patch 跟连接池的 keep-alive 不好配合，协议本身又只有几十行 —— 所以内置 `_socks5_negotiate` / `_socks4_negotiate`，零依赖。

几个实现上的坑，都测过了：

- **本地解析优先 IPv4**。双栈主机上 `localhost` 会先给出 `::1`，而大量上游只监听 IPv4；SOCKS5 只发一个地址，没有 happy-eyeballs 可以退回，结果是「域名解析得出来却连不上」。`_resolve_first` 因此先挑 `AF_INET`。
- **解析不出来就退回把域名发给代理**，不直接失败（`socks5` 本地 DNS 挂了还能救）。
- **换代理必须清空复用池**。池里的连接是从旧出口建起来的，不清就是「代理改了实际没走新代理」，更糟的是每把 key 的 `allow_ips` 可能对不上。`set_proxy()` 会 `CONNS.clear()` 并回报 `dropped_conns`。
- **SNI 用上游域名**，不是代理地址（`_SocksHTTPSConn` 自己 `wrap_socket(server_hostname=self.host)`）。
- **密码不外泄**：`/health`、`/ai.md`、`/admin/proxy` 里一律 `socks5://user:***@host:port`。

验证：

```bash
curl -s "http://127.0.0.1:8090/admin/proxy" -H "Authorization: Bearer $TOK"
curl -s "http://127.0.0.1:8090/admin/proxy?test=1" -H "Authorization: Bearer $TOK"   # 真握手一次上游
curl -s -X POST "http://127.0.0.1:8090/admin/proxy" -H "Authorization: Bearer $TOK" \
     -d '{"proxy":"socks5h://127.0.0.1:7897","test":true}'
```

`test` 是真的握手到**上游**（TCP + 代理协商 + TLS），不是只 ping 一下代理端口，所以 `ok:true` 就代表这条路能用。配置非法（`ftp://`、端口越界、主机名是垃圾）返回 400 且**什么都不改**，免得一个手滑把整池打成不通。

回归测试 `gateway/test_proxy.py`（20 项，自带极简 SOCKS5 / SOCKS4a / HTTP CONNECT 服务端模拟真实代理）。

### 接进来之后还能不能手动换 IP

能，但有条件。`PROXY` 是 `select`，可以手动指定节点；`优质节点` 是 `url-test`，
**手动指定会被 API 拒绝（400）**，那是它自己选优的组。

所以 `tr_rotate.py` 加了 `switchable()` 判断：

- 组是 `Selector` → 照旧手动轮换节点躲 IP 限流；
- 组是 `url-test / fallback / load-balance` → 打一行
  `[ip] 代理组 X 不是 selector（URLTest），节点由 mihomo 自动选优，跳过手动轮换`
  然后继续跑注册，不报错。

`HOME_NODE` 设成空（`HOME_NODE=`）时 `restore_home()` 直接不动作 —— 订阅场景就该这么配，
别让应用层去覆盖 mihomo 的选择。

### 出口 IP 轮换在 Linux 上怎么接

Windows 上靠 Clash Verge 的命名管道，Linux 没有管道，改成 HTTP 控制端口。`clash_pipe.py` 自动分流：

```bash
# 没设 CLASH_API 且不在 Windows → 直接报「没有可用的 mihomo 控制端口」
python clash_pipe.py ping
```

```bash
docker compose --profile proxy up -d
```

再在 `.env` 里：

```env
PROXY=http://mihomo:7890
CLASH_API=http://mihomo:9090
CLASH_SECRET=set-your-secret
CLASH_GROUP=PROXY
```

不接 mihomo 也能跑，只是注册时少一层 IP 轮换：`tr_rotate.rotate()` 会打一行
`[ip] 没有可用的 mihomo 控制端口…跳过轮换` 然后继续，**号池网关完全不受影响**。

**节点清单不再是写死的**。Windows 上那份 `BASE_NODES` 只是 Clash Verge 订阅的名字；
容器里换成另一份订阅就对不上号。所以只要控制端口通，`tr_rotate.candidates()` 就向
mihomo 现拉订阅里的真实节点列表 —— 订阅改了、重订了、换机场，轮换池自动跟着变，
不用改代码。硬编码那份只在控制端口不通时兜底。`DIRECT`/`REJECT` 这类非落地节点
自动过滤掉。

组名也自动探测：默认找 `PROXY`（Clash 订阅最常见），没有就退回第一个 Selector，
`CLASH_GROUP` 可以显式指定（指错了也会自己找回）。

验证（用假 mihomo 跑过一遍，含中文 + emoji 节点名）：

```
组数: 4 | 当前用: PROXY
节点 7 个, 当前 🇭🇰 香港-优质节点
切到 🇯🇵 日本 01: 成功  [PROXY] 204
rotate() → [ip] 切换节点 → 🇭🇰 香港-优质节点 → 209.87.94.87 可用
CLASH_GROUP=不存在的组 → 实际用: PROXY
```

`/api/ip` 会带上 `node_count` 和 `nodes`，UI 的出口信息里能看到订阅里现在有哪些节点。

### 不用 Docker（裸 Linux）

```bash
apt-get install -y python3 python3-pip nodejs
pip install -r requirements.txt
export DATA_DIR=$PWD/data PROXY=http://127.0.0.1:7897
python3 app.py 8090
```

`node` 不能少：cap.js 的 instrumentation 尾部是一段 JS，`tokenrouter_register.py`
会在临时目录写出来用 `node` 跑（找不到会抛「找不到 node 可执行文件」）。

## 网站登录密码

访问 8090 的网页要密码。存 `webui/auth.json`（PBKDF2-SHA256，26 万次迭代，**不存明文**）：

```json
{"hash":"pbkdf2_sha256$260000$<salt>$<b64>","secret":"<hex32>","updated_at":"2026-11-29T00:29:12"}
```

| 路径 | 是否要登录 |
|---|---|
| `/`、`/api/*` | **要**（未登录返回登录页 / `401 need_login`） |
| `/api/login`、`/api/auth/status` | 不要（登录页本身要用） |
| `/v1/*` | 不要，走**对外 key**（另一套鉴权） |
| `/health`、`/pool`、`/admin/*` | 不要（本地运维接口） |

- 会话：cookie `tr_session`，值 `过期时间戳.HMAC-SHA256`，密钥在 `auth.json` 的 `secret`；有效期 7 天，剩余不足 6 天自动续期，改密码不会让已登录的浏览器掉线（secret 不变）
- 登录失败 5 次锁 60 秒（进程内计数），返回 `429`
- 没有 `auth.json` 时**不校验**，页面顶部会显示黄色提示条 + 「设置密码」按钮
- 页面右上角常驻「改密码 / 退出」
- 接口：`POST /api/login {password}`、`POST /api/auth/logout`、`GET /api/auth/status`、`POST /api/password {old,new}`、`POST /api/password/clear {old}`

改密码也可以直接在页面上点「改密码」；忘记密码就删掉 `webui/auth.json` 重启，恢复成不校验。

## UI 五个 tab

| tab | 内容 |
|---|---|
| **注册** | 参数表单（邮箱/密码/数量/中间延迟/永久/allow_ips）+ 执行进度 + 实时日志 |
| **账号统计** | 注册总数、成功、失败、成功率、今日/24h、平均耗时、失败环节分布、失败原因 Top、账号资产、账号明细（可关闭/启用）、最近尝试 |
| **已生成密钥** | 全部 key，支持搜索、单条复制、一键复制全部、关闭/启用、分页 |
| **OpenAI 接口** | base_url、号池可用/在飞/限流、模型数、curl 与 openai SDK 示例、每 key 明细 |
| **AI 接入** | 直接把 `GET /ai.md` 排版出来：地址、当前密钥、全部接口、报错分类、排错流程、系统提示词。带「复制全文 / 复制系统提示词 / 看原文 / 新窗口打开」 |

「AI 接入」这一页**不存文档**，每次进 tab 现拉 `/ai.md` 渲染 —— 存一份下来的一定会跟当前 key / 策略对不上。Markdown 是页面里自带的小渲染器转的（围栏代码、表格、标题、列表、引用、行内 code/bold），不引第三方库，离线可用。

数量单批上限 **500**（`webui/server.py` 的 `MAX_BATCH`，超出按 500 排队）。批次进度条显示 `进度 完成/总数 · 成功 · 失败 · 剩余`，超过 60 条只渲染「运行中前后各 30 条」窗口，其余折叠，避免几百条 DOM 拖慢刷新。任务快照走 `GET /api/tasks?ids=a,b,c` 一次取回，不再逐个打 `/api/task`。

### 分页

「账号统计 → 账号明细」和「已生成密钥」两个表都带分页：`« ‹ 1/6 › »` + `10/20/50/100 每页`。
页码状态存在前端 `PAGER` 对象里，15s 自动刷新不会跳回第一页；搜索时页码自动归 1。

### 关闭 / 启用账号

账号明细和密钥列表每行都有「关闭」按钮，调用 `POST /api/account/disable` `{email, disabled}`：

- 关闭后：**不参与自动续期**（`is_due()` 直接返回 False）、**不进网关号池**（`gateway/server.py` 的 `load_keys()` 跳过 `disabled`）、不计入「待续期 / 7 天内到期」
- 记录和 key 都留在 `keys.json`，加的是 `disabled: true` + `disabled_at`，随时点「启用」还原
- 关闭/启用后立刻热加载号池（复用 `ON_KEY` 回调），`/api/openai` 的 `keys` 数当场变化

典型用途：某个号 key 用不了（例如绑了 IP 白名单而出口对不上）又暂时不想处理，关掉它就不会占着号池、也不会每天触发一次续期扫描。

### 导入 / 导出（迁移、备份、换机器）

「账号统计 → 导入 / 导出」卡片，或者直接调接口：

```bash
# 含密钥：整个数据的备份（api_key + 密码 + ck 会话都在里面）
curl -b cookie.txt -OJ 'http://127.0.0.1:8090/api/export?what=all&secrets=1'

# 脱敏：只留账号骨架，给新机器补元信息
curl -b cookie.txt -OJ 'http://127.0.0.1:8090/api/export?what=all&secrets=0'

# 只导出 key
curl -b cookie.txt -OJ 'http://127.0.0.1:8090/api/export?what=keys&secrets=1'

# 导入（默认合并，按邮箱去重）
curl -b cookie.txt -H 'Content-Type: application/json' \
     -d "{\"bundle\": $(cat tokenrouter-all-*.json), \"mode\": \"merge\"}" \
     http://127.0.0.1:8090/api/import
```

导出文件是一份自包含 JSON：

```json
{
  "format": "tokenrouter-export", "version": 1,
  "exported_at": "2026-11-29T14:07:46", "secrets": true,
  "counts": {"keys": 310, "attempts": 412},
  "keys": [{"email": "...", "api_key": "...", "ck": {...}, "disabled": false, ...}],
  "stats": {"attempts": [...], "renew": {...}, "since": "..."},
  "gateway": {"tokens": [{"token": "sk-tr-…", "cache_ratio": 0.5, ...}],
              "policy": {"free_only": true, "pattern": ["free"], "cache_ratio": 0.1, "cache_mode": "scale"}},
  "ip_state": {"ips": {"183.87.152.0/24": {"until": 1795900000}}, "dead": {}},
  "egress_map": {"183.87.152.0/24": ["🇭🇰 香港-优质节点"]}
}
```

导入规则：

| 行为 | 说明 |
|---|---|
| 去重键 | `email`（比较时忽略大小写），没有 email 时用 `api_key`；两个都没有的废记录直接丢弃 |
| `append` **额外增加** | 只加本地没有的账号，**已存在的一个字段都不碰** |
| `merge`（默认） | 已有的按字段合并，新的插到列表最前面 |
| `replace` 覆盖 | 整表替换成文件里的内容（页面上选「覆盖」） |
| `dedupe` 去重（独立开关，默认开） | 导入后对整表按邮箱去重：同一个邮箱只留一条，字段合并，`created_at` 取最新，`disabled` 取并集 |
| 幂等 | 同一份文件导两次，第二次全部 `skipped`（不会翻倍） |
| **保留关闭状态** | 本地 `disabled` / `disabled_at` 不会被导入包冲掉 —— 否则一次导入把关掉的号重新放回号池 |
| 脱敏包 | 只补元信息；`api_key` / `ck` 被删掉的记录不会覆盖本地已有的密钥 |
| 记账 | `attempts` 按 `(ts, email, batch)` 去重后按时间排序，最多留 5000 条 |
| 附带 | `ip_state` 合并（同一网段的封禁取并集）、`egress_map` 合并、对外 key 按 token 去重、模型策略直接覆盖、邮件建箱记录并集 |

返回的统计里 `existing` 是"文件里有、本地也有"的条数，`dup_in_file` 是"文件自己内部重复"的条数，
`deduped` 是去重删掉的条数 —— 三个分开计，出问题一眼能看出是哪一类。

`POST /api/dedupe` 可以单独对本地表去重（不动 keys 内容，只并记录），页面上的「本地账号去重」按钮就是它。

### 从 Excel / CSV 直接导入（agent 用）

表格是 agent 拿得到、JSON 不是。所以有个不带网页的一步式脚本 `import_sheet.py`：

```bash
python import_sheet.py 账号表.xlsx --dry-run                       # 只看会加几条
python import_sheet.py 账号表.xlsx --password '站点密码'            # 真导，默认 append
python import_sheet.py 账号表.xlsx --out bundle.json                # 只生成 bundle，拿去网页拖
python import_sheet.py 账号表.xlsx --offline --keys-file /data/keys.json \
        --token sk-tr-xxxx                                          # 碰不到网页时直接改文件 + reload
```

- **格式**：`.xlsx` / `.xlsm` / `.csv` / `.tsv`（`.xls` 老二进制格式不支持，另存成 xlsx）。xlsx 用标准库 `zipfile` 解，**不需要 pandas / openpyxl**，容器里也能跑。
- **表头**认中英文、顺序随便：`邮箱/账号/email`、`密码/password/pwd`、`api_key/密钥/key`、`ck/cookie`、`deviceId`、`disabled/状态`、`batch/批次`、`note/备注`。表头不一定在第 1 行，前 20 行里自动找。
- **三条硬规矩**：
  1. 既没 email 也没 api_key 的行跳过并计数（`skipped`），不静默吞；
  2. `sk-tr-` 开头的是**对外 key**，不是上游 key —— 导进号池只会在上游 401，所以当场拦下，要硬塞得加 `--allow-gateway-key`；
  3. 文件内同一邮箱出现多次先合并字段（常有一行只有密码、一行只有 ck），再交给服务端 `merge_keys`。
- **模式**：默认 `append`（只加新账号，已有的一个字段都不碰），另有 `merge` / `replace`；`--no-dedupe` 关掉按邮箱去重。
- **离线**：`--offline --keys-file` 直接写 `keys.json`（写完可用 `--token` 顺手 `POST /admin/reload`，否则要重启网关）。这条路径只动 `keys`，不碰对外 key / 策略。
- **导完看哪里**：`/health` 的 `keys_in_file`（条数）与 `keys_in_file.usable`（真正能进号池的），`/admin/pool` 的 `available`。只有账号没有 `api_key` 的记录会留在账号表里，但不会变成号池里的 key。

回归测试 `gateway/test_import_sheet.py`（27 项，覆盖乱序表头 / 空行 / 文件内重复 / 幂等 / sk-tr- 拦截 / `--out` / `--offline`）。

### 按注册批次导出

每次点「开始注册」都会生成一个批次号（`b<毫秒时间戳>`），写进该批每条账号记录的 `batch` 字段。
续期不会改批次 —— **批次跟着账号走**，续过的号仍然算它原来那批。

```bash
GET /api/batches                       # 列出全部批次（条数 / 关闭数 / 续期数 / 首末时间）
GET /api/export?what=keys&batch=b1795887032322&secrets=1
```

页面上是下拉框选批次 + 「导出该批次」，文件名带批次号，方便分开交付。

历史账号的 `batch` 可以用 `stats.json` 的尝试记录回填（按 email 匹配）：

```bash
python accounts.py backfill-batch --dry     # 先看要改多少
python accounts.py backfill-batch
python accounts.py batches                  # 回填后按批次看一眼
```

回填同时补两件东西：

- `registered_at`：**原始注册时间**。续期会重写 `created_at`，没有这个字段的话
  批次时间线会被续期时间污染（实跑踩过：210 个号的批次显示成"刚刚注册"）。
- `renewals`：续过几次（老记录靠 `renewed_from` 推断）。

导入完成后自动 `reload_pool` + `_load_tokens` + `load_policy`，不用重启。

页面上的流程是「选文件 → 先预览（几个账号、几个带 ck、几条记录）→ 确认 → 导入」，预览走 `{"dry_run": true}`。

**导出文件等于账号凭据**：里面有 `api_key`、账号密码和 `ck`（7 天有效的控制台会话），别随手发聊天软件。

### 中间延迟

批量注册时，第 2 个账号起先随机等 `[最小, 最大]` 秒再开跑（表单默认 15~30s，两个都填 0 = 不等待）。
延迟只发生在**同一个批次内部**，且是"上一个跑完 → 再等 N 秒 → 下一个开始"。
任务快照里带 `gap`（本任务分配到的间隔）和 `waiting`（当前剩余秒数），前端据此显示倒计时。

### 统计账本

`stats.json` 记录每次注册尝试：`{ts, at, batch, seq, email, ok, stage, error, seconds, gap, token_id, key_mask}`，
保留最近 5000 条。`/api/stats` 在此基础上汇总。续期次数（成功/失败）也记在同一文件里。
注册成功或续期成功后会自动热加载号池（`ON_KEY` / `ON_RENEW` 回调），新 key 立即生效。

## 停止任务

三个按钮/接口，语义都是「打标记」，worker 在下一个检查点生效：

| 操作 | 接口 | 作用 |
|---|---|---|
| 停止本批 | `POST /api/stop {"batch":"b…"}` | 当前批次的运行中 + 排队中的任务全停 |
| 全部停止 | `POST /api/stop {"all":true}` | 所有未结束的任务 |
| 单个 | `POST /api/stop {"id":"t…"}` | 只停一个 |

- 排队中被停的：直接标 `stopped`，**不计入统计**
- 运行中被停的：抛 `Cancelled`，记一条 `cancelled: true`，**不算成功也不算失败**，统计页单独计数
- 检查点：每个环节开始前（准备邮箱 / 发验证码 / 等验证码 / cap / 注册 / 建会话 / 建 key）、
  间隔等待中每秒、找节点的循环里。实测停止延迟 **1~10s**（最坏情况是正在解 cap 或正在探测出口）
- 停完照例 `restore_home` 回香港节点，号池不受影响

## 换 IP 不重头来（断点续跑）

每个任务有一个 `ctx`，存已通过的环节：

```
ctx = {email, code, jwt, uid}
```

被 IP 限流时 worker 换节点，然后带着 ctx 重进 `do_one`，逐段判断：

| 已有什么 | 跳过的环节 | 重新做的 |
|---|---|---|
| `email` | 新建邮箱 | 发码、收码 |
| `email + code` | 新建邮箱、发码、收码 | **cap（token 可能一次性）、注册** |
| `email + jwt` | 邮箱、发码、收码、cap、注册 | 控制台会话、建 key、验证 |

进度条也会保留上一轮 `ok` 的环节（`_reset_steps(keep_ok=True)`），并标成「复用」。
日志会明确写：`该出口被限流，换 IP 后继续（复用 code）` /
`复用上一轮已收到的验证码 123456，跳过发码 / 收码`。

两个离线测试：

```bash
python test_resume.py           # 断点续跑 / 停止 的单元测试（全打桩）
python test_rotate_resume.py    # 伪造一次限流，验证「只换 IP、不重头来」
```

## 对外 key（下游调用鉴权）

`/v1/*` 默认不校验（本地自用）。在 **OpenAI 接口 → 对外 key** 卡片点「生成新 key」就开启鉴权：

- 存 `gateway/gateway_tokens.json`：`{"tokens":[{"token","note","created_at","uses","last_used"}]}`
- 调用方带 `Authorization: Bearer <key>`（也接受 `x-api-key`），错/缺一律 `401 invalid gateway token`
- 支持多个 key（给不同客户端分别发，方便单独吊销），删掉最后一个就恢复「不校验」
- 每次成功鉴权会累加 `uses` 和 `last_used`，UI 里能看到哪个客户端在用
- 老的 `GATEWAY_TOKEN` 环境变量仍兼容（逗号分隔），但**文件优先**
- 接口：`GET/POST /api/gateway/token`（`{action: add|remove|clear, note?, token?}`）、`/admin/tokens`

## 模型白名单（只放 free）

默认**只放行名字里带 `free` 的模型**，其余一律拒绝。161 个上游模型里当前只有 2 个符合：

```
deepseek/deepseek-v4.1-flash-1017-free
nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free
```

拦截发生在 `_proxy` 里**取 key 之前**，所以被拒的请求不消耗号池、不占并发：

```
非 free 模型 -> 403 {"error":{"code":"model_not_allowed","message":"model 'openai/gpt-5.2' is not allowed: this gateway only serves free models"}}
free 模型    -> 200（正常返回，usage 照常记账）
```

`/v1/models` 也会被裁成只剩放行的模型（客户端下拉里就只有这 2 个）。为了能改写响应体，转发时固定带 `Accept-Encoding: identity`，避免上游 gzip 后解析不了。

配置在 `gateway/policy.json`，改完立即生效，不用重启：

```json
{"free_only": true, "pattern": ["free"], "cache_ratio": 0.1}
```

- `free_only`：`true` 开白名单，`false` 全放开
- `pattern`：关键词数组（子串匹配，不区分大小写），比如加 `["free","flash"]` 连 flash 一起放
- `cache_ratio`：**默认**缓存下发比例，`0~1`（见下一节）；某条对外 key 可以单独设自己的比例
- `cache_mode`：**已废弃**。口径固定「按上游命中缩放」；文件里残留的 `rate`/`pass` 只在启动日志里提示一句，不参与计算
- 环境变量 `FREE_ONLY=0` 可在没有配置文件时默认放开
- 环境变量 `CACHE_RATIO` 可作为兜底（配置文件里没写才生效）
- 接口：`GET/POST /api/gateway/policy {free_only, pattern, cache_ratio}`（UI 上就是「模型策略」卡片）、`/admin/policy`

### 缓存下发：固定「按上游命中缩放」+ 每条 key 一个比例

下游（买你接口的人）看到的 `cached_tokens` **由你这边定，不照抄上游**，但只有一种算法：

```
下游 cached_tokens = round(上游真实命中 × 比例)
```

- 比例 = 这条**对外 key 自己的** `cache_ratio`（设了就用）
- 否则用 `policy.json` 里的 `cache_ratio`（全局默认）
- 上游没命中 → 下游恒 `0`：**永远只在真命中上打折，不按 `prompt_tokens` 伪造命中**
- 比例 `1` = 原值透传，`0` = 下游一律看不到缓存

举例：上游固定 `prompt_tokens=1000`、`cached_tokens=800`

| 配置 | 下游 `cached_tokens` | `prompt_cache_miss_tokens` |
|---|---|---|
| 全局 `0.1` | `80` | `920` |
| 全局 `0.1`，该 key 设 `0.5` | `400` | `600` |
| 全局 `0.1`，该 key 设 `1` | `800` | `200` |
| 全局 `0.1`，上游命中 `0` | `0` | `1000` |
| 全局 `0` 或该 key 设 `0` | `0` | `1000` |

同一个网关、同一条上游响应，三把 key 可以分别拿到 `80` / `400` / `800`。

`prompt_tokens` 永远不动，只改这一组互相咬合的字段，下游自己减得回来：

```json
// 上游: {"prompt_tokens":1000,"prompt_tokens_details":{"cached_tokens":800}}
// 比例 0.5 时下游收到:
{"prompt_tokens":1000,
 "prompt_tokens_details":{"cached_tokens":400},
 "prompt_cache_hit_tokens":400,
 "prompt_cache_miss_tokens":600}
```

- 四处同步改：`prompt_tokens_details.cached_tokens`、`prompt_cache_hit_tokens`、`cache_read_input_tokens`、`input_tokens_details.cached_tokens`
- 流式和非流式都生效（流式改的是 `data:` 里最后那条带 `usage` 的事件）
- 网关自己的统计（`requests.jsonl` / 页面「缓存命中」）记的是**上游真实值**，不跟下发给客户端的数混淆
- 每条 key 的比例存在 `gateway/gateway_tokens.json` 的 `cache_ratio` 字段里（`null` = 跟全局走），重启不丢
  - 接口：`POST /admin/tokens {"action":"ratio","token":"<key>","cache_ratio":0.5}`；传 `null`/`"inherit"` 退回跟全局
  - 建 key 时也能直接带：`{"action":"add","token":"...","cache_ratio":0.5}`
  - `GET /admin/tokens` 里看 `cache_ratio`（自己的）/ `cache_ratio_effective`（实际生效）/ `cache_ratio_source`（`key` 还是 `global`）
  - UI：页面「对外 key」表里每行有「缓存比例」输入框，留空 = 跟全局，填 `0~1` 保存即生效
- UI「模型策略」卡片里那个滑块是**全局默认比例**（卡片上写着「口径固定：按上游命中缩放」），点保存即生效；也可以直接改 `policy.json` 或设 `CACHE_RATIO`
- 保存要能落盘才算成功：`/health` 里 `policy_writable=false`（或 `policy_problem` 非空）表示 `policy.json` 写不进去——目录不存在、只读挂载、权限不够。这种情况下改策略会直接返回 **500 + 原因**，而不是像以前那样回 `200 ok:true` 却把磁盘上的旧值当结果发回来
- 回归测试：`python gateway/test_cache_ratio.py`（mock 上游命中 800，覆盖全局各档 / 上游 0 命中 / 流式 / 三把 key 各自比例 / 覆盖优先于全局 / inherit 退回 / 落盘 / 越界与非法值 / 老配置 `cache_mode=rate` 的迁移）

### 请求体归一化（上游 400 的自愈）

上游是 Rust + serde 写的，字段形状严格匹配：一个不认识的 item 类型、一个越界的取值，整条请求就 400，而且换 key 也没用（是格式问题，不是号池问题）。这些形状几乎全是下游客户端造的。网关在转发前先捏一遍，改动了哪几处都会打一行 `[fix]` 日志。

#### effort 三个字段，三条路径各认各的

同一件事有三处写法，上游对它们的校验完全不同 —— 照 OpenAI 文档猜一定会踩坑：

| 路径 | 字段 | 上游实际接受 | 400 的样子 |
|---|---|---|---|
| chat | `reasoning_effort` | `minimal` `low` `medium` `high` `xhigh` `max`（大小写不论） | 整数 1/50/100 回 `Bad request.`（文案说有 1~100，实际没有）；`none`/`off`/`"3"`/其它词 |
| chat | `chat_template_kwargs.reasoning_effort` | 只 `low` `high` `xhigh` `max`，或 1~100 的整数 | `minimal` / `medium` / `"50"`（字符串数字） |
| chat | `reasoning.effort` | 不校验，原样放过 | — |
| resp | `reasoning_effort` | 同上六档 + 整数 + `none` 都行 | 基本不挑 |
| resp | `reasoning.effort` | **只有 `low` `high`** | `max`/`xhigh` → `unknown variant ... expected one of minimal, low, medium, high`；`minimal`/`medium` 过了 serde 又被模板层拒；整数 → `Bad request.` |
| resp | `chat_template_kwargs.reasoning_effort` | 不校验，原样放过 | — |
| resp | `reasoning` 对象没给 `effort`（`{}`、只有 `summary`） | — | 一定 400（模板层那句） |

也就是说 `reasoning.effort` 比文档窄得多：serde 认四档，但真正落到模板层只剩 `low`/`high`。`max` 就是这么变成 400 的。

#### `content` 块：两条路径各一套，混用就 400

| 路径 | 接受 | 400 |
|---|---|---|
| chat `messages[].content` | 字符串；`[{type:text,text}]`；`[{type:image_url,image_url:{url}}]`（真发图，会做多模态预处理） | `type:input_text`、`image_url` 给字符串、`input_image`、`input_file`、自定义 `type`、没有 `type`、裸字符串块、`content` 空数组/空字符串/给对象/给 null；`role:tool` 缺 `tool_call_id`、`role:function` 缺 `name` |
| resp `input[].content` | 字符串；`[{type:input_text\|output_text\|text,text}]`；裸字符串块 | 任何图片/文件/音频块 → `input[0]: data did not match any variant of untagged enum ResponseMessageContent`、`content` 空数组/空字符串、给对象、`text` 不是字符串 |

`/v1/responses` 的 `input` 条目：接受 `message`（`type` 可省、`role` 必填、`content` 必填）、`function_call_output`、`input` 直接给字符串；400 的有：裸内容块当条目、裸字符串当条目、`item_reference`、`function_call`、`reasoning`、`{type:message}` 缺 `role`、`role:"tool"`、整条里一条 `message` 都没有。

#### `tools` 和 `tool_calls`：两个「字段级必填」

这两条 400 最容易误判成「号池问题」，其实跟 key 无关：

| 路径 | 接受 | 400 |
|---|---|---|
| chat `messages[].tool_calls[]` | `{id:"字符串", type:"function", function:{name, arguments}}`；`arguments` 可省；`tool_calls: []` 和老的 `function_call` 都能过 | 缺 `id` → `messages[110]: missing field \`id\``（**报的是消息下标，指的却是这条调用**）；缺 `type` → `missing field \`type\``；`function: null` → `expected struct FunctionCallResponse`；`type` 不是 `function` → `Only function tool calls are supported.`；`id` 给数字 → `expected a string` |
| chat `tools[]` | 只有 `{type:"function", function:{name, parameters}}`，`parameters` 必填（给 `null` 也算缺） | 别的 type（`tool_search`/`custom`/`web_search_preview`/`mcp`/`local_shell`）→ `tools[0].function: missing field \`parameters\`` 或 `Only function tools are supported.`；`type` 大小写敏感，`FUNCTION` 也 400 |
| resp `tools[]` | `{type:"function", name, parameters}`（**平铺**，不是 chat 那种嵌套）、`{type:"namespace", name, tools:[平铺 function]}` | `tool_search` → `tools[11]: unknown variant \`tool_search\`, expected one of \`function\`, \`web_search_preview\`, \`code_interpreter\`, \`mcp\`, \`namespace\``；嵌套写法 `{type:function, function:{...}}` → `Function tool must have a function definition` |
| resp `tool_choice` | 只有字符串（`auto` / `required` / `none`） | 对象写法，嵌套和平铺都试过 → `data did not match any variant of untagged enum ToolChoice` |

补充一条实测：**同一条上游链路上不同后端的 `tools` 白名单不一样**。有的只认 `function` / `namespace`（给 `web_search_preview` 就 `expected \`function\` or \`namespace\``），有的还认 `web_search_preview` / `code_interpreter` / `mcp`。号池里 432 把 key 落到哪个后端不由你决定，所以网关只保留两边交集的 `function` + `namespace`，其余丢弃并记数 —— 否则同一个请求换把 key 就 400，看起来像「号池坏了」。

#### 网关怎么捏

- effort 统一做「投影」：先解析成档位（`minimal`=0 … `max`=5，别名 `auto`/`moderate`→medium、`min`/`light`→minimal、`highest`/`ultra`→max、数字 ≤25 low / ≤50 medium / ≤75 high / 其余 xhigh），再投到该字段在该路径上的真实可选集合里，取最近一档，等距取高
  - `none` / `off` / `disabled` / `false` / `0` / 空 → **删掉这个字段**（等于不指定）
  - resp 的 `reasoning` 没有合法 `effort` → **整块删掉**（留着必 400）
  - 哪条路径不校验的字段（chat 的 `reasoning.effort`、resp 的 `chat_template_kwargs`）**原样放过**，不改客户端的东西
- chat `content`：`input_text`/`output_text` → `text`；`input_image` → `image_url`（图片保住，不会被丢掉）；`input_file`/`input_audio`/自定义块 → 文本占位；裸字符串块 → `{type:text}`；`content` 空字符串/空数组/null → 一个空文本块；`content` 给对象 → 包成数组
- chat 角色：`tool` 缺 `tool_call_id`、`function` 缺 `name`、其它不认识的 `role` → `user`
- resp `content`：只留文本块；图片/文件/音频块丢掉并记数（这类块上游一定报 `ResponseMessageContent`）；`text` 不是字符串就转成字符串；`content` 空/缺 → 空文本块
- resp 条目：裸字符串条目 → `message`；裸内容块 → `message`；`item_reference`/`reasoning` 丢掉；`function_call` 折成一条 assistant 文本（上下文不丢）；`function_call_output.output` 数组/对象摊平成字符串、缺 `call_id` 补一个；整条没有 `message` 就补一条空的（上游硬要求）
- chat `tool_calls`：缺 `id` 先拿**紧跟其后的 `tool` 消息的 `tool_call_id`** 补（保持调用/结果配对），没有就用 `call_<消息序号>_<调用序号>`；缺 `type` 补 `function`；`id` 给数字转字符串；`function` 是 `null` 或平铺成 `{id,name,arguments}` → 重组成 `{name, arguments}`；`type` 不是 `function`、或者 `function` 里连 `name` 都没有 → 丢掉那条调用（全丢就删 `tool_calls`，`content` 补空文本块）
- chat `tools`：只留 `type:"function"`，`function.parameters` 缺/`null` 补空 schema `{"type":"object","properties":{}}`，平铺写法转嵌套；`tool_choice` 平铺写法 → 嵌套 `{type:function,function:{name}}`，指向被丢的工具 → 删掉
- resp `tools`：只留 `function` / `namespace`，嵌套 `function` 摊平成 `{type,name,description?,parameters,strict?}`，`parameters` 缺就补空 schema；`tool_choice` 对象写法 → `auto`（一个工具都不剩就删掉）
- **兜底重试**：万一还是撞上 serde 形状 400（报错里出现 `did not match any variant` / `unknown variant` / `missing field` / `Invalid JSON data` / `Validation error` / `cannot be empty` 等），网关把请求压成「纯文本最小形状」再发一次，打一行 `[retry]`。所以下游不会看到这类 400，最多在日志里看到网关替你降级了。压平会丢图片和条目结构，但**归一化过的 `tools` 会带上**（以前整块丢掉，模型就直接不调工具了）

三个开关（默认都开）：

| 环境变量 | 默认 | 作用 |
|---|---|---|
| `EFFORT_FIX` | `1` | effort 投影那一段 |
| `SHAPE_FIX` | `1` | `content` 块 / `input` 条目 / 角色归一化 / `tools` / `tool_calls` 那一段 |
| `SAFE_RETRY` | `1` | 兜底重试（压平后重发一次） |
| `DEBUG_BODY` | `0` | 归一化后本地预校验仍不过的请求体落一份到 `gateway/bad_bodies.jsonl`，排查用 |

`/health` 里有 `effort_fix` / `shape_fix` / `safe_retry` / `debug_body` / `bad_body_file`，可以确认当前进程是不是开着。

#### 最后一层：本地预校验 + 坏体落盘

三道闸之外还有一道：发出去之前先按实测的接受面自己校验一遍（`body_problem()`）。归一化之后还有硬伤的（比如 `input` 直接给数字、`input` 空数组、条目里混进数字、`content` 块是纯数字、`tools` 里塞了上游不认的类型），**不等上游那串 400**，直接改发纯文本最小形状，日志打一行 `[pre]`：

```
[pre] /v1/responses 本地预校验不过（responses input），改发纯文本最小形状
```

这类请求以前会在 `[retry]` 里兜住（先吃一次 400 再重发），现在连那次 400 都不用吃。

上游那串 400 只说 `at line 1 column 88525`，不看请求体根本不知道是哪个条目坏的。`DEBUG_BODY=1` 时会把过不去的体落一份到 `BAD_BODY_FILE`（默认 `gateway/bad_bodies.jsonl`），每行一条 `{ts, path, problem, error, bytes, body}`，`body` 最多截 256KB。默认关闭，排查完记得关掉——里面有下游的完整对话内容。

```bash
# 定位某次 400 到底是哪个条目
python - <<'PY'
import json
for line in open("gateway/bad_bodies.jsonl", encoding="utf-8"):
    r = json.loads(line)
    if r["bytes"] > 80000:            # 报错里说 column 88525，就找这个量级的
        print(r["ts"], r["path"], r["problem"], r["bytes"], r["error"][:120])
PY
```

代价要清楚：resp 的 `reasoning.effort` 只认 `low`/`high`，所以 `max`/`xhigh`/`medium` 会变成 `high`、`minimal` 会变成 `low`——不这么投就是 400；resp 的图片/文件块会被丢掉（这个上游的多模态只支持 chat 那条路径）；`item_reference`/`reasoning` 条目会被丢掉（上游解析不了，留着整条 400）。

回归测试：`python gateway/test_body_fix.py` —— mock 上游按上面这张表校验，对照组直连 mock 必须真 400，走网关必须 200，同时用 mock 的 `/last` 断言网关到底把值改成了什么。
- 升级提示：口径现在**固定**是「下游 = 上游真实命中 × 比例」，`cache_mode` 这个开关已经拆掉：
  - `cache_ratio=0.5` → 下游拿到上游命中 × 0.5（和旧版 `scale` 一致）
  - 旧配置里 `cache_mode=rate`（下游固定看到 `prompt_tokens × 比例`，会凭空造命中）**语义变了**：
    现在上游没命中就是 `0`。启动日志会打一行 `[!] … cache_mode='rate' 已废弃` 提醒一次，
    想恢复旧观感请用「按上游命中缩放 + 比例 1」
  - 旧配置里 `cache_mode=pass` → 等价于现在的比例 `1`
  - 传 `cache_mode` 给 `/admin/policy` 或 `/api/gateway/policy` 不再 400，会被忽略（老页面/老脚本不至于整次保存失败）

## 请求记录（用量 / 缓存 / 成败）

每次 `/v1` 调用都记一条，写 `gateway/requests.jsonl`（追加），内存保留最近 500 条，重启回读最后 5000 行重建聚合：

| 字段 | 说明 |
|---|---|
| `model` / `path` / `status` / `ok` | 模型、路径、HTTP 状态、成功与否 |
| `stream` / `seconds` | 是否流式、耗时 |
| `prompt_tokens` / `completion_tokens` / `total_tokens` | 上游 `usage` |
| `cached_tokens` | 缓存命中量，兼容三种写法：`prompt_tokens_details.cached_tokens`（OpenAI）、`prompt_cache_hit_tokens`（DeepSeek）、`cache_read_input_tokens`（Anthropic） |
| `key` | 这次用的号池 key（掩码） |
| `err` | 失败原因（`pool exhausted` / `invalid gateway token` / 上游报错） |
| `ttft` | 首字延迟：流式=第一个带 `choices` 的增量帧，非流式=响应头到达（老日志没有这个字段） |
| `finish` | 我们替上游补的收尾帧；带 `budget` = 撞了总预算被截断，带 `cut` = 上游中途断气 |
| `usage_missing` | 拿不到 `usage` 时的原因（`stream_no_usage` / `stream_cut_before_usage` / `agg_no_usage` / `body_no_usage` / `not_applicable`） |
| `rid` | 请求 id，和响应头 `X-Request-Id` 一致 —— 用它调 `/admin/diag/request?rid=` 查单条 |

**缓存命中率** = `cached_tokens / prompt_tokens`，按总量和按模型各算一份。

流式请求会自动补 `stream_options.include_usage=true`（客户端已带就不动），否则 SSE 里没有 usage 可抓；`_pipe_stream` 边转发边从 `data:` 帧里抠最后一个非空 usage。

被对外 key 挡掉的 401 也会记录，方便查客户端配错。

接口：`GET /api/gateway/requests?n=300`、`/admin/requests`；统计 / 报错调试走 `/admin/diag/*`（见下节）。UI 上分 KPI（请求/成功失败/输入/输出/缓存率）、按模型、按状态码、最近请求（可翻页）。

### 趋势图（请求量 / 失败 / p50 / 首字）

「OpenAI 接口」tab 的请求记录卡上面那条曲线，是 UI 直接调 `/api/gateway/stats`（同进程调 `diag_stats`）拿的 `timeline`：

- **柱**：每桶请求量（蓝）+ 失败（红叠在上面）；**实线** p50；**虚线** 首字 `ttft`（右轴秒）；
- 鼠标划过出读数：`时间 · 请求 N（失败 M）· p50 Xs · 首字 Ys`；
- 右上角切窗口（1h / 6h / 24h / 7d），标题栏实时显示这组数字的来源 —— `分钟级 rollup（分位为直方图近似）` 还是 `原始日志`。**24h / 7d 之所以画得出来**，就是靠上一节那份 rollup；以前只有两万行原始日志，切到 24h 只会看到最后一根柱子；窗口超出 rollup 覆盖范围时会自动退回原始日志并在标题里写明，不会假装有数据；
- 纯 canvas 手绘，零依赖（页面本来不带任何第三方脚本）。

数据来自网关，所以「网关未加载」的独立 webui 进程里这张图会显示读取失败 —— 用一体化入口（`app.py`，即 Docker 里跑的那个）就有。

### 缓存字段归一化（下游显示缓存为 0 的原因）

上游是 vLLM/DeepSeek 风格，**根本不返回** OpenAI 的 `prompt_tokens_details`（实测是 `null`）：

```json
"usage": {
  "prompt_tokens": 4433,
  "prompt_cache_hit_tokens": 4352,     // 命中在这里
  "prompt_cache_miss_tokens": 81,
  "prompt_tokens_details": null         // OpenAI 客户端读这个 → 读不到 → 显示 0
}
```

Cherry Studio / OpenWebUI / LobeChat 等只认 `prompt_tokens_details.cached_tokens`，所以直连时「缓存命中率」永远是 0%，而网关自己的台账（`parse_usage` 有兜底分支）却能算出真实命中率。

网关在转发前把两套字段补全（`normalize_usage`），缺哪边补哪边：

- **非流式**：`fix_json_body` 解析响应体 → 补字段 → 重新序列化。没有 `"usage"` 字样或非 JSON 的原样返回
- **流式**：`_pipe_stream` 按行重组 SSE，命中 `"usage"` 的 `data:` 帧重写后再发，`[DONE]` 与注释行不变

补完的效果（第 2 次同 prompt）：

```json
"usage": {
  "prompt_tokens": 4433,
  "completion_tokens": 8,
  "total_tokens": 4441,
  "prompt_cache_hit_tokens": 4352,
  "prompt_cache_miss_tokens": 81,
  "prompt_tokens_details": {"cached_tokens": 4352}
}
```

反向也补：上游若只给 OpenAI 字段，会补出 `prompt_cache_hit_tokens` 并算出 `prompt_cache_miss_tokens`，DeepSeek 原生客户端同样能读。

## 号池规则

- 每 key 最多 **10 并发**（`KEY_LIMIT`），按在飞请求数最少挑 key
- **429 → 该 key 冷却 86400s**，请求自动换 key 重试
- `insufficient_user_quota` / `ip_not_allowed` 默认也冷却（`COOLDOWN_CODES`）
- **上游说 key 失效（`401 Unauthorized` / `invalid api key`）→ 冷却该 key 6h（`DEAD_KEY_COOLDOWN`）并换下一把重试**，绝不把 401 原样甩给下游。一次请求最多连续撞 `DEAD_TRY_LIMIT`（默认 6）把失效 key 就放弃，避免整池都废时空转
- **429 只短冷却（`RATE_COOLDOWN`，默认 90s）+ 有上限（`RATE_TRY_LIMIT`，默认 20）**。上游限流多半是「同一出口 IP 打太猛」，不是某把 key 废了；用 24h 冷却的话一次请求就能把 432 把 key 逐把撞完、全部冷却一天还落盘，重启都救不回。现在一次请求最多吃掉 20 把 key，剩下的继续可用，90 秒后自动回池。只有 `message` 里明确是 `insufficient_user_quota`（这把 key 真没额度了）才走长冷却
- 后台每 10 分钟体检一次 `/v1/models`：业务级失败冷却 30 分钟；**传输层故障（SSL EOF/超时）不冷却**，只记日志；出口 IP 被拒按 `SHORT_COOLDOWN` 短冷却（和转发路径保持一致，否则会出现「probe 刚把 key 放回池、转发又打回冷却」的抖动）
- 冷却状态写 `gateway/pool_state.json`，重启继续生效
- 全池不可用 → 立即 `429` + `Retry-After`，不阻塞客户端；**号池为空也是 429**，不是 500
- 同一个 key 的挑选顺序是「在飞请求最少 → 最久没被用过」，所以 432 把 key 是轮着用的，不会永远只打前几把

### 管理接口别裸奔

`/admin/*` 能改模型策略、加删对外 key、把整池 key 打进冷却。它默认的鉴权是：

| 情况 | 要求 |
|---|---|
| 配了 `ADMIN_TOKEN` | 必须带 `Authorization: Bearer <ADMIN_TOKEN>` 或 `X-Admin-Token: <ADMIN_TOKEN>` |
| 没配 `ADMIN_TOKEN` 但配了对外 key | 用任意一个对外 key 当口令 |
| 两者都没配（纯本地自用） | 只放行 `127.0.0.1` / `::1` |

```bash
curl -X POST http://127.0.0.1:8090/admin/reload \
     -H "Authorization: Bearer $ADMIN_TOKEN" -d '{}'
```

Docker 的 `ports` 默认把 8090 映射到 `0.0.0.0`，所以**公网部署务必设 `ADMIN_TOKEN`**。跨域预检（`OPTIONS`）也只对 `/v1/*` 打开，管理面不开 CORS —— 否则任何网页都能用 `fetch` 跨域调管理接口。

`POST /admin/cooldown` 不带 `key` 只解除冷却（安全方向）；要给整个号池设冷却必须显式传 `{"seconds": N, "all": true}`。

### 「下游突然全部 401」怎么查

先看 `/health` 里的 `pool_vs_file`：

```json
"pool_vs_file": {"in_pool": 432, "in_file": 432, "matched": 432,
                 "pool_not_in_file": 0, "stale": false}
```

| 字段 | 含义 |
|---|---|
| `matched` | 内存号池里的 key 有多少还在 `keys.json` 里 |
| `pool_not_in_file` | 进程里有、文件里已经没有了（=已作废的旧 key） |
| `stale: true` | 内存整批和文件对不上，**号池是过期的** |

`stale: true` 就是「导入/重新注册了新数据，但网关进程还拿着旧 key 在跑」，`POST /admin/reload` 或重启即可。配合上面的失效 key 自动换 key，即使混进少量废 key，下游也不会再看到 401。

### 下游会看到哪些错误码

| 状态 | `code` | 含义 | 怎么处理 |
|---|---|---|---|
| `401` | `invalid gateway token` | **下游自己的 key 错了**（只有这一种 401） | 换成 `/api/gateway/token` 里那把 |
| `503` | `gateway_keys_rejected` | 号池里的 key 被上游连续拒绝（失效或出口 IP 不白名单） | 看 `/health` 的 `pool_vs_file`，`POST /admin/reload` 或重导数据；IP 问题就换代理节点 |
| `504` | `upstream_timeout` | 上游在预算内一直没给数据（超时 / 网络故障） | 网关侧问题，跟你的密钥无关；按 `Retry-After` 重试 |
| `502` | `upstream_error` | 其它失败 | 看响应里的 `message` |
| `429` | `rate_limit_error` | 全池冷却中 / 号池为空 / 本次撞满 `RATE_TRY_LIMIT` 次 429 | 按 `Retry-After` 退避；限流类 90 秒后自动恢复 |

上游返回的 `401 Unauthorized` 不会再原样透给下游 —— 那会让人误以为自己的 token 错了。网关会先换 key 重试（`DEAD_TRY_LIMIT` 次），全试完才用 `503` 说明真实原因。

### `cache-only admission rejected…`：这不是限流，也不是你的 key

上游路由器在**副本不肯收**的时候回的就是这个（HTTP 429）：

```
cache-only admission rejected a cold, unavailable, or overloaded request (request id: …)
```

三句话拆开就是三种情况：前缀缓存不在这个副本上（`cold`）、副本下线（`unavailable`）、
或者它正忙（`overloaded`）。它跟某一把 key 的好坏没有关系 —— 换 key 命中的还是同一批副本。

以前这条路跟真 429 共用，撞一次就把那把 key 冷却 `RATE_COOLDOWN`（90s）。线上看到的就是：

- `pool_offenders` 里每个 key `cooldown_count` 六十多次；
- `/admin/pool` 的 `429` 计数两万多（`rate_limited: 21325`）；
- **下游一条错都没有** —— 内部重试全消化了。

也就是说：代价花在冷却上，问题一点没解决，统计口径还被搅成「上游在限流」。现在分开处理：

| | 真 429 | 准入被拒 |
|---|---|---|
| 谁的问题 | 出口/账号打太猛 | 那一刻没有副本愿意收这个请求 |
| key 冷却 | 是（`RATE_COOLDOWN`） | **否** |
| 计数 | `rate_limited` | `admission`（新） |
| 重试 | 换 key，最多 `RATE_TRY_LIMIT` 次 | 换 attempt，最多 `ADMISSION_TRY_LIMIT` 次，第 2 次起等 `ADMISSION_BACKOFF` 秒 |
| 记账 | —— | 仍然计进那把 key 的 `errors` / `last_error` |
| 下游 | 429 | 只有撞满次数才 429（原文透传），否则无感 |

`/admin/pool` 和 `/health` 里多了 `admission` 这个数，`/admin/diag` 的 `problems` 里也会有一条
`code=admission` 的 info（占比算给你，但它不该把 verdict 打成 degraded —— 它不代表故障）。

```json
{"pool": {"keys": 432, "available": 432, "cooling": 0, "rate_limited": 0,
          "admission": 21325, "failed": 4385}}
```

看到它占比高（线上 5.7%），该调的是上游容量/副本数，不是号池。回归测试 `gateway/test_admission.py`（20 项）。

### 上游很慢 / 卡住：为什么以前会挂 361 秒

现象是这样的：

```
502  361.80s  0  0  —  —  all keys failed: TimeoutError: The read operation timed out
```

三个问题叠在一起：

1. **上游非流式是「憋完整个回答才吐第一个字节」。** 实测（2026-12）：40k 字符的提示词 + 1500 tokens 输出，非流式响应头在 **35.6s** 才到，而流式只要 **8.3s**。也就是说 socket 读超时对非流式请求等于「生成长度上限」—— 任何超过 `UPSTREAM_TIMEOUT`（120s）的回答必被砍断。
2. **砍断之后还换 key 重试。** 3 把 × 120s = **361s**，然后回 502。下游客户端早就自己超时了，只剩网关在这儿空转。
3. **日志和实际返回不一致。** 日志固定写 `502`，实际返回的是 `504`，监控页上看到「502 + TimeoutError」会把人往错方向带。

现在的做法：

- **非流式请求改走上游流式**（`NONSTREAM_VIA_STREAM=1`）。请求体加上 `stream: true` + `stream_options.include_usage`，网关自己把 SSE 拼回一个非流式 `chat.completion`；`/v1/responses` 更省事，`response.completed` 事件里带的就是完整成品。只要上游还在吐字，读超时就不会触发。
- **等响应头和收正文分开计时。** 流式上游立刻回头，所以 `UPSTREAM_HEADER_TIMEOUT`（25s）没等到头就换下一把 key —— 这是「某把 key 的通道不通」最便宜的处理方式。头到了之后才用 `UPSTREAM_TIMEOUT`（120s）算空闲。
- **等头超时按体积放宽**（`UPSTREAM_HEADER_BPS`，默认 10KB/s）。上游的 prefill 是在发响应头**之前**做的（实测流式请求 `t_head ≈ t_first`），所以提示词越大等头越久：262KB 体 ≈ 17s，624KB ≈ 49s，1MB ≈ 58s。固定 25s 会把大请求当成「通道不通」乱换 key。
- **总预算封顶**（`UPSTREAM_DEADLINE`，240s）。每把 key 的 socket 超时都收在剩余预算之内，到点就 `504` + `Retry-After`，不会再出现 361 秒。
- **日志里写的就是真正返回的状态码。**

代价（都记日志）：

- 非流式回答由网关拼装，形状是干净的 OpenAI `chat.completion`：`content` / `reasoning_content` / `tool_calls`（按 index 分槽合并） / `finish_reason` / `usage`。上游多出来的字段（`token_ids`、`routed_experts` 之类）不会带下去。
- 上游如果无视 `stream: true` 硬回 JSON，网关照旧当非流式处理，不会出错。
- 拼不出来（一个 chunk 都没有）时自动退回非流式重发一次，不会把空回答给下游。
- 想回到老行为：`NONSTREAM_VIA_STREAM=0`。

对应的测试是 `gateway/test_timeout.py`（mock 用模型名带 `stall` 模拟「收了请求一个字节都不吐」）。

### 流式能挂多久：总预算、首字（ttft）、以及超时算谁的

前面那条 `UPSTREAM_DEADLINE` 只管「两次尝试之间」。**流一旦开始，它就没人管了** ——
线上出现过 `max 1215s` 的流式请求，就是这个洞：

- `UPSTREAM_DEADLINE` 只在重试循环入口检查（`_proxy`）；
- 响应头到了之后只 `settimeout` **一次**，那是「单次读空闲」，不是总时长；
- 更隐蔽的一层：`HTTPResponse.read(n)` 会**攒满 n 字节或 EOF 才返回**。上游每 1.2 秒吐 60 字节时，
  它一路「成功地攒」下去，socket 超时永远不触发、预算检查也永远轮不到 —— 实测预算设 3s，
  请求照样跑满 6.28s。

现在三层一起改：

1. **读改用 `read1`**（`_read_some()`）。见到一片就返回，循环回到顶上就有机会判预算。
2. **每次读之前重算剩余预算**，并把 socket 超时压到 `min(UPSTREAM_TIMEOUT, 剩余预算)` 以内。
3. **到点按截断收尾**：补 `finish_reason=length`，日志 `finish=...budget`，`stream_over_budget` 计数 +1。
   下游拿到的是 `200 + 半截内容`（HTTP 上没法反悔），但至少语义上标明「这是截断」，
   而且 `/admin/diag` 里能看见有几条、`problems` 里有一条 `stream_over_budget`。
   非流式的聚合路径（`NONSTREAM_VIA_STREAM`）撞预算时直接判失败 —— 截断的 JSON 不能当成品交出去。

**首字延迟（`ttft`）**：以前日志里只有 `seconds`，于是「p95 143s」到底是上游不开口、还是吐得慢，
事后只能猜。现在每行日志多一个 `ttft`：

| 场景 | 记的是什么 |
|---|---|
| 流式 | 第一个**带 `choices` 的**增量帧到达的时间（usage 帧、注释行不算） |
| 非流式 | 响应头到达的时间（上游是憋完才发头，所以这就是首字节） |

`/admin/diag/stats` 的 `totals` 多了 `ttft_p50` / `ttft_p95` / `ttft_max` / `ttft_sample`
（`sample=0` 表示这批日志是旧版本写的、没测到），`timeline` 每个桶也带 `ttft_p50`。
判读方法很直接：

```
总时长 143s + ttft 0.4s   → 上游接得快、吐得慢（生成长 / 上游限速），不是你这边的问题
总时长 143s + ttft 120s   → 上游迟迟不开口（排队 / 通道不通 / 大 prompt 的 prefill）
```

**超时算谁的**：以前所有异常都走 `mark_error`，于是线上 1395 把 key 的 `last_error` 全是
`The read operation timed out` —— 看着像坏了一整批，实际是一条出口链路在抖。现在分开记：

| 失败类型 | 记到哪 | 会不会冷却 key |
|---|---|---|
| 超时 / 连不上 / SSL 中断 / 客户端断开 | `neterr` + `last_net_error` | 不会 |
| 上游真回错（5xx、参数错…） | `errors` + `last_error` | 按 `COOLDOWN_CODES` |
| key 失效 / 出口 IP 被拒 | 冷却 + 拉黑计数 | 会（这个才是 key 的问题） |

`pool_offenders` 现在也按 `neterr` 排（不然一把被出口坑了 300 次的 key 会从列表里消失），
`/admin/diag` 的 `pool.neterr_total` 给出总数，`problems` 里有一条 `network_errors`。

对应测试：`gateway/test_budget.py`（预算 3s 掐掉 6s 的流、ttft 落盘、超时不进 `errors`）。

### 「没 usage」到底是谁没给

`/admin/diag/stats` 里的 `no_usage` 以前只是一个总数，四种完全不同的成因混在一起：
上游压根没给 / 流在 usage 帧之前被掐断 / 本地拼非流式时拼丢了 / 端点本来就没有。
现在每次请求都会带上一个原因（只在真拿不到 usage 时写，不污染正常行）：

| `usage_missing` | 意思 |
|---|---|
| `stream_no_usage` | 流正常结束，整条流里就没有 usage 帧（不少聚合渠道这样） |
| `stream_cut_before_usage` | 流被掐断（上游断气 / 撞总预算），usage 帧还没到 |
| `agg_no_usage` | 下游要非流式、本地拼回时上游流里没 usage |
| `body_no_usage` | 非流式响应体里本来就没有 `usage` 字段 |
| `not_applicable` | `/v1/models` 这类端点，本来就没有 usage |

查法：

```bash
curl -s "$BASE/admin/diag/stats?window=24h&group=no_usage" -H "Authorization: Bearer $KEY"
# by_group 里就是 {原因: 条数}；totals.no_usage_by 是同一份数
```

只看到 `body_no_usage` 占绝大多数 = 上游确实不给，别在自己的代码里找；
大量 `stream_cut_before_usage` = 流被掐断，去 `/admin/diag/errors` 和 `stream_over_budget` 看。

## 对外协议与并发：这一轮补的六件事

`gateway/test_scale.py` 逐条验证，跑一遍就全绿。

### 1. `/v1/*` 的跨域（以前浏览器直连必挂）

`app.py` 里有个 `do_OPTIONS`，但**单独跑 `gateway/server.py` 时根本没有这个方法**，正常响应也不带 CORS 头。浏览器里的 NextChat / OpenWebUI / LobeChat 直连 `/v1/chat/completions` 会直接被预检挡掉。

现在：`do_OPTIONS` 在 `Handler` 里（`app.py` 转调同一份），预检 `204` + `Access-Control-Allow-Origin`，并且 **JSON / 流式 / 聚合三条出站路径都补了 CORS 头**。

管理面 `/admin/*`、`/pool` **永远不开跨域**（预检直接 403）：那些接口能改模型策略、加删对外 key、把整池打进冷却，开了 `*` 等于任何网页都能跨域操作。想收紧来源用 `CORS_ORIGIN=https://chat.example.com`，设空字符串则完全关闭。

### 2. `n > 1` 的流式聚合（以前多个 choice 会被拼到一起）

非流式请求改走流式之后，网关要自己把 SSE 拼回 `chat.completion`。以前只有一个槽：`content` / `reasoning_content` / `tool_calls` 全塞进同一个 `message`，`choices` 硬编码 `index: 0`。下游要 `n=2` 时，两个候选的正文会被**串成一段**。

现在按 chunk 里的 `choice.index` 分槽累加，最后按 index 排序输出，每个 choice 保留自己的 `finish_reason`；`tool_calls` 也按 choice 分开，自动补的 id 在多 choice 时带上 choice 前缀（`call_1_0`），避免跨 choice 撞名。

### 3. 请求日志异步落盘（以前同步写文件会拖慢整机）

`ReqLog.add()` 原来在**请求线程里**做 `open / write / close`。并发一高，所有工作线程都堵在同一个文件锁和磁盘 flush 上；Docker 数据卷（bind mount / NFS）尤其明显 —— 表现是「上游很快，网关却整体变慢」。

现在请求线程只做内存累加 + `put_nowait`，由一条 `reqlog-writer` 线程攒批落盘（每 200 条或 200ms 一次）。

- `/admin/requests` 的聚合数**立刻**是对的（内存累加不等落盘）；
- 队列有界（2 万条），满了丢最旧的日志行并在 `dropped` 里计数 —— 只影响落盘审计，不影响统计；
- 退出时 `REQLOG.stop()` 把队列写完再走。

### 4. 工作线程封顶（以前并发一高就是几百个 OS 线程）

`ThreadingHTTPServer` 是「一个连接一个线程」，SSE 长连接会把这个线程占满几十秒。几百个并发流就是几百个 OS 线程，每线程约 1MB 栈，加上切换开销直接把机器拖死。

现在 `BoundedThreadingServer` 用信号量给工作线程封顶（`MAX_WORKERS`，默认 512）：

- 没到上限 → 正常起线程，和以前完全一样；
- 到上限 → accept 循环阻塞在信号量上，连接在 TCP backlog（`LISTEN_BACKLOG`，默认 256）里排队，形成**背压**而不是无限吃内存或直接拒连。

`app.py` 的 `UnifiedServer` 也继承这一份 —— 注册机 UI 和 `/v1` 共用同一个 accept 循环。`MAX_WORKERS=0` 回到老行为。

`test_scale.py` 里用 `MAX_WORKERS=2` 打 6 个慢请求：全部 200，总耗时 6.2s（= 6÷2 × 2s），证明是真排队而不是无限起线程。

### 5. 上游连接复用（以前每个请求都重新握手）

原来每个请求都 `make_conn()` 新建一条 TCP + TLS（走代理还要 CONNECT 隧道），请求结束就 `close()`。首字延迟白付 200~800ms，高并发下还会堆 `TIME_WAIT`。

先测了一件事，因为它决定值不值得做：**SSE 发完 `[DONE]` 之后，上游关不关连接？**

```
[A. stream#1] status=200 conn_hdr='keep-alive'
[A. stream#1] 读到 EOF，2682 字节
[A] socket 无数据 = 还开着
[A] SSE 之后：可复用
[A. reuse#2] status=200 bytes=796      ← 同一条 TCP/TLS 连接上第二次请求成功
```

`resp.read()` 读到 EOF 只是 **chunked body 结束**，socket 还开着。所以主力路径（流式）也能复用，连接池值得做。

现在 `ConnPool` 按 `(scheme, host, port, proxy)` 维护闲置连接，`_ConnLease` 负责「用完还回池子 / 出错关掉」：

- **只有响应体完整读完才还回去**（`_pipe_stream` 返回 `complete`、聚合把整段 SSE 读完、非流式 `resp.read()` 完）；
- 上游明确说了 `Connection: close`（`resp.will_close`）就关掉，不进池 —— 否则下一次请求会写进一条半关的 socket；
- 池子里的连接可能被对端悄悄关掉（闲置超时 / 上游重启）。这种情况 `conn.request()` 会抛异常，那里**换一条新连接重试一次**，不计入网络故障；
- 闲置超 `CONN_IDLE_TTL`（60s）或超过 `CONN_POOL_MAX`（128 条）就丢。

实测（真上游 + 真代理，8090）：

```
[models x6] 耗时 2.04s 1.11s 0.73s 1.44s 1.19s 0.94s     ← 首个 2.04s（新建），之后中位数 1.11s
[models] conn_pool hits=5 misses=1 stale=0
[chat x4] 200/1.75s 200/1.41s 200/6.77s 200/3.40s        hits+4 misses+0
[stream]  status=200 1.78s frames=14                      hits+1 misses+0
```

`/v1/models` 这种「一个来回就结束」的请求最能体现收益：**2.04s → 1.11s**，省掉的正是握手。`/health` 里的 `conn_pool` 字段可以随时看命中情况，`hits` 一直是 0 说明没复用上。

`test_scale.py` 的 `[7]` 用假连接直接验证安全阀：`will_close=True` → 关掉不进池；`will_close=False` → 进池且下一次能原样租到；`drop()` → 关掉不进池。

### 6. `Pool.acquire` 的惊群（以前一个空位唤醒所有等待者）

`release()` 用 `notify_all()`，几十个等待线程同时醒来、各自把 432 把 key 排序一遍，然后除一个之外全部白跑。等待还是固定 50ms 轮询，没人通知也在空转。

现在：

- `release()` 改 `notify(1)` —— 一个空位只可能被一个等待者拿走；
- 等待改成 `cond.wait(min(0.5, left))`，带上限当保险，万一通知丢了也能自己醒过来，不会睡死；
- 冷却 / 重载池子仍然用 `notify_all()`（那时候可能一次放出很多把 key）。

## 流式收尾：`Stream ended without finish_reason`

下游一旦报这句，**先看是谁的问题**。这不是 HTTP 层报错，也不是网关自己写的 —— 它是严格客户端在「流已经结束，但整条流里没有一条 `finish_reason` 非 null 的 chunk」时自己抛的。pi / opencode 的 `openai-completions` 那一类默认 `supportsFinishReason: true`，遇到这种流直接整次判失败，哪怕 `content` 其实已经收全了。

上游能出这种流，是因为 `finish_reason` 只在「最后一帧」出现，而有些渠道就是不发它：

```
data: {"choices":[{"delta":{"content":"1, 2, 3"},"finish_reason":null}]}
data: {"choices":[{"delta":{"content":"4, 5"},"finish_reason":null}]}
data: {"choices":[],"usage":{...}}
data: [DONE]                                  ← 到这里就结束了，一条 finish_reason 都没有
```

纯透传的网关到这里只能把问题原样交给下游。所以网关现在自己收尾（`STREAM_FINISH_FIX=1`，默认开）：

| 上游实际行为 | 网关补什么 | 下游看到 |
|---|---|---|
| 正常带 `finish_reason` | **一个字节都不动** | 和以前完全一样 |
| 内容收全了，但没 `finish_reason`，有 `[DONE]` | 补 `finish_reason: "stop"` | 正常结束 |
| **吐过 `tool_calls`**（参数已经完整） | 补 **`tool_calls`** | 工具调用会被执行 |
| **工具参数拼不成完整 JSON**（流倒是正常结束的） | 补 **`length`** | 半截参数不会被拿去执行 |
| **`completion_tokens` 顶到请求的 `max_tokens`** | 补 **`length`** | 知道被砍断了 |
| 分块正常结束，连 `[DONE]` 都没有 | 补 `stop` + `[DONE]` | 正常结束 |
| 中途断气（chunked 没收到 0 长度块就 EOF / 超时） | 补 `length` + `[DONE]` | 知道这轮不完整 |
| 半截 `tool_calls` 被打断 | 补 `length` | agent 不会拿半截参数去执行 |
| `200` 但一条 data 都没有 | 补 `stop` + `[DONE]` | 空回答，但不是坏的流 |

**不能一律补 `stop`**，这是踩过一遍才看清的：`stop` 的意思是「模型自然说完了」。补错了两头都会坏——

- 工具调用参数已经完整、只是上游没发 `finish_reason`，按 OpenAI 语义那种结尾是 `tool_calls`。补 `stop` 会让按 `finish_reason` 分流的 client（LangChain、一部分 agent 框架）**直接把这次工具调用跳过**，明明该执行的动作不执行了；反过来说，参数是**半截 JSON** 时也不能补 `tool_calls` —— 那会让下游拿着 `{"path":"a.txt","content":"AAAA` 去写文件（写一半）。网关会把分片参数拼起来试解析，拼不成就是 `length`。
- `completion_tokens` 正好等于请求里的 `max_tokens`，那内容就是被长度上限砍断的。补 `stop` 等于告诉下游「生成完了」，半截回答被当成完整结论——比让它报错更糟。

所以补什么要看证据：断流 → `length`；有 `tool_calls` → `tool_calls`；撞 `max_tokens` → `length`；其余才是 `stop`。这几个判据都在 `finish` 字段里标着（`cut` / `at-max-tokens` / `empty`），出问题一眼能看出走的是哪条。

**`n > 1` 时每个 choice 都要补到**。只补 `index: 0` 的话，客户端如果按 choice 聚合，`index: 1` 那个还是缺 `finish_reason` 的残缺结尾。补的是一条帧带多个 `choices`，不是发多条帧。

两个实现细节值得记一下，都是踩出来的：

- **补的那帧必须排在 `[DONE]` 前面**。下游一看到 `[DONE]` 就收工，补在它后面等于没补 —— 所以上游那条 `[DONE]` 会被**挂起**，等收尾时和补帧一起发。副作用是 `[DONE]` 的位置可能被挪到最后（上游在 `[DONE]` 之后又吐数据时），这对任何客户端都更正确。
- **断流时已经收到的内容要照常转给下游**。`http.client` 在 chunked 没收到终止块时抛 `IncompleteRead`，它是 `HTTPException` 不是 `OSError`，而且**已读到的字节在 `e.partial` 里**。不接住这层，下游就是白发一次请求、只拿到一句「被截断了」。

`STREAM_FINISH_ON_CUT=stop` 可以把断流也装成正常结束 —— 只在你自己接管重试时才这么用。

`/v1/responses` 的事件流不走这套（它用 `response.completed` / `response.incomplete` 收尾，形状不同），那边只保证 chunked 正常结束。

**查有没有触发**：日志里是 `[fix] /v1/chat/completions 上游流没收好（补 finish=stop）`，请求记录里 `finish` 字段非空，`GET /admin/diag/stats` 的 `totals.stream_padded` 就是「本来会被下游判失败的那批请求数」。这个数一直为 0 说明上游很干净；突然涨起来就是上游换渠道了。

### 正文里出现 `[DONE]` 会不会掐断流

答案是**看下游怎么判**，这件事能测出一个明确边界：

```js
// 规范写法：整个 data 字段的值等于 [DONE]
const data = line.slice(5).trim();
if (!data || data === '[DONE]') break;      // 安全
```

`content` 是 `"[DONE]"` 时，那一行是 `data: {"id":...,"choices":[{"delta":{"content":"[DONE]"}}]}` —— 剥掉前缀后是**一个 JSON 对象**，不等于 `[DONE]`，不触发。实测四种场合（正文恰好是 `[DONE]`、正文里讨论 `data: [DONE]`、正文含真实换行、`reasoning_content` 里出现）全部原样到达下游：

```
[8a] 正文里的 [DONE] 原样到达、流没提前断: ['[DONE]', 'after'] fr=stop   OK
```

真正会炸的是这两种糙写法：

```js
if (payload.includes('[DONE]')) break;                 // ① 包含就断
const d = line.replace(/^data:\s*/, '').trim();        // ② 剥前缀后再比较
if (!d || d === '[DONE]') break;                       //    不以 data: 开头的行也照打
```

① 正文一提到这个词就断。② 平时没事（JSON 行剥完还是 JSON），但**如果上游把 `[DONE]` 单独切成一行**，剥前缀成了空操作，`d` 就真的等于 `[DONE]` —— 断在正文中间。这种行只有一个成因：**上游发了未转义的换行**，把一条 `data:` 行切成了几行：

```
data: {"choices":[{"delta":{"content":"第一行      ← 这行 JSON 是残的
[DONE]                                              ← 成了裸行
第三行"}}]}                                          ← 也是裸行
```

网关现在把这类**裸行直接丢掉**（SSE 规范里未知字段本来就该被忽略），不转给下游：

```
[8b] 裸 [DONE] 行不透传: bare=0 fr=stop   OK
```

同时记进 `finish` 字段：

```
{"finish":"finish=stop,dropped=2,badjson=1"}
         ↑ 丢了 2 行裸行    ↑ 有 1 条 data 行拼不成 JSON（内容已缺，但流不会歪）
```

结论：**正文里出现 `[DONE]` 本身无害；有害的是下游用「包含」或「剥前缀后比较」判定，再叠加一个会吐坏 SSE 的上游。** 前者改客户端，后者网关已经兜住并留了痕。

## AI 诊断面：`/admin/diag/*`

这一组接口是给**调用方不是人**准备的：脚本、agent、另一个模型。它们拿到一个 5xx 之后没法「看一眼监控页」，只能靠猜 —— 所以这里把「现在什么状况、这类错误多少、哪把 key 在拖后腿」做成了可以直接问的接口。

设计上的三条约束：

- **全挂在 `/admin/*` 下** —— 能读到 key 掩码、出口、策略，不能裸奔（鉴权规则同 `ADMIN_TOKEN` / 对外 key）；
- **只读**。唯一例外是 `selftest?probe=1`，它真打一次上游（占一次 key 配额，且**不会**顺手冷却那把 key）；
- **每个响应都带 `next`**，告诉 AI 下一步该调什么，不用猜。

| 接口 | 用途 |
|---|---|
| `GET /admin/diag` | 总览：`verdict`（healthy/degraded/error）+ `problems` + 最近 15m/1h 流量 + 号池 + `next` |
| `GET /admin/diag/stats` | 统计：请求数/成功率/延迟分位(p50 p90 p95 p99 max)/token/缓存率，可按维度分组 + 时间分桶 + 最慢 5 条 |
| `GET /admin/diag/errors` | 报错：按 `kind` 分类、按消息归并（次数/首末时间/样本 rid）、原始行 |
| `GET /admin/diag/request?rid=` | 按 `rid` 查单条请求全过程 |
| `GET /admin/diag/bad-bodies` | 上游 serde 400 时落盘的请求体样本（`DEBUG_BODY=1` 才有） |
| `GET /admin/diag/selftest` | 自检：号池 / keys.json 一致性 / 策略可写 / 上游连通 / 对外 key / 连接池 / 日志 / 线程 |
| `GET /admin/diag/help` | 机器可读的接口清单（AI 靠它发现有什么可用） |

参数（GET 查询串和 POST JSON body 两套都收）：`window`（`5m`/`15m`/`1h`/`6h`/`24h`/`7d`/`all`）、`group`（`model`/`status`/`path`/`key`/`hour`/`none`）、`buckets`、`top`、`kind`、`status`、`model`、`rid`、`limit`、`scope`。

```bash
TOK=sk-tr-xxxx
curl -s "http://127.0.0.1:8090/admin/diag" -H "Authorization: Bearer $TOK"
curl -s "http://127.0.0.1:8090/admin/diag/errors?window=1h" -H "Authorization: Bearer $TOK"
curl -s "http://127.0.0.1:8090/admin/diag/stats?window=1h&group=key" -H "Authorization: Bearer $TOK"
curl -s "http://127.0.0.1:8090/admin/diag/selftest?probe=1" -H "Authorization: Bearer $TOK"
```

### `rid`：把下游看到的错误和日志对上

每个 `/v1` 请求都有短 id：

- 响应头 `X-Request-Id`；
- 错误体里 `error.request_id` + `error.lookup`（直接给出查询路径）；
- 请求日志里多一个 `rid` 字段。

下游自己带了 `X-Request-Id` 就沿用它的（端到端串起来）；格式不合法才自己生成。

```
$ curl -s -D- http://127.0.0.1:8090/v1/chat/completions -H "Authorization: Bearer $TOK" ...
X-Request-Id: r6f3a1b2c9d4e

$ curl -s "http://127.0.0.1:8090/admin/diag/request?rid=r6f3a1b2c9d4e" -H "Authorization: Bearer $TOK"
{"ok":true,"source":"memory","request":{...,"kind":"upstream_auth"},"hint":"上游不认这批 key：401=失效，403=出口 IP 不在白名单"}
```

### 报错分类（`kind`）

| kind | 含义 | 该动哪里 |
|---|---|---|
| `downstream_auth` | 下游 token 不对 | 用「对外 key」，不是上游 key |
| `client_gone` | 下游自己断开（499） | 网关侧无需动作 |
| `policy` | 被 `free_only` 模型白名单挡掉 | `/admin/policy` |
| `pool` | 号池无可用 key | `selftest` 的 `pool` / `keys_file` |
| `quota` | 上游额度用尽 | 换 key 或等额度 |
| `upstream_auth` | 上游 401/403 | 401=key 失效，403=出口 IP 不在白名单 / WAF / key 被禁 |
| `timeout` | 上游生成卡住 / 太慢 | 看 p99，必要时调 `UPSTREAM_DEADLINE` |
| `network` | 到上游的 TCP/TLS 故障 | `PROXY` / DNS / 出口 |
| `rate_limit` | 上游 429 | 短冷却换 key 重试 |
| `admission` | 上游副本拒收（`cache-only admission rejected…`） | 跟 key 无关；网关照常重试，占比高说明上游容量不够 |
| `shape` | 请求体形状上游不认 | `DEBUG_BODY=1` 再看 `bad-bodies` |
| `server` | 网关自身异常 | 容器日志里的 traceback |

`policy` 只认**我们自己**挡的 403：那一定带着 `model_not_allowed (free only)`。没有这两个词的
403 是上游 / 边缘拒的，归 `upstream_auth` —— 两者的排查方向正好相反（一个去查模型名，
一个去查出口 IP、WAF、key 状态）。

### 透传上游错误时，`err` 记的是上游原话

上游 400 / 500 / 403 会把原因写进体里（`top_p: Validation error: top_p must be in (0, 1]`、
`convert_request_failed`、Cloudflare 的 HTML 拦截页）。网关以前在透传路径上只记状态码，
`err` 留空，于是看板上长这样：

```json
{"message": "", "count": 25, "statuses": {"400": 25}, "kinds": {"shape": 25}}
```

25 条一模一样的空 message，拿 `rid` 去 `/admin/diag/request` 查也只有 `"err": ""` ——
上游把话说清楚了、也转给客户端了，日志却一个字没留，只能对着 column 猜。现在这三类都取上游那句：

| 上游体的形状 | 记进 `err` 的 |
|---|---|
| `{"error": {"message": ...}}` | message，末尾补 `[code]` |
| `{"message"/"msg"/"detail": ...}` | 那个字段 |
| 不是 JSON（HTML 拦截页 / 空体） | `<title>`，没有就取去标签后的前 200 字 |

顺带修掉一处：透传响应头不再带重复的 `Date` / `Server`。`send_response()` 已经按自己的实现
补过一份，再抄上游那份下游会收到两个 `Server`（`TRUnified/1.0` 和 `nginx`）。

回归测试 `gateway/test_err_log.py`（16 项）。

### 统计口径

- **默认 `scope=v1`，只统计 `/v1/*`**。管理面的失败（`/admin/*` 的 401、`/admin/diag` 自己被拒）也落在同一份 `requests.jsonl` 里，混进成功率会让人以为对外接口挂了 —— 那些是鉴权失败，不是流量失败。`scope=all` 才全看。
- 短窗口（`5m` / `15m` / `1h`）靠**回读日志尾部**（`DIAG_SCAN_LINES`，默认 20000 行），不把 `requests.jsonl` 整个吃进内存；解析结果按 `size+mtime` 缓存 `DIAG_CACHE_TTL` 秒，AI 连点几次不会把磁盘扫穿。响应里的 `log.cut=true` 表示「更早的数据没算进去」。
- **长窗口（严格超过 `ROLLUP_MIN_WINDOW`，默认 1h）改读分钟级 rollup**，见下一节 —— 因为 20000 行的上限在真实流量下连 24h 都盖不住。`window=1h` 本身仍走原始行：那是日常最常看的窗口，必须精确、必须有 `by_path`，而且不能「攒够一小时之后同一个查询突然换口径」。

```json
{"totals":{"requests":9,"ok":2,"failed":7,"success_rate":22.2,
           "p50":0.5,"p90":12.0,"p95":62.0,"p99":62.0,"max":62.0},
 "tokens":{"prompt_tokens":300,"completion_tokens":130,"cached_tokens":10,"cache_rate":3.3},
 "by_kind":{"upstream_auth":2,"timeout":1,"pool":1,...},
 "timeline":[{"at":"14:00","requests":5,"ok":1,"failed":4,"p50":0.2},...],
 "hints":["成功率 22.2%：先看 /admin/diag/errors?window=1h 里的 by_kind"],
 "next":[{"call":"GET /admin/diag/errors?window=1h","why":"按分类看失败到底出在哪一层"}]}
```

**常开，没有开关。** 关掉它的唯一结果是「出问题时没人查得到」，而那正是最需要它的时候。回归测试 `gateway/test_diag.py`（25 项）。

### 长窗口统计：分钟级 rollup（为什么 24h 以前永久不准）

线上实测：`GET /admin/diag/stats?window=24h` 永远返回

```
"requests": 20000, "log": {"cut": true, "scan_lines": 20000}
```

不是没数据，是**统计只看最近 2 万行**。24h 早就超过这个量，于是那个数字停在「扫描到的 2 万行」上，`p95` / 成功率全是那一段的切片 —— 越忙越不准，而且看不出不准。

现在多一份 `gateway/stats-rollup.jsonl`：**每一分钟一行**

```json
{"m":1797062700,"n":2,"ok":1,"fail":1,"stream":2,"cut":0,"budget":0,"padded":0,
 "no_usage":0,"sum":20.5,"mx":20.0,"tok":[200,20,220,0],
 "lat":[...直方图...],"ttft":[...],"ttft_n":1,"st":{"200":1,"500":1},
 "nu":{},"models":{"deepseek/...":{"n":2,"ok":1,...}}}
```

- **写**：请求线程只做几次 dict 自增，落盘由请求日志那条后台线程顺带做（每分钟一次），不额外占线程；
- **读**：`diag_stats` 在长窗口下直接读它，不再 tail 原始日志；
- **分位数**：固定桶直方图（`0.1 0.25 0.5 1 2 3 5 8 13 20 30 45 60 90 120 180 300 600 1200 3600` 秒），返回的是**桶的上界**。诊断够用（「p95 落在 3~5s」这种结论不会错），但它不是精确值 —— 响应里 `stats_source: "rollup"` + `approx.bucket_edges` 就是这个意思；
- **容量**：一天 1440 行、几 MB；默认留 7 天（`ROLLUP_KEEP_MIN`），启动时读文件尾部 2MB 回内存。

几个必须知道的行为：

| 情况 | 行为 |
|---|---|
| 窗口起点早于 rollup 里最早的那一分钟 | **回退原始行**（`stats_source: "raw"`）。刚上线的头一天，24h 还是会走原始行并显示 `cut: true` —— rollup 只有它自己记下的那些分钟，不 backfill 历史 |
| `window=1h` 及更短 | 固定走原始行（门槛是**严格大于** 3600s）。1h 是要精确的那个窗口，而且不能出现「攒够一小时之后，同一个查询突然换口径」 |
| `window=all` | 固定走原始行。它的语义是「日志里最早那条至今」，用 rollup 会看不见更早的历史 |
| `path=` 过滤 | 固定走原始行（rollup 没有 path 维度） |
| `group=` | 长窗口只支持 `model` / `hour` / `none`；`key` / `path` / `status` / `no_usage` 走原始行 |
| `scope=all` | 固定走原始行（rollup 只收 `/v1/*`） |

调参：`ROLLUP_MIN_WINDOW`（窗口**严格超过**这个秒数才走 rollup，默认 3600）、`ROLLUP_KEEP_MIN`（留多少分钟，默认 10080 = 7 天）、`ROLLUP_FILE`（换路径；默认跟 `REQ_FILE` 同目录的 `stats-rollup.jsonl`，这样只改请求日志路径的用法——测试、离线回放、多实例——不会把几个进程的 rollup 挤进同一个文件互相污染）。状态看 `/admin/diag` 的 `rollup` 字段（`minutes` / `written` / `earliest` / `keep_minutes`）。

回归测试 `gateway/test_rollup.py`（含端到端：注入 60 分钟历史 → 40m 窗口必须走 rollup 且数字对得上）。

### 连接说明：`GET /ai.md`

给 agent 的入口**由服务端直接吐**，不落文件、不用生成：

```bash
curl -s http://78.142.217.220:8090/ai.md          # 地址 + 密钥 + 全部接口 + 排错流程
```

网页里也有：**「AI 接入」tab**（在「OpenAI 接口」右边）直接把这份文档排版出来，带一键复制。

- 内容**实时拼**：改了 key、改了策略、换了地址，文档自动跟着变，不存在「文档过期」；
- 地址**按请求的 `Host` 头自适应**：从 `127.0.0.1:8090` 拉就写本机地址，从公网拉就写公网地址。要钉死就设 `PUBLIC_BASE`；
- 里面有**明文密钥**（`gateway/gateway_tokens.json` 里的第一个），所以它是个公开路径 —— 和 `/health` 一样不需要鉴权，agent 拉一次就能直接开始干活；
- 同一份内容也在 `/admin/diag/connect.md`（这个走鉴权）；别名 `/connect.md`。

整份文档的结构：一、最小可用（地址/密钥/base_url/两行验证）→ 二、这网关能干什么 → 三、OpenAI 兼容接口 → 四、7 个诊断接口（带参数表和响应样例）→ 五、报错分类表 → 六、排错流程 → 七、响应约定 → 八、**可以直接粘给 agent 的系统提示词**。

## key 有效期、白名单与自动续期

后端策略实测（三条互斥）：

| allow_ips | expired_time | 结果 |
|---|---|---|
| 空 | `now+30d` | **全放行，30 天**（默认走这条） |
| 含 `/24` 或更窄 | `-1` | 永久，但只放行那几个网段 |
| `0.0.0.0/1,128.0.0.0/1` | 被压成 `now+30d` | 等效全放行，仍只能 30 天 |

`0.0.0.0/0`、`/8`、单个 `/1` 会被直接拒绝（`Only keys with an IP allowlist whose rules are all /24 or narrower can be set to never expire`）。

**所以「全放行」和「永久」不能兼得**，池内统一取「全放行 + 30 天」。

一次性迁移（会把所有 key 改成 30 天 + 不绑 IP，并顺手补 ck）：

```bash
python migrate_30d.py --dry    # 先看要改哪些
python migrate_30d.py          # 执行，可断点续跑
```

老 token 会撞上「30 天从**创建时刻**起算」的上限（`now+30d > created_at+30d`），
脚本会自动改成「新建一把 key + 删掉旧的」，拿满 30 天。

### 自动续期（不用邮箱的关键）

平台给每个账号存了一份 **ck**（控制台会话：JWT + session cookie），续期时直接复用，不再走邮箱验证码。

实测寿命决定了续期周期：

| 凭证 | 寿命 |
|---|---|
| ck 里的 JWT | **7 天**（`exp - iat` 精确 604800s，且无法续期） |
| 光靠 session cookie | 无效（401，必须配 JWT） |
| 临时邮箱邮件 | 后端而定，见「临时邮箱后端」一节；最稳的是自己域名 Catch-all |

所以「等 key 快到期（29 天后）再续」是走不通的 —— 那时 ck 和邮箱都没了。
正确做法：**每 6 天用 ck 换一把新的 30 天 key**，周期压在 JWT 寿命内，形成不断链的循环。

```
RENEW_BEFORE=6       # 剩 ≤6 天就续（必须 <7）
RENEW_DAYS=30        # 新 key 的有效期
RENEW_INTERVAL=7200  # 每 2 小时扫一次
```

续期成功后会删掉账号下的旧 token，避免堆积。

```bash
python accounts.py status     # 每个账号 key/ck 剩余天数
python accounts.py renew      # 手动跑一轮续期
python accounts.py capture     # 给老账号补存 ck
```

### 密码登录（ck 死了也能续）

ck 一过期，原来的兜底只有「邮箱验证码」。现在多了一条：**邮箱 + 密码**。

接口是从前端 `LoginModal` chunk 里扣出来的（`mutationLogin` 是企业版，个人版走的是这个）：

```graphql
mutation builderLogin($account: String, $password: String, $deviceId: String,
                      $loginMethod: LoginMethod, $verificationCode: String) {
  builderLogin(account: $account, password: $password, deviceId: $deviceId,
               loginMethod: $loginMethod, verificationCode: $verificationCode) {
    result status data { token isNewUser language }
  }
}
```

关键结论，实测出来的：

| 情形 | 结果 |
|---|---|
| 光有密码、**新** `deviceId` | `NEED_LOGIN_VERIFICATION` / `status 1005`「Email verification is required.」 |
| 密码 + 邮箱验证码（`purpose:"LOGIN"`） | `SUCCESS`，拿到 JWT → 换 ck |
| **同一个 `deviceId` 再来一次，只要密码** | `SUCCESS`，不问验证码 |

也就是说 **`deviceId` 是一次性信任凭证，密码是长期凭证**：第一次登录过一次邮箱码之后，
这台「设备」就被记住了，之后续期只凭密码。

所以 `deviceId` 必须按账号固定并落盘 —— 存进账号记录的 `device_id` 字段，跟着导出/导入走。
丢了（或换机器不带它）就得重新收一次邮箱验证码。`login_devices.json` 是它的本地缓存。

登录顺序（`accounts.session_for`）：

```
1. ck 还活着          → 直接复用，最快，一次请求
2. 密码 + 已受信 deviceId → 免验证码，不用碰邮箱   ← 新增
3. 密码 + 邮箱验证码     → 需要邮箱能读信
4. 纯邮箱验证码(EMAIL_CODE) → 连密码都不需要，只要邮箱能读信
```

```bash
python tr_login.py k2223anad9@olipii.com     # 走一遍，打印新 ck 和 deviceId
python tr_login.py --dead                    # 批量刷新 ck 已过期的账号，结果写回 keys.json
```

两个真实限制：

- **老账号救不回来**。那 310 个号在 temp-mail.io 上，邮箱早过期、域名也拉黑了 —— 第 3、4 步都需要
  收得到信，收不到就卡住。它们只能靠 ck 还活着续期（所以服务别停超过 7 天）。
- `builderLogin` **不会自己发验证码**。前端是另调 `mutationSendEmailVerificationCode(purpose:"LOGIN")`
  的（要 go-captcha 滑动+ `captchaPoint`），代码里复用了注册那套 `send_email_code(email, "LOGIN")`。

只用密码的路径跑通记录（2026-11-29，测试号 `b57jhgrty7eb@mailnesia.com`）：

```
密码登录  deviceId=02e984f7…
纯密码登录成功（deviceId 已受信，没要验证码）
/api/token/ HTTP 200
ck: jwt=eyJhbGciOiJIUzI1NiIs… exp=2026-12-06 23:27
```


## 临时邮箱后端（域名被拉黑怎么办）

2026-11 起 `tokenrouter` 开始**按邮箱域名**拒收一次性邮箱：

```
This email domain is not supported. Please sign up with a common email provider such as Gmail or Outlook.
```

原来用的 `temp-mail.io` 的 API 其实**一直活着**，是它的域名（`lnovic.com` / `ooynib.com` /
`ruutukf.com` / `olipii.com`）全被拉黑了，所以表现为「注册发不出码」。

关键点：这句报错是个**免费的域名探针** —— 发码失败回什么错误，就说明这个域名收不收。
不用真的建邮箱、也不用真收到信，就能批量测域名。

### 实测结果（2026-11-29 全量复测）

用 `_domainprobe.py` 拿报错当探针扫了 15 个域名，结论：

| 序 | 域名 | 后端 | 读信 | 域名校验 | 真实收码 |
|---|---|---|---|---|---|
| 1 | `mailnesia.com` | `mailnesia` | 仅地址 | ✅ | ✅ **~4s（最快）** |
| 2 | `mailto.plus` | `tempmail_plus` | 仅地址 | ✅ | ✅ ~13s |
| 3 | `aluminico.com` | `temp_mail_org` | 需 token | ✅ | ✅ ~8s |
| 4 | `bankours.com` | `temp_mail_org` | 需 token | ✅ | ✅ |
| 5 | `dcodesign.com` | `temp_mail_org` | 需 token | ✅ | ✅ |
| 6 | `epaiy.com` | `temp_mail_org` | 需 token | ✅ | ✅ |
| 7 | `gotypes.com` | `temp_mail_org` | 需 token | ✅ | ✅ |
| 8 | `jobkeeping.com` | `temp_mail_org` | 需 token | ✅ | ✅ |
| 9 | `linuzer.com` | `temp_mail_org` | 需 token | ✅ | ✅ |
| 10 | `guerrillamailblock.com` | `guerrilla` | 需 token | ❌ **已拉黑** | — |

**当前可用 9 个域名。** 已拉黑、不要再用：

```
guerrillamailblock.com   tanpony.com   gmeenramy.com   bwmyga.com
lnovic.com   ooynib.com   ruutukf.com   olipii.com   euploading.com(mail.tm)
```

两条容易踩的坑：

- `sharklasers.com` / `guerrillamail.info` 这两个域名**域名校验是过的**，但 guerrilla 的 6 个前端
  （`api.guerrillamail.com`、`www.sharklasers.com`、`guerrillamail.info`、`grr.la` …）的 `ajax.php`
  **一律只发 `@guerrillamailblock.com`**，加 `site=` 参数不生效、给错值还 400。所以 guerrilla 这条
  后端等于废了 —— 代码里它的 `domains` 只写 `guerrillamailblock.com`，被拉黑就整条跳过，不白试。
- 310 个历史账号全在 temp-mail.io 域名上（`tanpony` / `gmeenramy` / `bwmyga` / `lnovic` / `ooynib` /
  `ruutukf` / `olipii` 七个），**这些域名现在全部被拒** —— 老号只能靠 `ck` 还没过期来续期，
  想用新邮箱接续期是接不上的。

### 怎么选邮箱（决策顺序）

1. **续期兜底优先 `address_only` 的后端**：`mailnesia` / `tempmail_plus` 只要地址就能读信。
   `accounts.py` 续期时手里只有地址、没有建箱 token，只有这两个能兜住；
2. **域名数量 = 抗拉黑能力**：`temp_mail_org` 有 7 个域名，单域名被封不影响它，但它的建箱接口
   `429 Too Many Request` 很凶，连续建几个就冷却，所以放后面当「域名池」；
3. **别把鸡蛋放一个域名**：所以默认顺序是 `mailnesia → tempmail_plus → temp_mail_org → guerrilla`；
4. **长期方案是自己域名 Catch-all**，见本节最后。

已丢弃的候选：`dropmail.me`（`legacy_token_disabled`）、`tempmail.lol`（2026-11-26 起建箱要账号）、
`1secmail`（服务已停）、`maildrop.cc` / `ethereal.email`（域名过校验但 120–150s 收不到码）。

### 设计

`mailapi.py` 一个文件搞定，无第三方依赖：

1. **按 `MAIL_ORDER` 顺序降级**，某个后端 429 / 连不上就冷却 10 分钟跳到下一个；
   （注意：只有限流和网络错误才冷却，代码/解析异常不会把后端拉黑 10 分钟）
2. **域名黑名单记忆**：被 tokenrouter 拒过的域名记进 `mail_sessions.json`，30 天内不再选，
   不再浪费发码配额（发码是有 IP 配额的，见下一节）；
3. **建箱时躲开黑名单**：`temp_mail_org` 抽到拉黑域名会重抽最多 5 次；guerrilla 只会发一个域名，
   被拉黑就直接跳过整条后端；
4. **建箱上下文落盘**：`temp_mail_org` 读信要 token，重启/迁移后靠这份记录仍能读；
5. **`address_only` 后端优先做续期兜底**：`mailnesia` / `tempmail_plus` 只要地址就能读信 ——
   `accounts.py` 续期时手里只有地址，没有建箱时的 token，只有这两个能兜住；
6. 注册时「建箱」和「发码」绑在一起（`acquire_and_send`），因为域名是否被拉黑要发了才知道，
   被拒就自动换后端换域名重试。

```bash
python mailapi.py domains             # 列出所有可用域名 + 拉黑状态（最常看这个）
python mailapi.py status              # 后端 / 冷却 / 黑名单状态
python mailapi.py test                # 每个后端真建一个箱验证（会标出是否降级）
python mailapi.py read xx@mailnesia.com   # 直接读某个邮箱
python mailapi.py block bad.com       # 手动拉黑域名
python mailapi.py unblock mailto.plus # 手动解除黑名单
python mailapi.py up                  # 清掉后端冷却
```

`domains` 输出长这样：

```
 #  域名                      后端              读信方式      状态
 1  mailnesia.com           mailnesia       仅地址       可用
 2  mailto.plus             tempmail_plus   仅地址       可用
 3  aluminico.com           temp_mail_org   需token    可用
 ...
10  guerrillamailblock.com  guerrilla       需token    已拉黑

可用 9 / 10
顺序: mailnesia -> tempmail_plus -> temp_mail_org -> guerrilla   (MAIL_ORDER 可改)
```

环境变量：

```bash
MAIL_PROVIDER=mailnesia     # 只优先用某个后端（不是硬锁，挂了照样降级）
MAIL_ORDER=mailnesia,tempmail_plus,temp_mail_org,guerrilla   # 调整顺序（默认就是这个）
```

页面 `GET /api/mail` 返回同一份状态。

### 最稳的方案：自己的域名 Catch-all

实测 `xmser.ru` 这类**自有域名是放行的**（`mail.xmser.ru` 未测）。临时邮箱域名迟早会被加进
黑名单，只有自家域名的 Catch-all 不会：

1. 域名 MX 指向任意收信服务（Cloudflare Email Routing 转发到 Gmail 免费）；
2. 用 Gmail 的 IMAP 应用专用密码读信（无限保留，不像免费临时邮箱 1 天就清）；
3. 把读信逻辑加进 `mailapi.py` 的 `PROVIDERS` 即可，接口只有 `create()` / `read()` 两个方法。

这样续期链条的寿命就不再受「临时邮箱保留几天」限制。

## 出口 IP 轮换（关键机制）

后端对**账号相关操作**按 IP 记账，跟验证码对错无关：

| 触发点 | 报错 |
|---|---|
| `mutationSendEmailVerificationCode` | `Too many accounts attempted from this IP, try again later` |
| `emailRegister` / `builderLogin` | `Too many verification attempts, try again later` |

实测判据：拿**新邮箱 + 故意错误的验证码**打 `emailRegister`，如果返回的还是 `Too many verification attempts`，说明是 IP 闸门而不是码错了。

所以每个落地 IP 能开的号有限，必须轮换。`tr_rotate.py` 负责：

1. 经 mihomo 命名管道（`\\.\pipe\verge-mihomo-production-*`）切换 Clash 节点；
2. 探测新出口 IP，把被限流的 `/24` 记进 `ip_state.json`，冷却 6 小时内不再选；
3. 注册/续期任务开跑前 `ensure_clean()`，被限流就换；跑完 `restore_home()` 回到
   `HOME_NODE`（默认 `🇰🇷 韩国-2` / `211.173.70.0/24`，可用环境变量覆盖，
   老 key 的白名单都覆盖它，号池不会因为换 IP 掉线）。

### 找节点为什么要「带记忆」

早期版本每个任务结束都回香港，而香港一旦在封禁期（6 小时），下一个任务又得从头扫一遍 ——
一次扫 3~4 分钟，10 个账号就是半小时纯浪费。现在的四条规则：

| 规则 | 作用 |
|---|---|
| 家节点被封就**不回归** | 保持刚验证好的出口，不在「回去→再出来」之间来回折腾 |
| 队列里还有任务就**不回归** | 整个批次待在同一个出口，只有批次收尾才回家 |
| 按 `egress_map.json` 的已知映射**先跳过被封段** | CF-443 / CF-2053 / 电信私优 / 移动私优 都在 `107.172.55.0/24`，不用一个个切过去才发现 |
| 探测不到的节点记 `dead` **1 小时** | 美国-1 那种挂掉的节点，第一次 10s，之后直接跳过 |

扫节点时会顺手把 `node → /24` 写回 `egress_map.json`（`_remember`），越跑越准。
探测也从「3 轮 × 3 站点 × 12s」改成「1 轮 × 2 站点 × 5s」——死节点从 95s 降到 10s。

实测效果：

```
第1次 rotate（边跑边学）  13.3s   → 日本-1
第2次 rotate              1.8s   → 日本-2
第3次 rotate              2.3s   → 日本-1
（改造前：210s，且每个账号都重来一次）
```

2 个账号的批次现在 **79 秒**跑完，之前是 3~4 分钟/个。

```bash
python tr_rotate.py status     # 当前节点 / 出口 / 各段限流状态
python tr_rotate.py rotate     # 手动换到一个干净落地
python tr_rotate.py clear      # 清空限流记账
python clash_pipe.py groups    # 列出代理组
python clash_pipe.py ls PROXY  # 列出 PROXY 组所有节点
```

实测可用的独立落地：扫一遍 55 个节点就拿到 **30 个互不相同的 /24**（美国/日本/新加坡/德国/香港/台湾/韩国/法国/荷兰/意大利…），
结果落在 `egress_map.json`，`tr_rotate` 启动时自动合并，轮换池变成 35 个节点。

```bash
python clash_scan_more.py 55   # 扫描节点，扩充 egress_map.json
```

多网段的意义：账号相关操作的限流是**按 IP 记**的，一个网段能开的号/能登录的次数有限。
实测同一网段连续登录 4–5 个账号后就会触发 `Too many verification attempts`，换网段立刻恢复。
另外 `mutationSendEmailVerificationCode` 和 `builderLogin` 是两个独立计数器 ——
出现过「发码成功但登录被拒」的组合。

## 容错

- `Console.call` / `http()` 传输层失败自动重试 3 次，仍失败抛 `TransportError`
- worker 对 `TransportError` 整体重试 2 次，**不切节点**（抖动不是被封）
- 「控制台会话 → 建 key → 验证」单独重试：账号已经建好了，不能因为一次断流白扔
- 体检遇到传输层故障、或 403 `Forbidden`（出口 IP 不在白名单）**都不冷却 key**，只记日志
- 真的白扔了（账号在但 key 没拿到）用 `python salvage_key.py <email>` 补建

## 已知状态

- 号池由 `keys.json` 决定，具体数量看 `/api/openai` 或 `/admin/pool`（会随注册/续期变）
- 每把 key 默认 30 天 + `allow_ips=""` 全放行 + 带 ck，到期前 6 天自动换新
- 被关掉的账号（`disabled`）不进号池、不参与续期，随时可在 UI 里启用
- 所有 key 余额 `$0.00`：`/v1/models` 正常，但付费模型会 `403 insufficient_user_quota`
  （该 key 冷却 24h）；**free 模型可用且不耗额度**，所以网关默认只放行 free
- 邮箱验证码有三条限流：按邮箱（实测 15 封/天后锁，换 IP 和换 purpose 都无效）、
  按 IP 的账号配额、按 IP 的验证次数
- 单号耗时实测 **45–90s**（含换 IP），cap.js PoW 占 8–18s 是大头；
  同一出口被限流时靠断点续跑只换 IP、不重头来，额外开销约 5s
- 一个网段大约能开 **5~6 个号**，之后会在 `register` 处撞 `Too many verification attempts`
- 临时邮箱域名会被 `tokenrouter` 陆续拉黑（2026-11-29 复测：`temp-mail.io` 全线、`mail.tm` 的
  `euploading.com`、以及 `guerrillamailblock.com` 都已废）。`mailapi.py` 会自动跳过黑名单域名
  并换后端，但**域名黑名单是平台在更新的**，想随时核对就跑 `python mailapi.py domains`，
  长期得靠自有域名 Catch-all，见「临时邮箱后端」一节
- 风险提示：ck 链条一旦断掉（服务停摆 >7 天），续期就只能靠邮箱。老账号用的是
  `temp-mail.io` 域名，那些邮箱早就过期且域名已拉黑 —— 这批号续期只能等 ck 还在的时候做，
  一旦 ck 过期就救不回来了。新注册的号用 `mailnesia` / `tempmail_plus` 这类
  「只凭地址就能读信」的后端，重启和迁移后仍可续期。
