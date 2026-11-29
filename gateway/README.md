# TokenRouter 号池网关（OpenAI 协议）

把 `keys.json` 里的多个 TokenRouter key 组成号池，对外暴露标准 OpenAI 接口。

```
客户端 ──OpenAI 协议──▶ 网关 :8800 ──Bearer <池内 key>──▶ api.tokenrouter.com
                          │
                          ├─ 每 key 最多 10 并发（信号量）
                          ├─ 429 → 该 key 冷却 86400s，请求自动换 key
                          └─ 冷却状态落盘，重启继续生效
```

## 启动

```bat
start_gateway.cmd
:: 或
python gateway\server.py 8800
```

默认读上层 `keys.json`（`{"keys":[{"api_key":"..."}]}`，也支持纯字符串数组）。

## 客户端接入

```python
from openai import OpenAI
c = OpenAI(base_url="http://127.0.0.1:8800/v1", api_key="whatever")
c.chat.completions.create(model="tencent/hy4-flash",
                          messages=[{"role": "user", "content": "hi"}],
                          stream=True)
```

```bash
curl http://127.0.0.1:8800/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"tencent/hy4-flash","messages":[{"role":"user","content":"hi"}]}'
```

下游的 `Authorization` 不参与鉴权（除非设了 `GATEWAY_TOKEN`），真正用哪个 key 由池决定。

## 路由

| 路径 | 说明 |
|---|---|
| `/v1/*` | 全量透传（chat/completions、models、embeddings、responses…），SSE 流式支持 |
| `/pool` | 监控页（每 3s 刷新） |
| `/admin/pool` | 池状态 JSON |
| `/admin/cooldown` | `{"key":"sk-xxx","seconds":0}` 解除；`seconds=3600` 手动冷却；不传 key 则作用于全部 |
| `/admin/reload` | 重新读 keys.json（热加载） |
| `/health` | 健康检查 |

## 配置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `PORT` / `HOST` | 8800 / 127.0.0.1 | 监听地址 |
| `UPSTREAM` | https://api.tokenrouter.com | 上游 |
| `KEY_LIMIT` | 10 | 每 key 最大并发 |
| `COOLDOWN` | 86400 | 触发冷却后的秒数（一天） |
| `COOLDOWN_CODES` | `429,insufficient_user_quota` | 触发冷却的错误：HTTP 状态码或响应里的 error.code |
| `PROXY` | 空 | 走代理（`http://127.0.0.1:7897`），**key 带 allow_ips 时必须与白名单同出口** |
| `GATEWAY_TOKEN` | 空 | 设置后下游必须带 `Authorization: Bearer <它>` |
| `KEYS_FILE` / `STATE_FILE` | keys.json / gateway/pool_state.json | 池与冷却状态 |

## 调度与冷却

- 选 key：跳过冷却中的，按「在飞请求数最少」优先，信号量拿不到就等（0.05s 轮询，总超时 120s）
- 429：立刻 `cooldown_until = now + COOLDOWN`，当前请求换下一个 key 重试（最多等于池大小次）
- 401/403 且命中 `COOLDOWN_CODES`（默认 `insufficient_user_quota` 余额不足）：同样冷却，避免反复打废 key
- 所有 key 都在冷却 → 立刻返回 `429` + `Retry-After: <最早恢复秒数>`（不会干等）
- 所有 key 都失败但拿到了上游响应 → 把上游原始状态码/响应体透传给客户端，不吞错
- 冷却状态写 `pool_state.json`，重启后继续生效；`/admin/cooldown {"seconds":0}` 一键清空

## 自测

```bash
python gateway\test_gateway.py
```

用本地 mock 上游验证：90 并发下每 key 峰值恰好 10、429 key 进入 86398s 冷却、冷却后自动切换、SSE 流式、模型列表、手动解除冷却。

实测输出：

```
[2] 90 并发请求，1.9s，状态分布 {200: 90}
[4] mock 侧每 key 统计：
     sk-aaaa1111    peak=10  requests=30  429=0  OK
     sk-bbbb2222    peak=10  requests=30  429=0  OK
     sk-cccc4444    peak=10  requests=30  429=0  OK
     sk-rate3333    peak=0   requests=0   429=3  OK
[5] 429 冷却：1 个 key 冷却中，rate key 命中=True，剩余≈86398s
==== 结论： 全部通过 ✅ ====
```
