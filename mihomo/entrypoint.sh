#!/bin/sh
# 渲染 mihomo 配置：把订阅地址等占位符替换进去，然后交给 mihomo 启动。
#
# 必填：SUBSCRIPTION  机场订阅链接（clash 格式）
# 可选：CLASH_SECRET  控制端口 secret，默认 set-your-secret
#       BEST_GROUP    自动选优组名，默认「优质节点」
#       SUB_INTERVAL  重新拉订阅的秒数，默认 3600
#
# 订阅链接里常有 & 和 ?，用 sed 替换会被当成分隔符，所以用 awk 做纯字符串替换。
set -e

TPL=/etc/mihomo/config.template.yaml
OUT=/root/.config/mihomo/config.yaml
DATA=/root/.config/mihomo

mkdir -p "$DATA/providers"
mkdir -p /etc/mihomo

# 允许把模板挂到 /etc/mihomo 之外（compose 里挂的是 ./mihomo）
if [ ! -f "$TPL" ]; then
  TPL="$(dirname "$0")/config.template.yaml"
fi

if [ -z "$SUBSCRIPTION" ]; then
  echo "[!] 没有设置 SUBSCRIPTION，mihomo 无法拉订阅。"
  echo "    在 .env 里写 SUBSCRIPTION=https://.../sub?token=xxx 再启动。"
  exit 1
fi

CLASH_SECRET="${CLASH_SECRET:-set-your-secret}"
BEST_GROUP="${BEST_GROUP:-优质节点}"
SUB_INTERVAL="${SUB_INTERVAL:-3600}"

awk -v sub="$SUBSCRIPTION" -v sec="$CLASH_SECRET" \
    -v grp="$BEST_GROUP" -v iv="$SUB_INTERVAL" '
  {
    gsub(/\$\{SUBSCRIPTION\}/, sub)
    gsub(/\$\{CLASH_SECRET\}/, sec)
    gsub(/\$\{BEST_GROUP:-优质节点\}/, grp)
    gsub(/\$\{BEST_GROUP\}/, grp)
    gsub(/\$\{SUB_INTERVAL:-3600\}/, iv)
    print
  }' "$TPL" > "$OUT"

echo "[*] 配置已渲染：$OUT"
echo "[*] 订阅：$(echo "$SUBSCRIPTION" | cut -c1-48)..."
echo "[*] 自动选优组：$BEST_GROUP  订阅刷新：${SUB_INTERVAL}s"

exec /mihomo -d "$DATA" -f "$OUT"
