#!/bin/sh
# 容器启动入口：以 root 修正数据目录所有权，再降权到 tr（uid 10001）跑应用。
#
# 为什么需要这一步：./data 作为 bind mount 时，宿主机上的目录通常属于 root
# （或执行 mkdir 的那个用户），而容器里的应用跑在非 root 下就写不了 ——
# 表现是设密码 / 存 key 直接报错，早先版本甚至静默断连接变成 502 Bad Gateway。
set -e

DATA="${DATA_DIR:-/data}"

if [ "$(id -u)" = "0" ]; then
    mkdir -p "$DATA/gateway" 2>/dev/null || true
    if ! su -s /bin/sh -c "test -w '$DATA'" tr 2>/dev/null; then
        echo "[*] 数据目录 $DATA 对容器用户不可写，修正所有权 -> tr(10001)" >&2
        chown -R tr:tr "$DATA" 2>/dev/null || \
            echo "[!] chown 失败：检查挂载是否只读（:ro 改不了属主）" >&2
    fi
    exec setpriv --reuid=tr --regid=tr --clear-groups "$@"
fi

# 已经是非 root（例如 docker run --user 10001）——直接跑
exec "$@"
