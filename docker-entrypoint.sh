#!/bin/sh
# 容器启动入口：以 root 修正数据目录所有权，再降权到 tr（uid 10001）跑应用。
#
# 为什么需要这一步：./data 作为 bind mount 时，宿主机上的目录通常属于 root
# （或执行 mkdir 的那个用户），容器里的应用跑在非 root 下就写不进去 ——
# 表现是设密码 / 存 key / 保存缓存比例直接报 PermissionError，早先版本甚至静默
# 断连变成 502 Bad Gateway。
#
# 注意：只检查 $DATA 是不够的。`-v ./data:/data` 会把镜像里 chown 过的 /data
# 整个盖掉，宿主机上可能 $DATA 可写、$DATA/gateway 却是 root:root 755 ——
# 于是 policy.json / gateway_tokens.json / requests.jsonl 全都写不进去，
# 而顶层检查是过的，chown 被跳过。所以这里逐个检查应用真正要写的子目录。
set -e

DATA="${DATA_DIR:-/data}"
APP_UID=10001
APP_USER=tr

need_fix() {
    # $1 = 目录；能建文件就算可写
    [ -d "$1" ] || return 0
    su -s /bin/sh -c "touch '$1/.wtest' && rm -f '$1/.wtest'" "$APP_USER" 2>/dev/null && return 1
    return 0
}

if [ "$(id -u)" = "0" ]; then
    mkdir -p "$DATA/gateway" 2>/dev/null || true
    bad=""
    for d in "$DATA" "$DATA/gateway"; do
        if need_fix "$d"; then
            bad="$bad $d"
        fi
    done
    if [ -n "$bad" ]; then
        echo "[*] 这些目录对容器用户 $APP_USER($APP_UID) 不可写:$bad" >&2
        echo "    修正所有权 -> $APP_USER:$APP_USER" >&2
        chown -R "$APP_USER:$APP_USER" "$DATA" 2>/dev/null || \
            echo "[!] chown 失败：检查挂载是否只读（:ro 改不了属主），或宿主机执行 sudo chown -R $APP_UID:$APP_UID ./data" >&2
        # chown 完再验一次，别让「修过了但没生效」继续静默
        still=""
        for d in "$DATA" "$DATA/gateway"; do
            if need_fix "$d"; then
                still="$still $d"
            fi
        done
        if [ -n "$still" ]; then
            echo "[!] 仍然不可写:$still" >&2
            echo "    /health 里的 policy_writable / policy_dir_writable 会是 false，" >&2
            echo "    页面保存缓存比例会返回 500。修法：宿主机 sudo chown -R $APP_UID:$APP_UID ./data" >&2
        fi
    fi
    exec setpriv --reuid="$APP_USER" --regid="$APP_USER" --clear-groups "$@"
fi

# 已经是非 root（例如 docker run --user 10001）——只能自己检查并提示
for d in "$DATA" "$DATA/gateway"; do
    if [ -d "$d" ] && ! ( touch "$d/.wtest" 2>/dev/null && rm -f "$d/.wtest" ); then
        echo "[!] $d 对当前用户（uid=$(id -u)）不可写，保存缓存比例会失败" >&2
        echo "    宿主机执行 sudo chown -R $(id -u):$(id -g) ./data" >&2
    fi
done
exec "$@"
