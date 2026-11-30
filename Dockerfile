#
# TokenRouter 一体化服务：注册机 UI + 号池网关，单端口 8090。
# 只用 Python 标准库，外加注册流程需要的 numpy / Pillow 和 cap.js 用的 node。
#
#   docker build -t tokenrouter:latest .
#   docker run -d --name tokenrouter -p 8090:8090 -v $PWD/data:/data tokenrouter:latest
#
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONIOENCODING=utf-8 \
    PIP_NO_CACHE_DIR=1 \
    DATA_DIR=/data \
    PORT=8090 \
    HOST=0.0.0.0 \
    TZ=Asia/Shanghai

WORKDIR /app

# nodejs：cap.js 的 instrumentation 算术要跑一段 JS
# tini：PID 1 转发 SIGTERM，docker stop 能干净退出
# ca-certificates：上游是 https
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      nodejs tini ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/*

# 滑动验证码要读图片：numpy + Pillow（manylinux wheel，不用编译器）
RUN pip install --no-cache-dir numpy pillow

# 代码（只读），数据全部在 /data
# 注意：mailapi.py 被 tokenrouter_register / tr_login import，必须一起 COPY，
# 否则镜像能建起来但容器一启动就 ImportError。
COPY app.py accounts.py tokenrouter_register.py mailapi.py tr_rotate.py tr_login.py clash_pipe.py backfill_stats.py ./
COPY gateway/ ./gateway/
COPY webui/ ./webui/
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

RUN useradd -m -u 10001 -s /usr/sbin/nologin tr \
 && mkdir -p /data/gateway \
 && chown -R tr:tr /data \
 && chmod +x /usr/local/bin/docker-entrypoint.sh \
 && rm -rf /app/__pycache__ /app/gateway/__pycache__ /app/webui/__pycache__ \
 # 兜底：本地跑过就把这些落在代码目录里，绝不能烤进镜像
 && rm -f /app/webui/auth.json /app/gateway/gateway_tokens.json \
          /app/gateway/policy.json /app/gateway/requests.jsonl \
          /app/gateway/pool_state.json \
          /app/gateway/mock_upstream.py /app/gateway/test_gateway.py

# 故意不以 USER tr 启动：入口脚本要以 root 修正 bind mount 的属主，
# 再 setpriv 降权到 tr 运行。直接用 USER tr 会在宿主机 root 拥有的 ./data 上写不进去。
VOLUME ["/data"]
EXPOSE 8090

# /health 走网关分支，不需要登录
HEALTHCHECK --interval=30s --timeout=5s --start-period=25s --retries=3 \
  CMD python -c "import os,urllib.request;urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8090')+'/health',timeout=4)"

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/docker-entrypoint.sh"]
CMD ["python", "app.py"]
