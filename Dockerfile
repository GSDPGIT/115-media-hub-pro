ARG PYTHON_IMAGE=python:3.12.13-slim-bookworm
FROM ${PYTHON_IMAGE}

ARG APP_VERSION=dev
LABEL org.opencontainers.image.title="115-media-hub-pro" \
      org.opencontainers.image.version="${APP_VERSION}" \
      org.opencontainers.image.description="FastAPI media automation hub for 115, Emby 302, Danmu, AI Subtitles and Blu-ray ISO streaming" \
      org.opencontainers.image.source="https://github.com/GSDPGIT/115-media-hub-pro"
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_ROOT_USER_ACTION=ignore \
    PYTHONUNBUFFERED=1 \
    UVICORN_ACCESS_LOG=0

WORKDIR /app

# 安装轻量中文字体，确保封面大师与海报通知卡片在容器内渲染中英文字体不出现乱码方框
RUN apt-get update && apt-get install -y --no-install-recommends fonts-wqy-microhei \
    && rm -rf /var/lib/apt/lists/*

# 先安装依赖，最大化 Docker 层缓存；uvicorn[standard] 会启用 uvloop/httptools 的二进制轮子。
COPY requirements.txt .
RUN pip install --prefer-binary -r requirements.txt

# 只复制运行所需文件，避免本地预览、备份、设计稿进入镜像。
COPY app ./app
COPY static ./static
COPY templates ./templates
COPY main.py 115-magnet-helper-webhook.user.js ./
COPY version.json ./

RUN groupadd -g 10001 appgroup \
    && useradd -u 10001 -g appgroup -m -s /usr/sbin/nologin appuser \
    && mkdir -p /app/config /app/strm /app/logs /app/storage \
    && chown -R appuser:appgroup /app

USER appuser

# 构建期同时执行语法编译与真实冷启动导入门禁，缺失任何生产依赖立即阻断镜像构建
RUN python -m compileall -q app main.py \
    && python -c "import main; assert main.app is not None"

EXPOSE 18080

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:18080/login', timeout=4).read()" || exit 1

# 启动（默认关闭 access log，避免轮询接口刷屏；可通过 UVICORN_ACCESS_LOG=1 开启）
CMD ["sh", "-c", "if [ \"${UVICORN_ACCESS_LOG:-0}\" = \"1\" ]; then exec python -m uvicorn main:app --host 0.0.0.0 --port 18080; else exec python -m uvicorn main:app --host 0.0.0.0 --port 18080 --no-access-log; fi"]
