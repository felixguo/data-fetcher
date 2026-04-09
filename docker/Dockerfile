# Dockerfile - 线上业务镜像
# 基于基础镜像，打包业务代码
# 构建命令（从项目根目录执行）：
#   docker build -f docker/Dockerfile -t 10.0.1.100:5000/data-fetcher:0.0.1 .

FROM 10.0.1.100:5000/data-fetcher-base:latest

WORKDIR /app

# 拷贝业务代码
COPY core/ ./core/
COPY providers/ ./providers/
COPY writers/ ./writers/
COPY config/ ./config/
COPY main.py .

RUN mkdir -p /app/logs

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import sys; sys.exit(0)" || exit 1

CMD ["python", "main.py"]
