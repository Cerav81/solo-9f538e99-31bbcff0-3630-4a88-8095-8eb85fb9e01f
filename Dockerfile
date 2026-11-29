FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts

# 中继控制面（FastAPI /docs）
EXPOSE 8000
# 中继 NTP UDP
EXPOSE 11123/udp
# 模拟上游 NTP UDP 与控制面（上游容器用）
EXPOSE 11001/udp 9001

# 健康检查：中继与上游都提供 /health（中继 CONTROL_PORT=8000，上游 900x）
HEALTHCHECK --interval=5s --timeout=2s --start-period=5s --retries=10 \
  CMD python -c "import os,urllib.request;p=os.environ.get('CONTROL_PORT','8000');urllib.request.urlopen(f'http://127.0.0.1:{p}/health',timeout=1.5)"

ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "-m", "app"]
