FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    BERTH_INDEX_HOST=0.0.0.0 \
    BERTH_INDEX_PORT=8000 \
    BERTH_INDEX_DB_PATH=/data/berth_slot_index.db \
    BERTH_INDEX_CONFIG_PATH=/app/configs/terminal_index_cfg.json

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

RUN mkdir -p /data

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)"

CMD ["python3", "-m", "berth_slot_index.server", "--host", "0.0.0.0", "--port", "8000"]
