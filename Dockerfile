FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    CLINIC_INDEX_DB_PATH=/tmp/clinic_slot_index.db \
    CLINIC_INDEX_CONFIG=/app/configs/clinic_shard_cfg.json

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY src ./src
COPY tests ./tests
COPY sample_data ./sample_data

EXPOSE 8000

CMD ["python3", "-m", "clinic_slot_index.server", "--host", "0.0.0.0", "--port", "8000"]
