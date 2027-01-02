# Build with an additional `engine` context containing the pinned source.
FROM python:3.11-slim
COPY --from=ghcr.io/astral-sh/uv:0.11.28 /uv /uvx /usr/local/bin/
WORKDIR /app
COPY --from=engine / /app/
COPY infra/engine/uv.lock /app/uv.lock
RUN uv sync --frozen --package lakehouse-consumer && \
    uv pip install --python /app/.venv/bin/python 'psycopg[binary]==3.2.9' 'kafka-python==2.2.15' 'boto3==1.38.23' && \
    /app/.venv/bin/python -c "import kafka; from kafka.producer.record_accumulator import RecordAccumulator; assert kafka.__version__ == '2.2.15'; assert hasattr(RecordAccumulator, 'reset_next_batch_expiry_time')"
COPY infra/history/run_postgres_catalog.py infra/history/history_checkpoint.py \
     infra/history/kafka_consumer.py infra/history/bronze_consumer.py \
     infra/history/history_recovery.py /app/pms-history/
CMD ["/app/.venv/bin/python", "/app/pms-history/run_postgres_catalog.py"]
