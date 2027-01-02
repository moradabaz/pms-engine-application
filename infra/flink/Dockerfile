# Build pms-flink-pyflink:2.3.0 from the pinned vendor Dockerfile first. The base is
# produced from the pinned engine checkout and the platform's locked deps.
FROM pms-flink-pyflink:2.3.0
USER root
COPY infra/flink/patch_price_history_in_sink.py /tmp/patch_price_history.py
RUN uv pip install --python /app/.venv/bin/python 'kafka-python==2.2.15' && \
    /app/.venv/bin/python -c "import kafka; from kafka.producer.record_accumulator import RecordAccumulator; assert kafka.__version__ == '2.2.15'; assert hasattr(RecordAccumulator, 'reset_next_batch_expiry_time')" && \
    /app/.venv/bin/python /tmp/patch_price_history.py && rm /tmp/patch_price_history.py
COPY infra/flink/patch_market_window_weights.py /tmp/patch_market_weights.py
RUN /app/.venv/bin/python /tmp/patch_market_weights.py && rm /tmp/patch_market_weights.py
COPY infra/flink/strategy_recalculation.py /app/streaming/flink-jobs/src/flink_jobs/strategy_recalculation.py
COPY infra/flink/patch_strategy_trigger.py /tmp/patch_strategy_trigger.py
RUN /app/.venv/bin/python /tmp/patch_strategy_trigger.py && rm /tmp/patch_strategy_trigger.py
USER flink
