# Build pms-flink-pyflink:2.3.0 using compose.engine.yml first. The base is
# produced from the pinned engine checkout and the platform's locked deps.
FROM pms-flink-pyflink:2.3.0
USER root
COPY infra/flink/patch_price_history_in_sink.py /tmp/patch_price_history.py
RUN uv pip install --python /app/.venv/bin/python 'kafka-python==2.2.3' && \
    /app/.venv/bin/python /tmp/patch_price_history.py && rm /tmp/patch_price_history.py
USER flink
