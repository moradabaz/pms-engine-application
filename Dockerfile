FROM python:3.12-slim AS platform
ARG PIP_DEFAULT_TIMEOUT=120
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY db ./db
COPY scripts ./scripts
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

# Keep the group-consumer recovery update isolated from API/simulator clients.
FROM platform AS projector
RUN pip install --no-cache-dir 'kafka-python==2.2.17' && \
    python -c "import kafka; assert kafka.__version__ == '2.2.17'"
CMD ["python", "scripts/project_price_history.py"]

# Preserve the default build used by the API and reservation simulator.
FROM platform AS app
