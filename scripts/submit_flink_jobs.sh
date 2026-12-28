#!/bin/bash
set -euo pipefail
has_running_job() {
  python3 - "$1" <<'PY'
import json, sys, urllib.request
with urllib.request.urlopen('http://flink-jobmanager:8081/jobs/overview', timeout=10) as response:
    jobs = json.load(response)['jobs']
sys.exit(0 if any(job['name'] == sys.argv[1] and job['state'] in ('RUNNING', 'RESTARTING', 'CREATED', 'INITIALIZING') for job in jobs) else 1)
PY
}
submit() {
  if has_running_job "$1"; then
    echo "$1 is already active"
  else
    flink run -d -m flink-jobmanager:8081 -pyclientexec /app/.venv/bin/python3 -pyexec /app/.venv/bin/python3 -py "$2"
  fi
}
submit pms-price-engine /app/streaming/flink-jobs/src/flink_jobs/main.py
submit market-pulse-job /app/streaming/market-pulse-job/src/market_pulse_job/main.py
