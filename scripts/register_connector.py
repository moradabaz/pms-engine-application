"""Register a Debezium connector and wait until its task is running."""
import json
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

BASE = 'http://kafka-connect:8083/connectors/pms-connector'
with open('/app/infra/connect/connector.json') as file:
    config = json.load(file)
for _ in range(90):
    try:
        req = Request(BASE+'/config', data=json.dumps(config).encode(), headers={'Content-Type':'application/json'}, method='PUT')
        with urlopen(req, timeout=5) as response:
            if response.status not in (200, 201):
                raise RuntimeError(f'Unexpected registration status: {response.status}')
        break
    except (HTTPError, URLError, TimeoutError) as exc:
        print(f'Waiting for connector registration: {exc}', flush=True)
        time.sleep(2)
else:
    raise SystemExit('Could not register Debezium connector')
for _ in range(90):
    try:
        with urlopen(BASE+'/status', timeout=5) as response:
            status=json.load(response)
        if status['connector']['state']=='RUNNING' and status.get('tasks') and all(t['state']=='RUNNING' for t in status['tasks']):
            print('Debezium connector running', flush=True)
            break
        if status['connector']['state']=='FAILED' or any(t['state']=='FAILED' for t in status.get('tasks',[])):
            raise SystemExit(json.dumps(status, indent=2))
    except (HTTPError, URLError, TimeoutError):
        pass
    time.sleep(2)
else:
    raise SystemExit('Debezium connector task did not start')
