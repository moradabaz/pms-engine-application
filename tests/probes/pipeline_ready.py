"""Read-only bounded preflight before writing demo test events."""
import json
import subprocess
import time
from urllib.request import urlopen


def command(args):
    return subprocess.check_output(args, text=True, timeout=15)


def check():
    connector = json.loads(command(['docker', 'exec', 'pms-engine-application-kafka-connect-1',
        'curl', '-sf', 'http://localhost:8083/connectors/pms-connector/status']))
    assert connector['connector']['state'] == 'RUNNING', connector
    assert connector['tasks'] and all(t['state'] == 'RUNNING' for t in connector['tasks']), connector
    with urlopen('http://127.0.0.1:8090/api/health', timeout=5) as response:
        assert response.status == 200
    code = "import json,urllib.request;g=lambda p:json.load(urllib.request.urlopen('http://localhost:8081'+p,timeout=10));jobs=g('/jobs/overview')['jobs'];print(json.dumps([{'name':j['name'],'state':j['state'],'tasks':j['tasks'],'checkpoint':g('/jobs/'+j['jid']+'/checkpoints')['latest'].get('completed')} for j in jobs]))"
    jobs = json.loads(command(['docker', 'exec', 'pms-engine-application-flink-jobmanager-1', 'python3', '-c', code]))
    assert {j['name'] for j in jobs} == {'pms-price-engine', 'market-pulse-job'}
    for job in jobs:
        assert job['state'] == 'RUNNING' and job['tasks']['running'] == job['tasks']['total'], job
        assert job['checkpoint'] and job['checkpoint']['status'] == 'COMPLETED', job
    services = ('postgres', 'kafka', 'localstack', 'payment-replay-mirror', 'price-history-projector', 'lakehouse-consumer')
    for service in services:
        state = json.loads(command(['docker', 'inspect', '--format', '{{json .State}}', 'pms-engine-application-'+service+'-1']))
        assert state['Running'] and not state['OOMKilled'], (service, state)
        if 'Health' in state:
            assert state['Health']['Status'] == 'healthy', (service, state['Health']['Status'])
    return {'status': 'PASS', 'connector': 'RUNNING', 'jobs': [{'name':j['name'], 'checkpoint':j['checkpoint']['id']} for j in jobs]}


def main():
    deadline = time.monotonic()+90
    while True:
        try:
            print(json.dumps(check()), flush=True)
            return
        except (AssertionError, subprocess.SubprocessError, OSError) as exc:
            if time.monotonic() >= deadline:
                raise
            print('Preflight not ready:', str(exc)[:300], flush=True)
            time.sleep(3)


if __name__ == '__main__':
    main()
