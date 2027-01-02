"""Bounded demo soak; log commands/results and stop only synthetic test load."""
import argparse
import datetime as dt
import json
from pathlib import Path
import shlex
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / 'docs/reports/2027-01-01-flink-memory-soak.md'
MARKET = 'pms-memory-soak-market'
TM = 'pms-engine-application-flink-taskmanager-1'
JM = 'pms-engine-application-flink-jobmanager-1'
SINK = 'pms-engine-application-lakehouse-consumer-1'
KAFKA = 'pms-engine-application-kafka-1'
PG = 'pms-engine-application-postgres-1'
COMPOSE = ['docker', 'compose']
for overlay in ('compose.yml', 'compose.cdc.yml', 'compose.engine.yml',
                'compose.price-history.yml', 'compose.flink-memory-experiment.yml'):
    COMPOSE += ['-f', overlay]
COMPOSE += ['--profile', 'cdc', '--profile', 'engine', '--profile', 'market-simulator']


def note(message):
    stamp = dt.datetime.now(dt.timezone.utc).isoformat()
    with REPORT.open('a') as f:
        f.write(f'\n{stamp} {message}\n')
    print(stamp, message, flush=True)


def run(command, stdin=None, timeout=30):
    try:
        r = subprocess.run(command, input=stdin, text=True, capture_output=True,
                           timeout=timeout, cwd=ROOT)
        output = r.stdout + r.stderr
        code = r.returncode
    except subprocess.TimeoutExpired as exc:
        output, code = str(exc), 124
    with REPORT.open('a') as f:
        f.write('\n```sh\n' + shlex.join(command) + '\n```\n')
        if stdin:
            f.write('\nStandard input:\n```python\n' + stdin + '\n```\n')
        f.write('\n```text\n' + output + f'\nexit_code={code}\n```\n')
    return code, output


def jobs():
    code, out = run(['docker', 'exec', JM, 'curl', '-fsS',
                     'localhost:8081/jobs/overview'])
    if code:
        raise RuntimeError('Cannot read Flink job state')
    active = [j for j in json.loads(out)['jobs'] if j['state'] == 'RUNNING']
    if {j['name'] for j in active} != {'pms-price-engine', 'market-pulse-job'}:
        raise RuntimeError('Both jobs must be RUNNING')
    return active


def offsets():
    run(['docker', 'exec', KAFKA, 'kafka-get-offsets', '--bootstrap-server',
         'kafka:29092', '--time', '-1', '--topic', 'price-decision-events.v1'])
    run(['docker', 'exec', PG, 'psql', '-U', 'pms', '-d', 'pms', '-At', '-c',
         "select consumer_name,next_offset,updated_at from iceberg_catalog.price_history_offsets "
         "where consumer_name='pms-price-history-bronze-v1'"])


def snapshot():
    program = '''import json,urllib.request
b='http://localhost:8081'
def get(p):return json.load(urllib.request.urlopen(b+p,timeout=10))
for j in get('/jobs/overview')['jobs']:
 if j['state']!='RUNNING':continue
 jid=j['jid']; c=get('/jobs/'+jid+'/checkpoints'); d=get('/jobs/'+jid)
 print(json.dumps({'job':j['name'],'id':jid,'state':j['state'],'tasks':j['tasks'],'counts':c['counts'],'latest':c['latest'],'vertices':[{'name':v['name'],'metrics':v['metrics']} for v in d['vertices']]}))
t=get('/taskmanagers')['taskmanagers'][0]['id']; ms=get('/taskmanagers/'+t+'/metrics'); ids=[m['id'] for m in ms if any(k in m['id'] for k in ('Memory.Heap','Memory.Direct.MemoryUsed','Managed','GarbageCollector.All.TimeMsPerSecond'))]; print(json.dumps(get('/taskmanagers/'+t+'/metrics?get='+','.join(ids))))
'''
    run(['docker', 'exec', '-i', JM, 'python3', '-'], program)
    run(['docker', 'exec', TM, 'sh', '-c',
         'ps -eo pid,rss,comm --sort=-rss | head -8; cat /sys/fs/cgroup/memory.events'])
    run(['docker', 'logs', '--tail', '5', SINK])
    program = '''import boto3
c=boto3.client('dynamodb',endpoint_url='http://localstack:4566',region_name='eu-west-1',aws_access_key_id='test',aws_secret_access_key='test')
rows=[]; kw={'TableName':'market_pulse_5min','ProjectionExpression':'window_end'}
while True:
 r=c.scan(**kw); rows.extend(x['window_end']['S'] for x in r['Items'] if 'window_end' in x)
 if 'LastEvaluatedKey' not in r:break
 kw['ExclusiveStartKey']=r['LastEvaluatedKey']
print('market_window_rows=',len(rows),'latest=',max(rows) if rows else None)
'''
    run(['docker', 'exec', '-i', SINK, '/app/.venv/bin/python', '-'], program)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--seconds', type=int, default=1800)
    args = parser.parse_args()
    if args.seconds <= 0:
        parser.error('--seconds must be positive')
    REPORT.write_text('# Two-job Flink memory soak\n\n'
                      '30-minute reduced-market workload with the experimental memory overlay. '
                      'No reservation simulator: booking/cancellation branches are not load-tested. '
                      'Stop load at 80% memory, three consecutive samples above 200% TM CPU '
                      'or 400% project CPU, missing metrics, or job/consumer failure. '
                      'Metrics are sampled about every 10 seconds; commands add overhead.\n')
    samples = []
    high_cpu = 0
    reason = 'completed requested duration'
    started = False
    try:
        jobs()
        offsets()
        snapshot()
        code, out = run(COMPOSE + ['run', '-d', '--name', MARKET,
                                  '--no-deps', 'market-kafka-simulator'])
        if code:
            raise RuntimeError('Producer start failed: ' + out)
        started = True
        start = time.monotonic()
        next_check = next_snapshot = 0
        while time.monotonic() - start < args.seconds:
            elapsed = time.monotonic() - start
            code, out = run(['docker', 'stats', '--no-stream', '--format', '{{json .}}'])
            if code:
                raise RuntimeError('Missing Docker metrics')
            rows = [json.loads(line) for line in out.splitlines() if line.startswith('{')]
            selected = {r['Name']: r for r in rows}
            if TM not in selected or SINK not in selected:
                raise RuntimeError('TaskManager or Bronze consumer is not running')
            tm = selected[TM]
            mem = float(tm['MemPerc'].strip('%'))
            cpu = float(tm['CPUPerc'].strip('%'))
            project = sum(float(r['CPUPerc'].strip('%')) for r in rows
                          if r['Name'].startswith('pms-'))
            samples.append({'elapsed': round(elapsed, 1), 'memory_pct': mem,
                            'cpu_pct': cpu, 'project_cpu_pct': project})
            note(json.dumps(samples[-1]))
            high_cpu = high_cpu + 1 if cpu > 200 or project > 400 else 0
            if mem >= 80 or high_cpu >= 3:
                raise RuntimeError('Resource stop threshold reached')
            if elapsed >= next_check:
                jobs()
                offsets()
                next_check = elapsed + 60
            if elapsed >= next_snapshot:
                snapshot()
                next_snapshot = elapsed + 300
            time.sleep(10)
    except Exception as exc:
        reason = 'stopped: ' + str(exc)
    finally:
        if started:
            run(['docker', 'stop', '--timeout', '5', MARKET])
        note('Result: ' + reason)
        if samples:
            note(json.dumps({'samples': len(samples), 'last_elapsed': samples[-1]['elapsed'],
                             'memory_min': min(s['memory_pct'] for s in samples),
                             'memory_max': max(s['memory_pct'] for s in samples),
                             'memory_final': samples[-1]['memory_pct'],
                             'cpu_max': max(s['cpu_pct'] for s in samples)}))
        offsets()
        snapshot()


if __name__ == '__main__':
    main()
