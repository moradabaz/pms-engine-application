"""Bounded demo acceptance helpers: API updates, read-only SQL and Kafka probes."""
from datetime import datetime
import json
from pathlib import Path
import shlex
import subprocess
import time
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
BASE = 'http://127.0.0.1:8090'
NIGHT = datetime.now(ZoneInfo('Europe/Madrid')).date().isoformat()
MIRROR = 'pms-engine-application-payment-replay-mirror-1'


def run(args):
    print('COMMAND:', shlex.join(str(a) for a in args), flush=True)
    result = subprocess.run(args, check=True, capture_output=True, text=True, timeout=100)
    print(result.stdout.strip(), flush=True)
    return result.stdout.strip()


def sql(statement):
    return run(['docker', 'exec', 'pms-engine-application-postgres-1', 'psql', '-U', 'pms', '-d', 'pms', '-Atc', statement])


def cost_checksum():
    return sql("select count(*),md5(string_agg(t::text,'|' order by t::text)) from pms.payment_lines t;")


def original_strategy():
    return json.loads(sql("select row_to_json(s) from (select version,target_margin,competitiveness_discount from pms.pricing_strategies where apartment_id='APT-001' order by version desc limit 1) s"))


def prices():
    with urlopen(f'{BASE}/api/calendar?property_manager_id=1&start={NIGHT}&nights=1&offset=0', timeout=10) as response:
        return json.load(response)['prices']


def post_strategy(margin, discount):
    data = {'property_manager_id': 1, 'target_margin': str(margin), 'competitiveness_discount': str(discount)}
    print('API POST strategy:', json.dumps(data), flush=True)
    with urlopen(Request(BASE+'/api/apartments/APT-001/strategy', data=json.dumps(data).encode(),
                        headers={'Content-Type': 'application/json'}, method='POST'), timeout=10) as response:
        return json.load(response)


def await_version(version, seconds=30):
    until = time.monotonic()+seconds
    while time.monotonic() < until:
        decision = prices().get(f'APT-001|{NIGHT}')
        if decision and decision['calculation']['pricing_strategy_version'] == version:
            return decision
        time.sleep(0.25)
    raise AssertionError(f'No current strategy {version} price within {seconds}s')


def source_ends():
    code = "import json;from kafka import KafkaConsumer,TopicPartition;c=KafkaConsumer(bootstrap_servers='kafka:29092',group_id=None,enable_auto_commit=False);ps=[TopicPartition(t,0) for t in ('payment-events.v1','price-engine-payment-replay-live.v4','market-price-bridge.v1','booking-events.v1')];print(json.dumps({p.topic:o for p,o in c.end_offsets(ps).items()}));c.close()"
    return json.loads(run(['docker', 'exec', MIRROR, '/app/.venv/bin/python', '-c', code]))


def warm_market():
    code = "import runpy,random;m=runpy.run_path('/scripts/demo_market_to_kafka.py',run_name='probe');sink=m['KafkaMarketSink']();m['run_demo_tick'](sink,m['MarketIngestorSettings'](forecast_days=30),random.Random(42),0);sink.producer.close();print('ONE MARKET WARM-UP TICK COMPLETE; generator exited')"
    run([str(ROOT/'scripts/demo-compose'), '-f', str(ROOT/'tests/strategy_probe_limits.yml'),
         'run', '--rm', '--no-deps', '--entrypoint', '/app/.venv/bin/python',
         'market-kafka-simulator', '-c', code])


def wait_strategy_checkpoint(end_offset, seconds=75):
    code = "from kafka import TopicPartition;from kafka.admin import KafkaAdminClient;c=KafkaAdminClient(bootstrap_servers='kafka:29092');print(c.list_consumer_group_offsets('pms-price-rebuild-live-v4')[TopicPartition('pricing-strategies.v1',0)].offset);c.close()"
    until = time.monotonic()+seconds
    while time.monotonic() < until:
        offset = int(run(['docker', 'exec', MIRROR, '/app/.venv/bin/python', '-c', code]))
        if offset >= end_offset:
            return offset
        time.sleep(3)
    raise AssertionError('Strategy input did not reach a completed checkpoint')


def wait_market_checkpoint(seconds=75):
    code = "import json;from kafka import KafkaConsumer,TopicPartition;from kafka.admin import KafkaAdminClient;p=TopicPartition('market-price-bridge.v1',0);c=KafkaConsumer(bootstrap_servers='kafka:29092',group_id=None);a=KafkaAdminClient(bootstrap_servers='kafka:29092');end=c.end_offsets([p])[p];print(json.dumps({'end':end,'committed':a.list_consumer_group_offsets('pms-price-rebuild-live-v4')[p].offset}));a.close();c.close()"
    until = time.monotonic()+seconds
    while time.monotonic() < until:
        progress = json.loads(run(['docker', 'exec', MIRROR, '/app/.venv/bin/python', '-c', code]))
        if progress['committed'] >= progress['end']:
            return
        time.sleep(3)
    raise AssertionError('Warm-up market data did not drain before strategy-only window')
