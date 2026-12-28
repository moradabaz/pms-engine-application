"""Exercise reservation insert and cancellation through Debezium and Kafka."""
import json
import random
import subprocess
import time
from datetime import date, timedelta
from urllib.request import Request, urlopen

base='http://127.0.0.1:8090'
def post(path, body=None):
    with urlopen(Request(base+path,data=json.dumps(body or {}).encode(),headers={'Content-Type':'application/json'},method='POST')) as response:
        return json.load(response)

start=date.today()+timedelta(days=random.randrange(100000,500000))
reservation=post('/api/reservations',{'property_manager_id':1,'apartment_id':'APT-001',
    'check_in':start.isoformat(),'check_out':(start+timedelta(days=2)).isoformat(),
    'channel':'direct','guests':2,'revenue_eur':'280.00'})
post('/api/reservations/'+reservation['reservation_id']+'/cancel?property_manager_id=1')
time.sleep(3)
command=['docker','compose','-f','compose.yml','-f','compose.cdc.yml','--profile','cdc','exec','-T','kafka',
    'kafka-console-consumer','--bootstrap-server','kafka:29092','--topic','booking-events.v1','--from-beginning','--timeout-ms','6000']
result=subprocess.run(command,capture_output=True,text=True,timeout=30)
events=[json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
matching=[e for e in events if e.get('booking_id')==reservation['reservation_id']]
assert [event['status'] for event in matching]==['confirmed','cancelled'],matching
expected={'booking_id','schema_version','apartment_id','check_in','check_out','channel','guests','revenue_eur','status','created_at','updated_at'}
assert all(set(event)==expected for event in matching),matching
assert all(event['check_in']==start.isoformat() for event in matching)
print('OK: reservation insert and cancellation emitted in order with the booking.v1 fields')
