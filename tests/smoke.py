"""Run against a disposable demo database; leaves cancelled test reservations."""
import concurrent.futures
import json
import random
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from datetime import date, timedelta

BASE='http://127.0.0.1:8090'
def call(path, payload=None):
    body=json.dumps(payload).encode() if payload is not None else None
    try:
        with urlopen(Request(BASE+path, data=body, headers={'Content-Type':'application/json'}, method='POST' if payload is not None else 'GET')) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.load(exc)

assert call('/api/health')[0] == 200
assert len(call('/api/portfolios')[1]) == 2
assert len(call('/api/apartments?property_manager_id=1&limit=10')[1]) == 10
assert call('/api/apartments?property_manager_id=1&limit=11')[0] == 422
test_start = date.today() + timedelta(days=random.randrange(10000, 100000))
start=test_start.isoformat()
end=(test_start+timedelta(days=3)).isoformat()
reservation={'property_manager_id':1,'apartment_id':'APT-001','check_in':start,'check_out':end,'channel':'direct','guests':2,'revenue_eur':'420.00'}
assert call('/api/reservations', {**reservation,'property_manager_id':2})[0] == 404
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
    results=list(pool.map(lambda _: call('/api/reservations',reservation),range(2)))
assert sorted(x[0] for x in results)==[201,409],results
created=next(value for status,value in results if status==201)
assert call(f"/api/reservations/{created['reservation_id']}/cancel?property_manager_id=2",{})[0] == 404
assert call(f"/api/reservations/{created['reservation_id']}/cancel?property_manager_id=1",{})[0] == 200
status,new=call('/api/reservations',reservation)
assert status==201,(status,new)
assert call(f"/api/reservations/{new['reservation_id']}/cancel?property_manager_id=1",{})[0] == 200
strategy={'property_manager_id':1,'target_margin':'0.25','competitiveness_discount':'0.04'}
assert call('/api/apartments/APT-001/strategy', {**strategy, 'property_manager_id':2})[0] == 404
assert call('/api/apartments/APT-001/strategy', strategy)[0] == 201
override={'property_manager_id':1,'target_date':start,'override_price_eur':'1.00','reason':'Prueba','authorized_by':'demo','valid_until':'2099-01-01T00:00:00Z'}
assert call('/api/apartments/APT-001/override',{**override,'property_manager_id':2})[0] == 404
assert call('/api/apartments/APT-001/override',override)[0] == 201
assert call('/api/apartments/APT-001/override',{**override, 'override_price_eur':'2.00'})[0] == 201
print('OK: limits, isolation, concurrent overlap, cancellation, rebooking, strategy and overrides')
