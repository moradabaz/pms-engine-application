"""Concurrent reservations and portfolio isolation; leaves cancelled fixtures."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import json
import random
from urllib.error import HTTPError
from urllib.request import Request, urlopen

BASE='http://127.0.0.1:8090'
def request(path,body):
    try:
        with urlopen(Request(BASE+path,data=json.dumps(body).encode(),
                     headers={'Content-Type':'application/json'},method='POST'),timeout=15) as r:
            return r.status,json.load(r)
    except HTTPError as error:
        return error.code,json.load(error)

start=date.today()+timedelta(days=random.randint(100,300))
payload={'property_manager_id':1,'apartment_id':'APT-003','check_in':str(start),
         'check_out':str(start+timedelta(days=2)),'channel':'direct','guests':2,'revenue_eur':'280'}
assert request('/api/reservations',{**payload,'property_manager_id':2})[0]==404
with ThreadPoolExecutor(max_workers=2) as pool:
    replies=list(pool.map(lambda _:request('/api/reservations',payload),range(2)))
assert sorted(code for code,_ in replies)==[201,409],replies
row=next(row for code,row in replies if code==201)
path='/api/reservations/'+row['reservation_id']+'/cancel?property_manager_id='
assert request(path+'2',{})[0]==404
assert request(path+'1',{})[0]==200
print('PASS: portfolio isolation; concurrent overlap 201/409; unauthorized cancellation refused; owner cancellation succeeded')
