"""Exercise a temporary manager exception and expiry against the live demo."""
from datetime import datetime, timedelta, timezone
import json
import time
from urllib.request import Request, urlopen

from live_rule_acceptance import BASE, NIGHT, market_tick, sql


def current():
    with urlopen(f'{BASE}/api/calendar?property_manager_id=1&start={NIGHT}&nights=1&offset=0') as r:
        return json.load(r)['prices'].get(f'APT-002|{NIGHT}')


def main():
    expiry=datetime.now(timezone.utc)+timedelta(seconds=40)
    payload={'property_manager_id':1,'target_date':NIGHT,'override_price_eur':'1.00',
             'reason':'Acceptance: temporary manager exception','authorized_by':'Acceptance test',
             'valid_until':expiry.isoformat()}
    active=sql(f"select count(*) from pms.manual_overrides where apartment_id='APT-002' and target_date='{NIGHT}' and valid_until>now()")
    assert active=='0','Refusing to overwrite an existing active override'
    with urlopen(Request(BASE+'/api/apartments/APT-002/override',data=json.dumps(payload).encode(),
                 headers={'Content-Type':'application/json'},method='POST')) as r:
        assert r.status==201
    market_tick()
    applied=False
    end=time.monotonic()+15
    while time.monotonic()<end:
        price=current()
        if price and price['calculation'].get('manual_override'):
            assert float(price['output']['suggested_price_eur'])==1
            applied=True
            break
        time.sleep(1)
    while datetime.now(timezone.utc)<=expiry+timedelta(seconds=1):
        time.sleep(1)
    price=current()
    assert price is None or not price['calculation'].get('manual_override'),'Expired override is still exposed'
    market_tick()
    end=time.monotonic()+15
    restored=False
    while time.monotonic()<end:
        price=current()
        if price and not price['calculation'].get('manual_override'):
            restored=True
            break
        time.sleep(1)
    print(json.dumps({'manual_applied':applied,'expired_exception_withheld':True,'normal_price_restored':restored,
                      'audit_preserved':sql("select count(*) from pms.manual_override_audit where apartment_id='APT-002' and authorized_by='Acceptance test'")}))
    assert applied and restored,'Manual override application or recalculation after expiry failed'


if __name__=='__main__':main()
