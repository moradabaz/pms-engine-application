"""Wait for three fresh contiguous market windows and validate weighted means."""
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from urllib.request import urlopen

BASE='http://127.0.0.1:8090'
start=datetime.now(timezone.utc)
deadline=time.monotonic()+900
while time.monotonic()<deadline:
    if Path('/tmp/pms-accept-guard.tripped').exists():
        raise SystemExit('Resource guard tripped; metrics acceptance stopped')
    complete=[]
    pending=[]
    for manager in (1,2):
        with urlopen(f'{BASE}/api/market-pulse?property_manager_id={manager}',timeout=15) as response:
            data=json.load(response)
        assert data['connected']
        for segment in data['segments']:
            rows=segment['windows'][:3]
            ends=[datetime.fromisoformat(r['window_end'].replace('Z','+00:00')) for r in rows]
            if (len(rows)!=3 or segment['average_15m_eur'] is None
                    or min(ends).date()!=start.date()
                    or (datetime.now(timezone.utc)-ends[0]).total_seconds()>600):
                pending.append(segment['neighborhood'])
                continue
            assert all((ends[i]-ends[i+1]).total_seconds()==300 for i in (0,1))
            weight=sum(float(r['sample_size_total']) for r in rows)
            expected=sum(float(r['avg_price_eur'])*float(r['sample_size_total']) for r in rows)/weight
            assert abs(float(segment['average_15m_eur'])-expected)<1e-6
            complete.append({'portfolio':manager,'zone':segment['neighborhood'],
                'average_15m_eur':expected,'window_ends':[r['window_end'] for r in rows],
                'sample_size':weight})
    print(datetime.now(timezone.utc).isoformat(),'pending=',pending,flush=True)
    if not pending and len(complete)==4:
        print(json.dumps({'status':'PASS','segments':complete}),flush=True)
        break
    time.sleep(30)
else:
    raise SystemExit('FAIL: three fresh contiguous windows unavailable within 15 minutes')
