"""Read-only smoke test of engine decisions and market windows via the PMS API."""
import json
from datetime import date, timedelta
from urllib.request import urlopen


def get(path):
    with urlopen('http://127.0.0.1:8090' + path, timeout=30) as response:
        return json.load(response)


start = (date.today() + timedelta(days=1)).isoformat()
calendar = get(f'/api/calendar?property_manager_id=1&start={start}&nights=7&offset=0')
assert calendar['pricing_connected']
assert calendar['prices'], 'No matching current prices found for the next seven nights'
for key, item in calendar['prices'].items():
    assert key == f"{item['apartment_id']}|{item['target_date']}"
    assert item['output']['suggested_price_eur'] >= 0
pulse = get('/api/market-pulse?property_manager_id=1')
assert pulse['connected'] and any(segment['windows'] for segment in pulse['segments'])
print(f"OK: API returned {len(calendar['prices'])} price decisions and market windows for the selected portfolio")
