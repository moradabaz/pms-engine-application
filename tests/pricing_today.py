"""Read-only smoke test of today's current prices across both demo portfolios."""
from datetime import datetime
import json
from urllib.request import urlopen
from zoneinfo import ZoneInfo

night = datetime.now(ZoneInfo('Europe/Madrid')).date().isoformat()
for portfolio in (1, 2):
    seen = 0
    for offset in (0, 10):
        url = f'http://127.0.0.1:8090/api/calendar?property_manager_id={portfolio}&start={night}&nights=1&offset={offset}'
        with urlopen(url, timeout=15) as response:
            data = json.load(response)
        assert data['pricing_connected']
        missing = [a['apartment_id'] for a in data['apartments']
                   if f"{a['apartment_id']}|{night}" not in data['prices']]
        assert not missing, f'Portfolio {portfolio} has no current price for: {missing}'
        seen += len(data['apartments'])
    assert seen == 15, f'Unexpected apartment count for portfolio {portfolio}: {seen}'
print(f'OK: today ({night}) has current prices for all 30 demo apartments')
