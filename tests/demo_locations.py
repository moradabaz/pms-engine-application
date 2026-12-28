"""Check the seeded property names, coordinates and engine-compatible segments."""
import json
from urllib.request import urlopen


def get(path):
    with urlopen('http://127.0.0.1:8090' + path) as response:
        return json.load(response)


properties = [item for portfolio in (1, 2) for offset in (0, 10)
              for item in get(f'/api/apartments?property_manager_id={portfolio}&offset={offset}&limit=10')]
assert len(properties) == 30
assert len({item['name'] for item in properties}) == 30
assert len({(item['latitude'], item['longitude']) for item in properties}) == 30
assert all(item['latitude'] is not None and item['longitude'] is not None for item in properties)
assert {(item['city'], item['neighborhood']) for item in properties} == {
    ('Barcelona', 'Eixample'), ('Barcelona', 'Gràcia'),
    ('Madrid', 'Centro'), ('Madrid', 'Chamberí'),
}
print('OK: 30 unique names and locations across four supported market segments')
