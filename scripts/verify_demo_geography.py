"""Check demo coordinates against published district polygons (network required)."""
import json
import unicodedata
from urllib.request import urlopen

SOURCES = {
    'Barcelona': ('https://raw.githubusercontent.com/martgnz/bcn-geodata/master/districtes/districtes.geojson', 'NOM'),
    'Madrid': ('https://raw.githubusercontent.com/blackmad/neighborhoods/master/madrid-districts.geojson', 'name'),
}


def normalize(value):
    return ''.join(c for c in unicodedata.normalize('NFKD', value) if not unicodedata.combining(c)).casefold()


def ring_contains(point, ring):
    x, y = point
    inside = False
    for p, q in zip(ring, ring[1:] + ring[:1]):
        x1, y1 = p[:2]
        x2, y2 = q[:2]
        if (y1 > y) != (y2 > y) and x < (x2-x1)*(y-y1)/(y2-y1)+x1:
            inside = not inside
    return inside


def contains(point, geometry):
    polygons = [geometry['coordinates']] if geometry['type'] == 'Polygon' else geometry['coordinates']
    return any(ring_contains(point, p[0]) and not any(ring_contains(point, h) for h in p[1:]) for p in polygons)


def load(url):
    with urlopen(url, timeout=30) as response:
        return json.load(response)


def main():
    districts = {city: (load(url)['features'], key) for city, (url, key) in SOURCES.items()}
    properties = [item for portfolio in (1, 2) for offset in (0, 10)
                  for item in load(f'http://127.0.0.1:8090/api/apartments?property_manager_id={portfolio}&offset={offset}&limit=10')]
    if len(properties) != 30:
        raise ValueError(f'Expected 30 demo apartments, got {len(properties)}')
    for item in properties:
        features, key = districts[item['city']]
        point = (float(item['longitude']), float(item['latitude']))
        matches = [f['properties'][key] for f in features if contains(point, f['geometry'])]
        if normalize(item['neighborhood']) not in map(normalize, matches):
            raise ValueError(f"{item['apartment_id']}: expected {item['city']}/{item['neighborhood']}, found {matches}")
    print('OK: 30 demo locations fall within their assigned city districts')


if __name__ == '__main__':
    main()
