"""Run the upstream history consumer with a PostgreSQL-backed Iceberg catalog.

The URL is supplied at runtime; do not embed credentials in source or images.
This only replaces catalog construction, not stream processing or writing.
"""
import os
from urllib.parse import urlparse

from pyiceberg.catalog import load_catalog
import lakehouse_consumer.main as consumer


def postgres_catalog(settings):
    uri = os.environ.get('PMS_ICEBERG_CATALOG_URL', '')
    if urlparse(uri).scheme != 'postgresql+psycopg':
        raise ValueError('PMS_ICEBERG_CATALOG_URL must use postgresql+psycopg')
    properties = {'type': 'sql', 'uri': uri, 'warehouse': settings.iceberg_warehouse,
                  's3.region': settings.aws_region}
    if settings.s3_endpoint_url:
        properties['s3.endpoint'] = settings.s3_endpoint_url
    return load_catalog(settings.glue_database, **properties)


_original_parse_stream_record = consumer.parse_stream_record


def parse_stream_record_without_probe(record):
    """Keep probe events out of Iceberg while allowing their shard checkpoints."""
    parsed = _original_parse_stream_record(record)
    image = parsed.get('new_image') or {}
    apartment_id = image.get('apartment_id', '')
    token = image.get('pms_stream_probe_token')
    if isinstance(apartment_id, str) and token and apartment_id == '__PMS_STREAM_PROBE__:' + str(token):
        parsed['new_image'] = None
    return parsed


if __name__ == '__main__':
    consumer.build_catalog = postgres_catalog
    consumer.parse_stream_record = parse_stream_record_without_probe
    consumer.main()
