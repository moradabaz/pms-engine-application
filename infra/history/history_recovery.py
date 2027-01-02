"""Retry transient transport/clock failures without changing offsets or clocks."""
import logging
import time

import boto3
from botocore.config import Config
from botocore.exceptions import (
    ClientError, ConnectionClosedError, ConnectTimeoutError,
    EndpointConnectionError, ReadTimeoutError,
)
from kafka.errors import KafkaError
import psycopg

LOG = logging.getLogger('pms.history.recovery')
TRANSIENT_CODES = {
    'RequestTimeTooSkewed', 'RequestExpired', 'RequestTimeout',
    'RequestTimeoutException', 'SlowDown', 'InternalError', 'ServiceUnavailable',
    'ExpiredToken', 'ExpiredTokenException',
}
TRANSPORT_ERRORS = (
    ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError,
    ReadTimeoutError, psycopg.OperationalError, psycopg.InterfaceError,
)


def recoverable(error):
    if isinstance(error, ClientError):
        code = error.response.get('Error', {}).get('Code', '')
        status = error.response.get('ResponseMetadata', {}).get('HTTPStatusCode', 0)
        return code in TRANSIENT_CODES or status in (429, 500, 502, 503, 504)
    if isinstance(error, KafkaError):
        return bool(error.retriable)
    return isinstance(error, TRANSPORT_ERRORS)


class RecoveringS3:
    """Resign each retry; preserve the exact key and bytes for ambiguous PUTs."""

    def __init__(self, region, factory=None, sleep=time.sleep):
        self.region = region
        self.factory = factory or self._client
        self.sleep = sleep
        self.client = self.factory()

    def _client(self):
        return boto3.client('s3', region_name=self.region, config=Config(
            connect_timeout=5, read_timeout=15,
            retries={'mode': 'standard', 'total_max_attempts': 2},
        ))

    def close(self):
        self.client.close()

    def put_object(self, **request):
        for attempt in range(6):
            try:
                return self.client.put_object(**request)
            except Exception as error:
                if not recoverable(error) or attempt == 5:
                    raise
                code = (error.response.get('Error', {}).get('Code', '')
                        if isinstance(error, ClientError) else type(error).__name__)
                delay = min(2 ** attempt, 16)
                LOG.warning('S3 PUT interrupted; code=%s attempt=%s/6 retry_seconds=%s; '
                            'same object retained; clock skew requires synchronized system time',
                            code, attempt + 1, delay)
                self.client.close()
                self.sleep(delay)
                self.client = self.factory()


def supervise(session, sleep=time.sleep):
    """Keep the worker alive for host credential renewal; reopen from DB progress."""
    failures = 0
    while True:
        try:
            return session()
        except Exception as error:
            if not recoverable(error):
                raise
            failures += 1
            delay = min(5 * 2 ** min(failures - 1, 4), 60)
            LOG.warning('History session interrupted; error_type=%s retry_seconds=%s; '
                        'reopen from durable checkpoint; expired credentials require host renewal',
                        type(error).__name__, delay)
            sleep(delay)
