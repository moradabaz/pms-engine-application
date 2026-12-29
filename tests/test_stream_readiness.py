"""Exercise the fail-closed stream gate without AWS or a real price write."""
from scripts.check_stream_readiness import PROBE_PREFIX, wait_for_readiness


class Dynamo:
    def __init__(self):
        self.item = None
        self.deleted = None

    def describe_table(self, TableName):
        return {'Table': {'TableStatus': 'ACTIVE', 'LatestStreamArn': 'target'}}

    def put_item(self, TableName, Item, ConditionExpression):
        assert TableName == 'price_decision'
        assert Item['apartment_id']['S'].startswith(PROBE_PREFIX)
        assert ConditionExpression == 'attribute_not_exists(apartment_id) AND attribute_not_exists(target_date)'
        self.item = Item

    def delete_item(self, TableName, Key, ConditionExpression, ExpressionAttributeValues):
        assert TableName == 'price_decision'
        assert Key['apartment_id'] == self.item['apartment_id']
        assert ExpressionAttributeValues[':token'] == self.item['pms_stream_probe_token']
        self.deleted = Key


class Streams:
    def __init__(self, dynamo, target_available=True):
        self.dynamo = dynamo
        self.target_available = target_available

    def describe_stream(self, StreamArn):
        if not self.target_available:
            raise RuntimeError('target stream missing')
        return {'StreamDescription': {'StreamStatus': 'ENABLED', 'Shards': [{'ShardId': 'one'}]}}

    def get_shard_iterator(self, StreamArn, ShardId, ShardIteratorType):
        return {'ShardIterator': StreamArn}

    def get_records(self, ShardIterator, Limit):
        records = [{'dynamodb': {'NewImage': self.dynamo.item}}] if self.dynamo.item else []
        return {'Records': records, 'NextShardIterator': ShardIterator}


d = Dynamo()
wait_for_readiness(d, Streams(d), timeout=1)
assert d.item and d.deleted and d.deleted['apartment_id'] == d.item['apartment_id']
missing = Dynamo()
try:
    wait_for_readiness(missing, Streams(missing, target_available=False), timeout=1)
    raise AssertionError('missing target stream should fail')
except RuntimeError as exc:
    assert 'target stream missing' in str(exc)
assert missing.item is None and missing.deleted is None
print('OK: target-table probe is observed and conditionally cleaned; missing stream fails closed')
