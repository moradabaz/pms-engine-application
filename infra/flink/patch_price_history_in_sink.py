"""Add Kafka publishing to the existing sink without changing the Flink graph.

This preserves the original generated operator IDs for savepoint recovery.
DynamoDB and Kafka remain separate writes, with at-least-once replay possible.
"""
from pathlib import Path
path = Path('/app/streaming/flink-jobs/src/flink_jobs/dynamodb_sink.py')
source = path.read_text()

def replace_once(old, new):
    global source
    if source.count(old) != 1:
        raise SystemExit(f'Expected exactly one upstream anchor: {old!r}')
    source = source.replace(old, new, 1)

replace_once('import time\n', 'import os\nimport time\n')
replace_once('import boto3\n', 'import boto3\nfrom kafka import KafkaProducer\n')
replace_once('        self.max_retries = max_retries\n', '''        self.max_retries = max_retries
        self.kafka_bootstrap = os.environ.get("FLINK_JOB_KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        self.history_topic = os.environ.get("PMS_PRICE_HISTORY_TOPIC", "price-decision-events.v1")
''')
replace_once('''        )

    def map(self, value: PriceDecision) -> PriceDecision:
''', '''        )
        self.history_producer = KafkaProducer(
            bootstrap_servers=self.kafka_bootstrap,
            acks="all",
            retries=3,
            max_in_flight_requests_per_connection=1,
            request_timeout_ms=15000,
        )

    def map(self, value: PriceDecision) -> PriceDecision:
''')
replace_once('''                self.client.put_item(TableName=self.table_name, Item=item)
                return value
''', '''                self.client.put_item(TableName=self.table_name, Item=item)
                self.history_producer.send(
                    self.history_topic, value=value.model_dump_json().encode("utf-8")
                ).get(timeout=20)
                return value
''')
replace_once('''

def _to_dynamodb_item(decision: PriceDecision)''', '''

    def close(self):
        self.history_producer.close(timeout=15)


def _to_dynamodb_item(decision: PriceDecision)''')
path.write_text(source)
