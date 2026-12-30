"""Publish the current DynamoDB price table to the retained history topic.

This is a one-off seed, not a reconstruction of past changes: DynamoDB keeps
one current decision per apartment and target date. Validate the entire scan
before publishing and use decision_id for idempotent downstream merges.
"""
import argparse
import os

import boto3
from kafka import KafkaProducer
from shared_schemas.price_decision import PriceDecision


def load_decisions(max_items):
    endpoint = os.environ['LAKEHOUSE_CONSUMER_DYNAMODB_ENDPOINT_URL']
    region = os.getenv('LAKEHOUSE_CONSUMER_AWS_REGION', 'eu-west-1')
    table_name = os.getenv('PMS_PRICE_TABLE', 'price_decision')
    table = boto3.resource('dynamodb', endpoint_url=endpoint, region_name=region).Table(table_name)
    items, cursor = [], None
    while True:
        request = {'Limit': min(250, max_items + 1 - len(items))}
        if cursor:
            request['ExclusiveStartKey'] = cursor
        response = table.scan(**request)
        items.extend(response.get('Items', []))
        if len(items) > max_items:
            raise RuntimeError(f'Refusing to publish more than {max_items} current rows')
        cursor = response.get('LastEvaluatedKey')
        if not cursor:
            break
    return items


def validate_decisions(items):
    unique = {}
    for item in items:
        decision = PriceDecision.model_validate(item)
        payload = decision.model_dump_json().encode('utf-8')
        previous = unique.get(str(decision.decision_id))
        if previous is not None and previous != payload:
            raise ValueError('Conflicting DynamoDB rows share a decision_id')
        unique[str(decision.decision_id)] = payload
    return unique


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--publish', action='store_true', help='Publish after the full scan validates')
    parser.add_argument('--max-items', type=int, default=5000)
    args = parser.parse_args()
    if not 1 <= args.max_items <= 10000:
        parser.error('--max-items must be between 1 and 10000')
    decisions = validate_decisions(load_decisions(args.max_items))
    if not args.publish:
        print(f'Validated {len(decisions)} current decisions; no Kafka records were written. Use --publish to seed history.')
        return
    producer = KafkaProducer(
        bootstrap_servers=os.getenv('PMS_KAFKA_BOOTSTRAP', 'kafka:29092'),
        acks='all', retries=5, max_in_flight_requests_per_connection=1,
    )
    try:
        pending = [producer.send(
            os.getenv('PMS_PRICE_HISTORY_TOPIC', 'price-decision-events.v1'),
            key=decision_id.encode('utf-8'), value=payload,
        ) for decision_id, payload in decisions.items()]
        producer.flush(timeout=60)
        if any(not future.is_done for future in pending):
            raise TimeoutError('Some backfill records did not finish before Kafka flush timed out')
        for future in pending:
            future.get(timeout=1)
        print(f'Published {len(pending)} current decisions to the price history topic.')
    finally:
        producer.close(timeout=15)


if __name__ == '__main__':
    main()
