"""DynamoDB reads used by the PMS presentation layer."""
from datetime import timedelta
import os
import boto3
from boto3.dynamodb.conditions import Key


def configured():
    return bool(os.getenv('PMS_DYNAMODB_ENDPOINT'))


def table(name):
    return boto3.resource('dynamodb', endpoint_url=os.environ['PMS_DYNAMODB_ENDPOINT'],
                          region_name=os.getenv('AWS_DEFAULT_REGION', 'eu-west-1')).Table(name)


def price_decisions(apartment_ids, start, end):
    result = []
    prices = table(os.getenv('PMS_PRICE_TABLE', 'price_decision'))
    for apartment_id in apartment_ids:
        query = {'KeyConditionExpression': Key('apartment_id').eq(apartment_id) &
                 Key('target_date').between(start.isoformat(), (end - timedelta(days=1)).isoformat())}
        while True:
            response = prices.query(**query)
            result.extend(response.get('Items', []))
            if 'LastEvaluatedKey' not in response:
                break
            query['ExclusiveStartKey'] = response['LastEvaluatedKey']
    return result


def market_windows(segments):
    pulse = table('market_pulse_5min')
    result = []
    for segment in segments:
        key = f"{segment['city']}/{segment['neighborhood']}|{segment['property_type']}|{segment['bedrooms']}"
        response = pulse.query(KeyConditionExpression=Key('segment_key').eq(key), ScanIndexForward=False, Limit=12)
        result.append({**segment, 'windows': response.get('Items', [])})
    return result
