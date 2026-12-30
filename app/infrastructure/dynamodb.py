"""DynamoDB reads used by the PMS presentation layer."""
from datetime import datetime, timedelta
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
        windows = response.get('Items', [])
        recent = windows[:3]
        average = None
        if len(recent) == 3 and all('sample_size_total' in row for row in recent):
            ends = [datetime.fromisoformat(row['window_end'].replace('Z', '+00:00'))
                    for row in recent]
            contiguous = all(ends[i] == ends[i + 1] + timedelta(minutes=5)
                             for i in range(2))
            total_weight = sum(float(row['sample_size_total']) for row in recent)
            if contiguous and total_weight > 0:
                average = sum(float(row['avg_price_eur']) * float(row['sample_size_total'])
                              for row in recent) / total_weight
        result.append({**segment, 'windows': windows,
                       'average_15m_eur': average,
                       'average_15m_window_end': recent[0].get('window_end') if average is not None else None,
                       'average_15m_sample_size': sum(int(row['sample_size_total']) for row in recent) if average is not None else None})
    return result
