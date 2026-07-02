import json, boto3, os, base64
from datetime import datetime

sagemaker_runtime = boto3.client('sagemaker-runtime')
dynamodb = boto3.resource('dynamodb')
scores_table = dynamodb.Table(os.environ['SCORES_TABLE'])
risk_table = dynamodb.Table('CustomerRiskProfiles')
ENDPOINT = os.environ['ENDPOINT_NAME']

firehose = boto3.client('firehose')
FIREHOSE_STREAM = 'fraud-audit-firehose'


def get_risk_profile(user_id):
    """Look up account_age_days and previous_fraud_flags for a user.
    Falls back to safe defaults if the user isn't found."""
    try:
        response = risk_table.get_item(Key={'user_id': user_id})
        item = response.get('Item')
        if item:
            return {
                'account_age_days': int(item.get('account_age_days', 365)),
                'previous_fraud_flags': int(item.get('previous_fraud_flags', 0))
            }
    except Exception as e:
        print(f"Risk profile lookup failed for {user_id}: {e}")

    return {'account_age_days': 365, 'previous_fraud_flags': 0}


def lambda_handler(event, context):
    for topic_partition, records in event['records'].items():
        for record in records:
            payload = json.loads(base64.b64decode(record['value']))

            risk_profile = get_risk_profile(payload['user_id'])

            features = ','.join(str(v) for v in [
                payload.get('amount', 0),
                payload.get('txn_count_5min', 0),
                payload.get('total_amount_5min', 0),
                payload.get('avg_amount_5min', 0),
                risk_profile['account_age_days'],
                risk_profile['previous_fraud_flags'],
                1 if payload.get('location') != 'Toronto' else 0
            ])

            response = sagemaker_runtime.invoke_endpoint(
                EndpointName=ENDPOINT,
                ContentType='text/csv',
                Body=features
            )
            fraud_score = float(response['Body'].read().decode())

            if fraud_score > 0.85:
                decision = 'BLOCK'
            elif fraud_score >= 0.60:
                decision = 'REVIEW'
            else:
                decision = 'APPROVE'

            scores_table.put_item(Item={
                'transaction_id': payload['transaction_id'],
                'timestamp': payload['timestamp'],
                'user_id': payload['user_id'],
                'amount': str(payload['amount']),
                'fraud_score': str(round(fraud_score, 4)),
                'decision': decision,
                'rule_version': payload.get('rule_version', 'v1.0'),
                'scored_at': datetime.utcnow().isoformat() + 'Z'
            })

            audit_record = {
                'transaction_id': payload['transaction_id'],
                'user_id': payload['user_id'],
                'amount': str(payload['amount']),
                'fraud_score': str(round(fraud_score, 4)),
                'decision': decision,
                'rule_version': payload.get('rule_version', 'v1.0'),
                'scored_at': datetime.utcnow().isoformat() + 'Z'
            }
            firehose.put_record(
                DeliveryStreamName=FIREHOSE_STREAM,
                Record={'Data': (json.dumps(audit_record) + '\n').encode()}
            )

            print(f"TXN {payload['transaction_id']} | Score: {fraud_score:.4f} | {decision}")
    return {'statusCode': 200}