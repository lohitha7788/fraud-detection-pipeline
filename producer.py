import json, random, time
from datetime import datetime
from confluent_kafka import Producer
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

# ---- CONFIG: replace with your actual bootstrap servers string ----
BOOTSTRAP_SERVERS = 'b-1-public.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9198,b-3-public.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9198,b-2-public.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9198'
REGION = 'ca-central-1'

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(REGION)
    # confluent-kafka expects (token, expiry_epoch_seconds)
    return auth_token, expiry_ms / 1000

conf = {
    'bootstrap.servers': BOOTSTRAP_SERVERS,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'OAUTHBEARER',
    'oauth_cb': oauth_cb,
}

producer = Producer(conf)
MERCHANTS = [f'MERCH_{i:04d}' for i in range(1, 201)]
USERS = [f'USER_{i:04d}' for i in range(1, 1001)]
LOCATIONS = ['Toronto', 'Vancouver', 'Montreal', 'Calgary', 'Ottawa',
             'New York', 'London', 'Tokyo', 'Dubai', 'Sydney']
PAYMENT_TYPES = ['credit_card', 'ACH', 'peer_to_peer']

def generate_transaction():
    is_fraud = random.random() < 0.02  # 2% fraud rate
    return {
        'transaction_id': f'TXN_{int(time.time()*1000)}_{random.randint(1000,9999)}',
        'user_id': random.choice(USERS),
        'merchant_id': random.choice(MERCHANTS),
        'amount': round(random.uniform(500, 5000) if is_fraud else random.uniform(1, 500), 2),
        'payment_type': random.choice(PAYMENT_TYPES),
        'location': random.choice(LOCATIONS) if is_fraud else 'Toronto',
        'timestamp': datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3],
        'is_fraud_label': is_fraud,
        'rule_version': 'v1.0',
        'device_id': f'DEV_{random.randint(1000,9999)}'
    }

def delivery_report(err, msg):
    if err:
        print(f'Delivery failed: {err}')

print('Starting transaction producer...')
while True:
    for _ in range(17):
        txn = generate_transaction()
        producer.produce('transactions-raw', key=txn['user_id'],
                          value=json.dumps(txn), callback=delivery_report)
    producer.flush()
    print(f'Published batch | {datetime.utcnow().isoformat()}')
    time.sleep(1)