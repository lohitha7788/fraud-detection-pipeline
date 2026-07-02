-- Source: raw transactions from MSK
%flink.ssql
CREATE TABLE transactions_raw (
    transaction_id VARCHAR,
    user_id VARCHAR,
    merchant_id VARCHAR,
    amount DOUBLE,
    payment_type VARCHAR,
    location VARCHAR,
    `timestamp` TIMESTAMP(3),
    rule_version VARCHAR,
    device_id VARCHAR,
    WATERMARK FOR `timestamp` AS `timestamp` - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'transactions-raw',
    'properties.bootstrap.servers' = 'b-1.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9098,b-2.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9098,b-3.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9098',
    'properties.security.protocol' = 'SASL_SSL',
    'properties.sasl.mechanism' = 'AWS_MSK_IAM',
    'properties.sasl.client.callback.handler.class' = 'software.amazon.msk.auth.iam.IAMClientCallbackHandler',
    'properties.sasl.jaas.config' = 'software.amazon.msk.auth.iam.IAMLoginModule required;',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);
 
-- Sink: enriched transactions to second MSK topic
%flink.ssql
CREATE TABLE transactions_enriched (
    transaction_id VARCHAR,
    user_id VARCHAR,
    amount DOUBLE,
    payment_type VARCHAR,
    location VARCHAR,
    rule_version VARCHAR,
    txn_count_5min BIGINT,
    total_amount_5min DOUBLE,
    avg_amount_5min DOUBLE,
    `timestamp` TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'transactions-enriched',
    'properties.bootstrap.servers' = 'b-1.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9098,b-2.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9098,b-3.frauddetectionclust.nxqewi.c3.kafka.ca-central-1.amazonaws.com:9098',
    'properties.security.protocol' = 'SASL_SSL',
    'properties.sasl.mechanism' = 'AWS_MSK_IAM',
    'properties.sasl.client.callback.handler.class' = 'software.amazon.msk.auth.iam.IAMClientCallbackHandler',
    'properties.sasl.jaas.config' = 'software.amazon.msk.auth.iam.IAMLoginModule required;',
    'format' = 'json'
);
 
-- Feature engineering: rolling 5-min window per user
%flink.ssql
INSERT INTO transactions_enriched
SELECT
    transaction_id, user_id, amount, payment_type, location, rule_version,
    COUNT(*) OVER (
        PARTITION BY user_id ORDER BY `timestamp`
        RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW
    ) AS txn_count_5min,
    SUM(amount) OVER (
        PARTITION BY user_id ORDER BY `timestamp`
        RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW
    ) AS total_amount_5min,
    AVG(amount) OVER (
        PARTITION BY user_id ORDER BY `timestamp`
        RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW
    ) AS avg_amount_5min,
    `timestamp`
FROM transactions_raw;
