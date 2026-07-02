CREATE EXTERNAL TABLE fraud_detection_db.scored_transactions (
    transaction_id STRING,
    user_id STRING,
    amount STRING,
    fraud_score STRING,
    decision STRING,
    rule_version STRING,
    scored_at STRING
)
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://fraud-detection-aws-project/audit/scored-transactions/'
TBLPROPERTIES ('has_encrypted_data'='false');
-- ============================================
-- Query 1 — All blocked transactions
-- Saved as: blocked-transactions-today
-- ============================================
SELECT transaction_id, user_id, amount, fraud_score, scored_at
FROM fraud_detection_db.scored_transactions
WHERE decision = 'BLOCK'
  AND year = '2026' AND month = '06'
ORDER BY fraud_score DESC;

-- ============================================
-- Query 2 — Fraud score distribution
-- Saved as: fraud-score-distribution
-- ============================================
SELECT decision, COUNT(*) AS count,
       ROUND(AVG(CAST(fraud_score AS DOUBLE)), 4) AS avg_score,
       ROUND(MIN(CAST(fraud_score AS DOUBLE)), 4) AS min_score,
       ROUND(MAX(CAST(fraud_score AS DOUBLE)), 4) AS max_score
FROM fraud_detection_db.scored_transactions
GROUP BY decision ORDER BY count DESC;

-- ============================================
-- Query 3 — High risk users
-- Saved as: high-risk-users
-- ============================================
SELECT user_id, COUNT(*) AS total_transactions,
       SUM(CASE WHEN decision = 'BLOCK' THEN 1 ELSE 0 END) AS blocked_count,
       ROUND(AVG(CAST(fraud_score AS DOUBLE)), 4) AS avg_fraud_score
FROM fraud_detection_db.scored_transactions
GROUP BY user_id HAVING SUM(CASE WHEN decision = 'BLOCK' THEN 1 ELSE 0 END) > 0
ORDER BY blocked_count DESC LIMIT 20;

-- ============================================
-- Query 4 — Rule version performance
-- Saved as: rule-version-performance
-- ============================================
SELECT rule_version,
       COUNT(*) AS total_scored,
       SUM(CASE WHEN decision = 'BLOCK' THEN 1 ELSE 0 END) AS blocked,
       SUM(CASE WHEN decision = 'REVIEW' THEN 1 ELSE 0 END) AS flagged,
       SUM(CASE WHEN decision = 'APPROVE' THEN 1 ELSE 0 END) AS approved
FROM fraud_detection_db.scored_transactions
GROUP BY rule_version;

-- ============================================
-- Query 5 — Audit completeness check
-- Saved as: audit-completeness
-- ============================================
SELECT DATE(SUBSTR(scored_at, 1, 10)) AS scored_date,
       COUNT(*) AS total_records,
       COUNT(DISTINCT transaction_id) AS unique_transactions,
       COUNT(DISTINCT user_id) AS unique_users
FROM fraud_detection_db.scored_transactions
GROUP BY DATE(SUBSTR(scored_at, 1, 10)) ORDER BY scored_date DESC;
