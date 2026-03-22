-- Fraud Detection Pipeline
--
-- Real-time fraud scoring for financial transactions.
-- Detects anomalous patterns: high-value transactions, velocity spikes,
-- and cross-border activity using windowed aggregations.

CREATE STREAM transactions (
    tx_id STRING,
    account_id INT,
    amount FLOAT,
    currency STRING,
    merchant_category STRING,
    country STRING,
    is_online BOOL,
    event_time TIMESTAMP
) WITH (
    connector = 'kafka',
    topic = 'payments.transactions',
    format = 'json'
);

-- High-value transaction alerts (immediate)
SELECT
    tx_id,
    account_id,
    amount,
    country,
    CASE
        WHEN amount > 10000.0 THEN 'critical'
        WHEN amount > 5000.0 THEN 'high'
        WHEN amount > 1000.0 THEN 'medium'
        ELSE 'low'
    END AS risk_level
FROM transactions
WHERE amount > 1000.0;

-- Velocity check: count transactions per account in 10-minute windows
SELECT
    account_id,
    COUNT(*) AS tx_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount
FROM transactions
WINDOW TUMBLE(event_time, 10m)
GROUP BY account_id
HAVING COUNT(*) > 5;

-- Cross-border activity: transactions from multiple countries per session
SELECT
    account_id,
    COUNT(DISTINCT country) AS country_count,
    SUM(amount) AS total_amount
FROM transactions
WINDOW SESSION(event_time, 30m)
GROUP BY account_id
HAVING COUNT(DISTINCT country) > 2;
