-- Clickstream Analytics Pipeline
--
-- Analyzes website clickstream data in real time.
-- Computes page view counts, unique visitors, and popular paths
-- using tumbling 5-minute windows.

CREATE STREAM clickstream (
    session_id STRING,
    user_id INT,
    page_url STRING,
    referrer STRING,
    device_type STRING,
    country STRING,
    event_time TIMESTAMP
) WITH (
    connector = 'kafka',
    topic = 'web.clickstream',
    format = 'json'
);

-- Page view counts per 5-minute window
SELECT
    page_url,
    COUNT(*) AS view_count,
    COUNT(DISTINCT user_id) AS unique_visitors
FROM clickstream
WINDOW TUMBLE(event_time, 5m)
GROUP BY page_url;

-- Top referrers per country (1-hour windows)
SELECT
    country,
    referrer,
    COUNT(*) AS referral_count
FROM clickstream
WHERE referrer IS NOT NULL
WINDOW TUMBLE(event_time, 1h)
GROUP BY country, referrer
HAVING COUNT(*) > 10;

-- Device breakdown (sliding 1-hour window, 5-minute advance)
SELECT
    device_type,
    COUNT(*) AS event_count,
    COUNT(DISTINCT session_id) AS active_sessions
FROM clickstream
WINDOW HOP(event_time, 1h, 5m)
GROUP BY device_type;
