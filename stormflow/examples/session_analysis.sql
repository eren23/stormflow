-- User Session Analysis Pipeline
--
-- Tracks user activity sessions using session windows with a 30-minute
-- inactivity gap. Computes session duration, page counts, and conversion
-- metrics in real time.

CREATE STREAM user_activity (
    user_id INT,
    session_id STRING,
    action STRING,
    page STRING,
    product_id INT,
    revenue FLOAT,
    event_time TIMESTAMP
) WITH (
    connector = 'kafka',
    topic = 'app.user_activity',
    format = 'json'
);

-- Session metrics: duration, action count, and revenue per session
SELECT
    user_id,
    COUNT(*) AS action_count,
    SUM(revenue) AS session_revenue
FROM user_activity
WINDOW SESSION(event_time, 30m)
GROUP BY user_id;

-- Conversion funnel: users who viewed and then purchased
SELECT
    user_id,
    SUM(CASE WHEN action = 'view' THEN 1 ELSE 0 END) AS views,
    SUM(CASE WHEN action = 'add_to_cart' THEN 1 ELSE 0 END) AS cart_adds,
    SUM(CASE WHEN action = 'purchase' THEN 1 ELSE 0 END) AS purchases,
    SUM(revenue) AS total_revenue
FROM user_activity
WINDOW SESSION(event_time, 30m)
GROUP BY user_id
HAVING SUM(CASE WHEN action = 'purchase' THEN 1 ELSE 0 END) > 0;

-- Active page analysis: top pages per 5-minute window
SELECT
    page,
    COUNT(*) AS page_views,
    COUNT(DISTINCT user_id) AS unique_users
FROM user_activity
WHERE action = 'view'
WINDOW TUMBLE(event_time, 5m)
GROUP BY page;

-- Bounce detection: sessions with only one action
SELECT
    user_id,
    COUNT(*) AS action_count
FROM user_activity
WINDOW SESSION(event_time, 30m)
GROUP BY user_id
HAVING COUNT(*) = 1;
