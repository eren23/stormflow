-- Join Enrichment Pipeline
--
-- Enriches a real-time order stream with user profile data and product
-- catalog information using windowed joins. Produces denormalized output
-- for dashboards and alerting.

CREATE STREAM orders (
    order_id INT,
    user_id INT,
    product_id INT,
    quantity INT,
    unit_price FLOAT,
    order_status STRING,
    event_time TIMESTAMP
) WITH (
    connector = 'kafka',
    topic = 'commerce.orders',
    format = 'json'
);

CREATE STREAM users (
    user_id INT,
    username STRING,
    tier STRING,
    country STRING,
    signup_date TIMESTAMP
) WITH (
    connector = 'kafka',
    topic = 'commerce.users',
    format = 'json'
);

CREATE STREAM products (
    product_id INT,
    product_name STRING,
    category STRING,
    brand STRING
) WITH (
    connector = 'kafka',
    topic = 'commerce.products',
    format = 'json'
);

-- Enrich orders with user information
SELECT
    o.order_id,
    o.product_id,
    o.quantity,
    o.unit_price,
    u.username,
    u.tier,
    u.country
FROM orders o
INNER JOIN users u ON o.user_id = u.user_id;

-- Revenue by country and user tier (5-minute windows)
SELECT
    u.country,
    u.tier,
    COUNT(*) AS order_count,
    SUM(o.quantity * o.unit_price) AS total_revenue
FROM orders o
INNER JOIN users u ON o.user_id = u.user_id
WINDOW TUMBLE(o.event_time, 5m)
GROUP BY u.country, u.tier;

-- Left join: all orders with optional product details
SELECT
    o.order_id,
    o.quantity,
    o.unit_price,
    p.product_name,
    p.category
FROM orders o
LEFT JOIN products p ON o.product_id = p.product_id;

-- VIP customer alerts: high-value orders from premium users
SELECT
    o.order_id,
    u.username,
    u.tier,
    o.quantity * o.unit_price AS order_total
FROM orders o
INNER JOIN users u ON o.user_id = u.user_id
WHERE u.tier = 'premium' AND o.quantity * o.unit_price > 500.0;
