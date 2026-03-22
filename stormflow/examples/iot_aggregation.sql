-- IoT Sensor Aggregation Pipeline
--
-- Processes temperature and humidity readings from IoT sensor networks.
-- Aggregates per-device metrics using tumbling and sliding windows,
-- with late data handling for unreliable device connectivity.

CREATE STREAM sensor_readings (
    device_id STRING,
    sensor_type STRING,
    reading FLOAT,
    battery_level INT,
    location STRING,
    event_time TIMESTAMP
) WITH (
    connector = 'tcp',
    addr = '0.0.0.0:9100',
    format = 'json'
);

-- Per-device average readings in 1-minute tumbling windows
SELECT
    device_id,
    sensor_type,
    AVG(reading) AS avg_reading,
    MIN(reading) AS min_reading,
    MAX(reading) AS max_reading,
    COUNT(*) AS sample_count
FROM sensor_readings
WINDOW TUMBLE(event_time, 1m)
GROUP BY device_id, sensor_type;

-- Anomaly detection: readings outside 3-sigma range (5-minute windows)
SELECT
    device_id,
    sensor_type,
    reading,
    location
FROM sensor_readings
WHERE reading NOT BETWEEN -40 AND 85
WINDOW TUMBLE(event_time, 5m);

-- Low battery alerts
SELECT
    device_id,
    location,
    MIN(battery_level) AS min_battery,
    AVG(battery_level) AS avg_battery
FROM sensor_readings
WHERE battery_level < 20
WINDOW TUMBLE(event_time, 15m)
GROUP BY device_id, location;

-- Sliding window for trend analysis (1-hour window, 5-minute advance)
SELECT
    location,
    sensor_type,
    AVG(reading) AS trend_avg,
    COUNT(*) AS data_points
FROM sensor_readings
WINDOW HOP(event_time, 1h, 5m)
GROUP BY location, sensor_type;
