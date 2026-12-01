-- Rule: multiple_failed_logins
-- Flags a customer with 3+ failed logins in a 3-minute tumbling window
-- (severity high at 5+). Same thresholds as the Flink version, and the same
-- two-step EMIT FINAL pattern as 02_high_velocity.sql (read the timing note
-- there). Login events carry no account_id, so it's written as NULL.
--
-- Why the window counts failures out of ALL logins instead of filtering
-- with WHERE success = FALSE first: a window only closes when a later
-- record reaches the aggregation. With the filter, only failed logins
-- reached it, so a window could sit open until the next failure happened
-- to land on the same partition. Counting with CASE lets ordinary
-- successful logins advance time and close windows promptly.
-- (Found while smoke-testing on Nomos, 2026-11-20.)
--
-- Tumbling-window caveat (same as Flink): a burst that straddles a
-- 3-minute boundary is split across two windows and may not reach 3 in
-- either.

CREATE TABLE IF NOT EXISTS mfl_windows
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.internal.mfl-windows',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  customer_id,
  SUM(CASE WHEN success = FALSE THEN 1 ELSE 0 END) AS fail_count,
  COLLECT_LIST(CASE WHEN success = FALSE THEN event_id END) AS event_ids,
  COLLECT_SET(failure_reason) AS failure_reasons,
  COLLECT_SET(CASE WHEN success = FALSE THEN ip_address END) AS ip_addresses
FROM login_stream
WINDOW TUMBLING (SIZE 3 MINUTES, GRACE PERIOD 15 SECONDS)
GROUP BY customer_id
EMIT FINAL;

CREATE STREAM IF NOT EXISTS mfl_windows_stream (
  customer_id STRING KEY,
  fail_count INT,
  event_ids ARRAY<STRING>,
  failure_reasons ARRAY<STRING>,
  ip_addresses ARRAY<STRING>
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.internal.mfl-windows',
  VALUE_FORMAT = 'JSON',
  WINDOW_TYPE = 'TUMBLING',
  WINDOW_SIZE = '3 MINUTES'
);

CREATE STREAM IF NOT EXISTS alerts_multiple_failed_logins
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.alerts.multiple-failed-logins',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  customer_id AS alert_key,
  UUID() AS `alert_id`,
  TIMESTAMPTOSTRING(WINDOWEND, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS `generated_at`,
  AS_VALUE(customer_id) AS `customer_id`,
  CAST(NULL AS STRING) AS `account_id`,
  'multiple_failed_logins' AS `rule_triggered`,
  CASE WHEN fail_count >= 5 THEN 'high' ELSE 'medium' END AS `severity`,
  FILTER(event_ids, x => x IS NOT NULL) AS `related_event_ids`,
  MAP(
    'failed_count' := CAST(fail_count AS STRING),
    'window_seconds' := '180',
    'failure_reasons' := ARRAY_JOIN(FILTER(failure_reasons, x => x IS NOT NULL), ','),
    'ip_addresses' := ARRAY_JOIN(FILTER(ip_addresses, x => x IS NOT NULL), ',')
  ) AS `evidence`,
  'new' AS `status`
FROM mfl_windows_stream
WHERE fail_count >= 3
EMIT CHANGES;
