-- Rule: high_velocity
-- Flags a card with 4+ transactions in a 2-minute tumbling window
-- (severity high at 6+). Same thresholds as the Flink version.
--
-- Two steps, because a windowed aggregation produces a TABLE and alerts
-- need per-row fields (a fresh alert_id) that an aggregation can't emit:
--   1. hv_windows: count per card per window. EMIT FINAL emits one row per
--      window, once the window closes, instead of an update at 4, 5, 6...
--   2. hv_windows_stream reads that table's topic back as a stream, and
--      alerts_high_velocity keeps windows at the threshold and turns each
--      into an alert. The threshold lives here rather than in a HAVING
--      clause so the table never emits tombstones for filtered windows.
--
-- EMIT FINAL timing: a window closes only when a later record arrives on
-- the same partition (window end + grace period has passed in "stream
-- time"). If you stop the producers, the last window never closes. During
-- a demo, keep a low background rate of normal transactions running.

CREATE TABLE IF NOT EXISTS hv_windows
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.internal.hv-windows',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  card_id,
  LATEST_BY_OFFSET(customer_id) AS customer_id,
  LATEST_BY_OFFSET(account_id) AS account_id,
  COUNT(*) AS txn_count,
  COLLECT_LIST(event_id) AS event_ids
FROM txn_stream
WINDOW TUMBLING (SIZE 2 MINUTES, GRACE PERIOD 15 SECONDS)
GROUP BY card_id
EMIT FINAL;

CREATE STREAM IF NOT EXISTS hv_windows_stream (
  card_id STRING KEY,
  customer_id STRING,
  account_id STRING,
  txn_count BIGINT,
  event_ids ARRAY<STRING>
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.internal.hv-windows',
  VALUE_FORMAT = 'JSON',
  WINDOW_TYPE = 'TUMBLING',
  WINDOW_SIZE = '2 MINUTES'
);

CREATE STREAM IF NOT EXISTS alerts_high_velocity
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.alerts.high-velocity',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  card_id AS alert_key,
  UUID() AS `alert_id`,
  TIMESTAMPTOSTRING(WINDOWEND, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS `generated_at`,
  customer_id AS `customer_id`,
  account_id AS `account_id`,
  'high_velocity' AS `rule_triggered`,
  CASE WHEN txn_count >= 6 THEN 'high' ELSE 'medium' END AS `severity`,
  event_ids AS `related_event_ids`,
  MAP(
    'transaction_count' := CAST(txn_count AS STRING),
    'window_seconds' := '120',
    'card_id' := card_id
  ) AS `evidence`,
  'new' AS `status`
FROM hv_windows_stream
WHERE txn_count >= 4
EMIT CHANGES;
