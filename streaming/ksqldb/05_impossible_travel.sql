-- Rule: impossible_travel
-- Flags two successful logins by the same customer from different
-- countries within 20 minutes. Severity high. Same logic as the Flink
-- interval self-join.
--
-- ksqlDB won't join a stream to itself, so this joins login_stream (a)
-- to login_stream_b (b), a second stream over the same topic (see
-- 00_sources.sql). WITHIN (0 SECONDS, 20 MINUTES) means b must be at or
-- up to 20 minutes after a, so each real pair fires once, not mirrored.
-- The GRACE PERIOD bounds how long the join keeps waiting for
-- late-arriving records (ksqlDB defaults to 24 hours otherwise).

CREATE STREAM IF NOT EXISTS alerts_impossible_travel
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.alerts.impossible-travel',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  a.customer_id AS alert_key,
  UUID() AS `alert_id`,
  TIMESTAMPTOSTRING(b.ROWTIME, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS `generated_at`,
  AS_VALUE(a.customer_id) AS `customer_id`,
  CAST(NULL AS STRING) AS `account_id`,
  'impossible_travel' AS `rule_triggered`,
  'high' AS `severity`,
  ARRAY[a.event_id, b.event_id] AS `related_event_ids`,
  MAP(
    'first_country' := a.`location`->country,
    'first_city' := a.`location`->city,
    'second_country' := b.`location`->country,
    'second_city' := b.`location`->city,
    'minutes_apart' := CAST((b.ROWTIME - a.ROWTIME) / 60000 AS STRING),
    'first_ip' := a.ip_address,
    'second_ip' := b.ip_address
  ) AS `evidence`,
  'new' AS `status`
FROM login_stream a
JOIN login_stream_b b
  WITHIN (0 SECONDS, 20 MINUTES) GRACE PERIOD 1 MINUTE
  ON a.customer_id = b.customer_id
WHERE a.success = TRUE
  AND b.success = TRUE
  AND a.event_id <> b.event_id
  AND a.`location`->country <> b.`location`->country
EMIT CHANGES;
