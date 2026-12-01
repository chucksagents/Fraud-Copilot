-- Rule: amount_anomaly
-- Flags a transaction more than 5x the customer's baseline average
-- (customer_profiles, loaded from data-gen's customer_behavior.json).
-- Severity is high above 10x, medium otherwise. Same thresholds as the
-- Flink version, but the baseline is now the customer's known profile
-- instead of a running average built from the stream, so the first
-- transaction after startup can be flagged too.
--
-- Output shape (every rule writes the same JSON fields, lower-case,
-- matching docs/schemas/fraud-alert.schema.json): alert_id, generated_at,
-- customer_id, account_id, rule_triggered, severity, related_event_ids,
-- evidence, status.
--
-- Key handling: the join is on customer_id, so customer_id becomes the
-- Kafka record key. ksqlDB requires the key column in the projection
-- (`alert_key` below) and would otherwise leave it out of the JSON value;
-- AS_VALUE() copies it into the value as well, where the alert API reads it.

CREATE STREAM IF NOT EXISTS alerts_amount_anomaly
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.alerts.amount-anomaly',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  t.customer_id AS alert_key,
  UUID() AS `alert_id`,
  TIMESTAMPTOSTRING(t.ROWTIME, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS `generated_at`,
  AS_VALUE(t.customer_id) AS `customer_id`,
  t.account_id AS `account_id`,
  'amount_anomaly' AS `rule_triggered`,
  CASE WHEN t.amount > 10 * p.avg_transaction_amount THEN 'high' ELSE 'medium' END AS `severity`,
  ARRAY[t.event_id] AS `related_event_ids`,
  MAP(
    'amount' := CAST(t.amount AS STRING),
    'baseline_avg_amount' := CAST(p.avg_transaction_amount AS STRING),
    'multiple' := CAST(ROUND(t.amount / p.avg_transaction_amount, 2) AS STRING),
    'merchant_id' := t.merchant_id,
    'merchant_category' := t.merchant_category,
    'card_id' := t.card_id
  ) AS `evidence`,
  'new' AS `status`
FROM txn_stream t
JOIN customer_profiles p ON t.customer_id = p.customer_id
WHERE t.amount > 5 * p.avg_transaction_amount
EMIT CHANGES;
