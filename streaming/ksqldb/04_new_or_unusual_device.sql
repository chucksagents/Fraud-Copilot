-- Rule: new_or_unusual_device
-- Flags a successful login from a device that isn't on the customer's
-- trusted-device list (trusted_devices, loaded from data-gen's
-- devices.json). Severity low; the agent decides whether it matters
-- alongside the customer's other alerts.
--
-- Change from the Flink version: Flink flagged the first time it saw any
-- (customer, device) pair, so every customer's own devices fired once
-- after each restart. Checking against the known trusted list only fires
-- on devices that really are unknown, every time they're used.
--
-- Step 1 re-keys successful logins by '<customer_id>:<device_id>' so the
-- join lines up with trusted_devices' key. Step 2 is a LEFT JOIN that
-- keeps only logins with no matching trusted device.

CREATE STREAM IF NOT EXISTS login_by_device
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.internal.login-by-device',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  CONCAT(customer_id, ':', device_id) AS device_key,
  event_id,
  customer_id,
  device_id,
  ip_address,
  `location`,
  auth_method
FROM login_stream
WHERE success = TRUE
PARTITION BY CONCAT(customer_id, ':', device_id)
EMIT CHANGES;

CREATE STREAM IF NOT EXISTS alerts_new_or_unusual_device
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.alerts.new-or-unusual-device',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  l.device_key AS alert_key,
  UUID() AS `alert_id`,
  TIMESTAMPTOSTRING(l.ROWTIME, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS `generated_at`,
  l.customer_id AS `customer_id`,
  CAST(NULL AS STRING) AS `account_id`,
  'new_or_unusual_device' AS `rule_triggered`,
  'low' AS `severity`,
  ARRAY[l.event_id] AS `related_event_ids`,
  MAP(
    'device_id' := l.device_id,
    'auth_method' := l.auth_method,
    'ip_address' := l.ip_address,
    'city' := l.`location`->city,
    'country' := l.`location`->country
  ) AS `evidence`,
  'new' AS `status`
FROM login_by_device l
LEFT JOIN trusted_devices d ON l.device_key = d.device_key
WHERE d.device_key IS NULL
EMIT CHANGES;
