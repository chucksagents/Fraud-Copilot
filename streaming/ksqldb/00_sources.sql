-- 00_sources.sql: input streams and reference tables. Run this first.
--
-- Every topic is prefixed `fraud-copilot.` because Nomos is a shared
-- cluster (other teams' topics, e.g. stellar-offers, live next to ours).
-- PARTITIONS=3 on each CREATE makes ksqlDB create the topic if it doesn't
-- exist yet. All co-joined topics must have the same partition count, so
-- keep everything at 3.
--
-- Time semantics: like the Flink version (which used `$rowtime`), every
-- rule uses ROWTIME = the Kafka record timestamp (when the producer sent
-- it), not the `timestamp` field inside the event. `timestamp` is
-- deliberately left out of the column lists below; it's also a reserved
-- word in ksqlDB.
--
-- Column names: unquoted identifiers are upper-cased by ksqlDB, and JSON
-- input fields are matched case-insensitively, so `customer_id` in the
-- JSON fills CUSTOMER_ID here. `location` is backticked to keep it out of
-- any keyword trouble; reference it as `location`->country.

CREATE STREAM IF NOT EXISTS txn_stream (
  event_id STRING,
  customer_id STRING,
  account_id STRING,
  card_id STRING,
  amount DOUBLE,
  currency STRING,
  merchant_id STRING,
  merchant_category STRING,
  channel STRING,
  device_id STRING,
  `location` STRUCT<city STRING, country STRING, lat DOUBLE, lon DOUBLE>
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.transactions',
  VALUE_FORMAT = 'JSON',
  PARTITIONS = 3
);

CREATE STREAM IF NOT EXISTS login_stream (
  event_id STRING,
  customer_id STRING,
  device_id STRING,
  ip_address STRING,
  `location` STRUCT<city STRING, country STRING>,
  auth_method STRING,
  success BOOLEAN,
  failure_reason STRING
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.login-events',
  VALUE_FORMAT = 'JSON',
  PARTITIONS = 3
);

-- A second stream over the same topic. ksqlDB won't join a stream to
-- itself, so impossible_travel joins login_stream to this copy instead.
CREATE STREAM IF NOT EXISTS login_stream_b (
  event_id STRING,
  customer_id STRING,
  device_id STRING,
  ip_address STRING,
  `location` STRUCT<city STRING, country STRING>,
  auth_method STRING,
  success BOOLEAN,
  failure_reason STRING
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.login-events',
  VALUE_FORMAT = 'JSON'
);

-- Reference data, loaded by streaming/producers/reference_loader.py from
-- data-gen/fixtures/. Load it BEFORE starting the producers: a
-- stream-table join only matches table rows that already exist when the
-- stream event arrives.

-- One row per customer: their normal spending baseline. Replaces the
-- Flink version's self-computed trailing average, so there's no
-- cold-start problem any more.
CREATE TABLE IF NOT EXISTS customer_profiles (
  customer_id STRING PRIMARY KEY,
  avg_transaction_amount DOUBLE,
  stddev_transaction_amount DOUBLE,
  avg_daily_transaction_count DOUBLE
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.customer-profiles',
  KEY_FORMAT = 'KAFKA',
  VALUE_FORMAT = 'JSON',
  PARTITIONS = 3
);

-- One row per trusted (customer, device) pair, keyed '<customer_id>:<device_id>'.
-- Replaces the Flink version's "first time we see this pair" logic, which
-- flagged every customer's own devices once after each job restart.
CREATE TABLE IF NOT EXISTS trusted_devices (
  device_key STRING PRIMARY KEY,
  customer_id STRING,
  device_id STRING,
  device_type STRING,
  os STRING
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.trusted-devices',
  KEY_FORMAT = 'KAFKA',
  VALUE_FORMAT = 'JSON',
  PARTITIONS = 3
);
