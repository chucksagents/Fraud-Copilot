-- case_actions: where the Orchestrate agent writes its recommendations and
-- the analyst's approvals (orchestrate/tools/confluent_tools.py,
-- record_case_action). The topic is the audit trail to show in Control Center.

CREATE STREAM IF NOT EXISTS case_actions (
  alert_id STRING,
  action_type STRING,
  status STRING,
  actor STRING,
  notes STRING,
  recorded_at STRING
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.case-actions',
  VALUE_FORMAT = 'JSON',
  PARTITIONS = 3
);
