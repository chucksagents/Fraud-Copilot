# Fraud rules in ksqlDB

Nomos runs self-managed Confluent Platform with ksqlDB but no Flink, so the
five rules from `streaming/flink-sql/` are rewritten here in ksqlDB. The
Flink files stay in the repo for the Confluent Cloud version.

| File | Creates | Writes topic |
|---|---|---|
| `00_sources.sql` | `txn_stream`, `login_stream`, `login_stream_b`, `customer_profiles`, `trusted_devices` | input topics + 2 reference topics |
| `01_amount_anomaly.sql` | stream-table join on the customer's baseline | `fraud-copilot.alerts.amount-anomaly` |
| `02_high_velocity.sql` | 2-min tumbling window per card, `EMIT FINAL` | `fraud-copilot.alerts.high-velocity` |
| `03_multiple_failed_logins.sql` | 3-min tumbling window per customer, `EMIT FINAL` | `fraud-copilot.alerts.multiple-failed-logins` |
| `04_new_or_unusual_device.sql` | left join against trusted devices | `fraud-copilot.alerts.new-or-unusual-device` |
| `05_impossible_travel.sql` | stream-stream join within 20 min | `fraud-copilot.alerts.impossible-travel` |

Apply with `apply_ksql.py` (standard-library Python, talks to the ksqlDB
REST API). On Nomos you can also paste each file into Control Center's
ksqlDB editor; set `auto.offset.reset` to `Earliest` in its properties.

## What changed from the Flink version, and why

- **One topic per rule instead of a shared `fraud-alerts`.** ksqlDB can't
  write several queries into one topic without matching their keys exactly.
  Five topics avoid that, and look clearer in Control Center. The alert API
  subscribes to all of them with the regex `^fraud-copilot\.alerts\..*`
  (`TOPIC_FRAUD_ALERTS` in `infra/.env`).
- **Plain JSON output, not `json-registry`.** The alert API already handles
  both. The JSON field names are lower-case and match
  `docs/schemas/fraud-alert.schema.json`.
- **amount_anomaly compares to the customer's known baseline**
  (`customer_behavior.json`) instead of a running average. This removes the
  old cold-start problem, so you don't need to send a baseline batch first.
- **new_or_unusual_device checks the trusted-device list** (`devices.json`)
  instead of "first time this pair appears". Own devices no longer fire
  once after every restart.
- **Windowed rules emit once per window** (`EMIT FINAL`). Alerts arrive
  when the window closes, not at the first match.

The reference tables are also the beginning of the long-open
`customer-context-api` question: the profile and device data is now in
Kafka, so it's ready for the agent to use.

## Status

**Deployed and verified on Nomos** (ksqlDB 8.1.0) on 2026-11-20. A labelled
test customer, `cust_smoketest_01`, made each of the five rules emit a
correctly shaped alert into its `fraud-copilot.alerts.*` topic. One fix came
out of the test: see the comment at the top of `03_multiple_failed_logins.sql`.

Those test alerts and `smoketest`/`smoke` events are still in the topics. The
alert API will ingest them; either ignore `cust_smoketest_01`, or drop and
re-create with `apply_ksql.py --drop` and then delete the topics in Control
Center.

## Running against Nomos from a laptop

Control Center relays the ksqlDB REST API with no login, so anything that can
open Control Center in a browser can apply the rules and send events:

```bash
KSQL=https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb
python3 streaming/ksqldb/apply_ksql.py --url $KSQL            # (re)apply, idempotent
python3 streaming/ksqldb/apply_ksql.py --url $KSQL --drop     # remove our queries/objects
```

To send events the same way, set `KSQL_URL=$KSQL` in `infra/.env` and use
`--sink ksql` (see `infra/nomos-local/.env.example`).
