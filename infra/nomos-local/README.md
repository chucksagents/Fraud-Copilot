# Local Nomos stand-in

A laptop-sized copy of the Confluent Platform pieces Fraud-Copilot uses on
Nomos: one KRaft broker, Schema Registry and ksqlDB, plus Control Center
(optional). Use it to build and test the ksqlDB rules end to end while
TechZone is down, then run the exact same SQL on Nomos.

Needs Docker Desktop (or another Docker engine) with about 4 GB free for
the containers; 6 GB if you also start Control Center.

## Run the whole pipeline locally

From the repo root, with your venv active:

```bash
# 1. Start Kafka, Schema Registry and ksqlDB (add `--profile ui` for Control Center on :9021)
docker compose -f infra/nomos-local/docker-compose.yml up -d
curl -s localhost:8088/info          # wait until this returns JSON (about 30-60 s)

# 2. Point the producers and alert API at it
cp infra/.env infra/.env.confluent-cloud.bak
cp infra/nomos-local/.env.example infra/.env

# 3. Create the input topics, streams and reference tables
python3 streaming/ksqldb/apply_ksql.py --files 00_sources.sql

# 4. Load reference data (fixtures must exist: python3 data-gen/generators/generate_all.py)
python3 -m streaming.producers.reference_loader --sink kafka

# 5. Create the five rules
python3 streaming/ksqldb/apply_ksql.py --files 01_amount_anomaly.sql 02_high_velocity.sql \
  03_multiple_failed_logins.sql 04_new_or_unusual_device.sql 05_impossible_travel.sql

# 6. Start the alert API (separate terminal)
cd services/alert-api && uvicorn app.main:app --host 0.0.0.0 --port 8010

# 7. Send traffic (from the repo root; the producers must run as modules with -m)
python3 -m streaming.producers.transaction_producer --sink kafka --topic fraud-copilot.transactions \
  --count 600 --anomaly-rate 0.1 --burst-rate 0.1 --rate 10
python3 -m streaming.producers.login_event_producer --sink kafka --topic fraud-copilot.login-events \
  --count 600 --failed-burst-rate 0.15 --new-device-rate 0.1 --travel-rate 0.1 --rate 10

# 8. Check
curl -s localhost:8010/alerts | python3 -m json.tool | head -60
```

You can also inspect things directly in ksqlDB:

```bash
docker compose -f infra/nomos-local/docker-compose.yml exec ksqldb-cli ksql http://ksqldb-server:8088
ksql> SHOW QUERIES;
ksql> SET 'auto.offset.reset'='earliest';
ksql> SELECT * FROM alerts_impossible_travel EMIT CHANGES LIMIT 3;
```

## What to expect

- amount_anomaly, new_or_unusual_device and impossible_travel alerts appear
  within seconds of the matching event.
- high_velocity and multiple_failed_logins appear only after their window
  closes: 2 or 3 minutes plus 15 seconds, and only once later events arrive.
  If they never show up, keep a slow producer running for a few minutes
  (e.g. `--count 200 --rate 1`).

## If a statement fails

`apply_ksql.py` stops at the first error and prints the statement and
ksqlDB's message. These rules are written but haven't been run yet, so
expect a fix or two. Tear down and re-apply after editing:

```bash
python3 streaming/ksqldb/apply_ksql.py --drop
python3 streaming/ksqldb/apply_ksql.py
```

## Reset everything

```bash
docker compose -f infra/nomos-local/docker-compose.yml down -v
rm services/alert-api/alerts.db
```
