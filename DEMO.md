# Confluent + watsonx Orchestrate fraud demo (Nomos)

No OpenShift, no alert API, no database. Two products, talking directly:

    synthetic events --> Confluent topics --> ksqlDB rules --> alert topics
                                                                   |
           analyst <--> watsonx Orchestrate agent  <-- ksqlDB pull queries
                                  |
                                  +--> fraud-copilot.case-actions (Kafka audit trail)

## One-time setup (from your Mac, on the IBM network)

```bash
cd ~/Downloads/fraud-copilot
export KSQL=https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb
echo "KSQL_URL=$KSQL" >> infra/.env

# 1. Rules (already live) + the new case-actions stream. Idempotent.
python3 streaming/ksqldb/apply_ksql.py --url $KSQL

# 2. Reference data: 200 customer baselines + 367 trusted devices
python3 -m streaming.producers.reference_loader --sink ksql

# 3. Orchestrate on Software Hub (check flags with `orchestrate env add --help`)
orchestrate env add -n nomos -u <WxO instance URL from Software Hub> --type cpd
orchestrate env activate nomos
orchestrate models list                       # pick a model, put it in the agent YAML
orchestrate tools import -k python -f orchestrate/tools/confluent_tools.py \
  -r orchestrate/tools/confluent_requirements.txt
orchestrate agents import -f orchestrate/agents/fraud_analyst_agent.yaml
```

First test in the Orchestrate chat: "Is the Confluent connection working?"
(calls check_confluent_connection).

## If check_confluent_connection fails

The tools try `http://ksqldb.confluent.svc.cluster.local:8088` (in-cluster)
first, then the Control Center relay, and the reply says which one worked.
If both fail, the error lists why for each:
- SSL / certificate error on the relay: set `TLS_VERIFY` in
  `confluent_tools.py` to a CA bundle path, or `False` for this demo
  environment only, then re-import the tools.
- Timeouts on both: the tool runtime has no route to either; tell me and
  we'll switch approach.

`KSQL_URL` in `infra/.env` (for scripts on your Mac) must stay the Control
Center relay URL: the `.svc.cluster.local` name only resolves inside the
cluster.

## Running the demo (about 10 minutes of the 20)

1. Show Control Center: `stellar-offers` for "live data on this cluster", then
   the `fraud-copilot.*` topics and ksqlDB → Flow (the rules as a graph).
2. Optional background traffic in a terminal:
   `python3 -m streaming.producers.transaction_producer --sink ksql --topic fraud-copilot.transactions --count 300 --rate 1 --anomaly-rate 0 --burst-rate 0`
3. Trigger the attack: `python3 -m demo.trigger_account_takeover`
   Watch alert topics fill in Control Center (instant: amount, device,
   travel; ~3-4 min: failed logins, velocity).
4. Orchestrate chat: "What needs attention right now?" → "Investigate
   <customer>" → agent explains with evidence and records a recommendation
   → you say "Approved" → agent records the approval.
5. Back in Control Center: `fraud-copilot.case-actions` → Messages shows the
   recommendation and approval landing in Kafka.

Have a screen recording of steps 3-5 as a backup.
