# Nomos runbook: working out the setup yourself

> **Update 2026-11-20:** you don't need OpenShift for the Kafka side.
> Control Center relays the ksqlDB REST API at
> `https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb`
> with no login. The five rules are already deployed and verified there
> (`streaming/ksqldb/README.md`), and the producers can send events through
> it with `--sink ksql`. Steps 0-3 below still matter for the alert API, which
> reads Kafka directly and therefore has to run on the cluster, and for the
> Orchestrate side.

Everything in here runs from your laptop with `oc` once TechZone is back,
so you can answer the open questions without asking the admin. Each step
says what to do if you don't have permission to look.

## 0. Log in and get your own project

```bash
oc login --token=... --server=https://api.sc-fin-cp4d.pok-lb.techzone.ibm.com:6443
#   (the OpenShift console's "Copy login command" gives you this line)
oc new-project fraud-copilot          # or whatever name the cluster allows
oc whoami; oc auth can-i get pods -n confluent
```

If `oc auth can-i ... -n confluent` says `no`, skip to the probe in step 2c.

## 1. Look at the Confluent install

```bash
oc get pods -n confluent
oc get svc -n confluent
oc get routes -n confluent
oc get crd | grep -i -E 'confluent|flink'
```

What to look for:
- **ksqlDB service name.** Usually `ksqldb` on port 8088. Its in-cluster
  URL is then `http://ksqldb.confluent.svc.cluster.local:8088`.
- **Schema Registry service.** Usually `schemaregistry` on port 8081.
- **Any route other than Control Center.** For example a Kafka bootstrap
  route, which would mean an external listener your laptop can reach.

## 2. How do clients connect to Kafka? (open question 2)

**2a. Read the Kafka custom resource** (Confluent for Kubernetes):

```bash
oc get kafka -n confluent -o yaml | sed -n '/listeners:/,/^  [a-z]/p'
```

Under `spec.listeners`:
- `internal` with no `authentication` and no `tls` means PLAINTEXT on 9071.
  Use `KAFKA_SECURITY_PROTOCOL=PLAINTEXT`.
- `authentication.type: plain` (or `scram`) means SASL. If `tls.enabled`
  is true it's SASL_SSL, otherwise SASL_PLAINTEXT. Credentials live in the
  Secret named under `jaasConfig.secretRef`.
- `tls.enabled: true` without authentication means SSL. You'll need the CA
  cert; it's usually in a Secret named under `tls.secretRef`.
- An `external` listener means there's a route to Kafka from outside the
  cluster.

**2b. Copy what the Stellar dashboard does.** It's a working client on the
same cluster:

```bash
oc get deploy -n interstellar -o yaml | grep -i -E -A1 'bootstrap|security|sasl|KAFKA'
```

**2c. If you can't read either, probe from your own project.** This throws
away the pod when done:

```bash
oc run kprobe -n fraud-copilot --rm -it --restart=Never \
  --image=edenhill/kcat:1.7.1 -- \
  -b kafka.confluent.svc.cluster.local:9071 -L
```

If it lists brokers and topics (you'll see `stellar-offers`), it's
PLAINTEXT. A hang or an SSL/SASL error means it needs security; go back to
2a or ask the admin just that one question.

## 3. Is there Flink? (open question 3)

```bash
oc get crd | grep -i flink
oc get pods -A 2>/dev/null | grep -i -E 'flink|cmf'
```

- Nothing found: there's no Confluent Platform Flink. Use ksqlDB, which is
  already the plan (`streaming/ksqldb/`).
- `flinkenvironments`/`flinkapplications` CRDs or a `cmf` pod found:
  Confluent Manager for Apache Flink is installed. ksqlDB still works, so
  stay on it for the Dec 18 demo.

## 4. Apply the rules on Nomos

The ksqlDB server only has an in-cluster address, so run `apply_ksql.py`
from a pod in your project:

```bash
oc run ksql-apply -n fraud-copilot --rm -it --restart=Never \
  --image=python:3.12-slim -- bash
# inside the pod: paste in streaming/ksqldb/*.sql and apply_ksql.py
#   (or `oc cp` them in from another terminal), then:
python3 apply_ksql.py --url http://ksqldb.confluent.svc.cluster.local:8088
```

Or paste each `.sql` file into Control Center → ksqlDB → editor, in order,
with `auto.offset.reset = Earliest`.

## 5. What runs where on Nomos

| Component | Runs as | Talks to |
|---|---|---|
| producers + reference loader | a Job/Deployment in your project | Kafka (internal bootstrap) |
| ksqlDB rules | the shared `ksqldb` cluster | Kafka |
| alert-api | Deployment + Route in your project (`infra/openshift/`) | Kafka; serves Orchestrate |
| Orchestrate agent + tools | Software Hub watsonx Orchestrate | alert-api Route |

## Shared-cluster rules

- Prefix everything `fraud-copilot.` (topics) or `FRAUD`/`fraud_` (ksqlDB objects).
- Never run `TERMINATE ALL` or delete topics you didn't create.
  `apply_ksql.py --drop` only touches the objects in our `.sql` files.
- Control Center has no login. Anyone on the network can see your topics,
  so keep the data synthetic.
