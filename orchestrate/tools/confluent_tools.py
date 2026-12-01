"""
watsonx Orchestrate tools that talk to Confluent (ksqlDB on Nomos) directly.

No alert API, no database: the agent reads fraud alerts and customer
context straight out of Kafka via ksqlDB pull queries, and writes its
recommended / approved actions back into a Kafka topic
(fraud-copilot.case-actions) with ksqlDB INSERT. That topic is the audit
trail you can show in Control Center.

KSQL_URLS lists the endpoints tried in order: the in-cluster ksqlDB service,
then the Control Center relay of the ksqlDB REST API (no login).
"""

from __future__ import annotations

import datetime as dt
import json

import requests
from ibm_watsonx_orchestrate.agent_builder.tools import tool

# Tried in order; the first one that answers is used for the rest of the run.
# 1. In-cluster ksqlDB service (as listed in Software Hub): direct, plain HTTP.
# 2. Control Center relay (no login): works wherever the route is reachable.
KSQL_URLS = [
    "http://ksqldb.confluent.svc.cluster.local:8088",
    "https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb",
]
_ksql_url: str | None = None
# TechZone routes use a cluster-internal CA. True = verify against the
# system CA bundle; set to a CA-bundle path if verification fails, or to
# False only as a last resort in this demo environment.
TLS_VERIFY = True
TIMEOUT = 30

ALERT_STREAMS = {
    "amount_anomaly": "alerts_amount_anomaly",
    "high_velocity": "alerts_high_velocity",
    "multiple_failed_logins": "alerts_multiple_failed_logins",
    "new_or_unusual_device": "alerts_new_or_unusual_device",
    "impossible_travel": "alerts_impossible_travel",
}
ACTION_TYPES = {"card_lock", "contact_customer", "no_action", "escalate"}
STATUSES = {"recommended", "approved", "rejected"}
_HEADERS = {"Content-Type": "application/vnd.ksql.v1+json; charset=utf-8"}


def _base() -> str:
    """Return the first reachable ksqlDB URL (cached)."""
    global _ksql_url
    if _ksql_url:
        return _ksql_url
    errors = []
    for url in KSQL_URLS:
        try:
            r = requests.get(f"{url}/info", timeout=8, verify=TLS_VERIFY)
            if r.status_code == 200:
                _ksql_url = url
                return url
            errors.append(f"{url}: HTTP {r.status_code}")
        except Exception as e:  # noqa: BLE001
            errors.append(f"{url}: {type(e).__name__}: {e}")
    raise RuntimeError("No ksqlDB endpoint reachable. " + " | ".join(errors))


def _q(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def _pull(sql: str) -> list[dict]:
    """Run a ksqlDB pull query and return rows as dicts keyed by column name."""
    r = requests.post(f"{_base()}/query", headers=_HEADERS,
                      data=json.dumps({"ksql": sql, "streamsProperties": {}}),
                      timeout=TIMEOUT, verify=TLS_VERIFY)
    if r.status_code != 200:
        raise RuntimeError(f"ksqlDB {r.status_code}: {r.text[:300]}")
    body = r.text.strip()
    cols, rows = None, []
    try:  # format A: one JSON array of {"header":...}/{"row":...} objects
        items = json.loads(body)
        if not isinstance(items, list):
            items = [items]
    except json.JSONDecodeError:  # format B: newline-delimited
        items = [json.loads(line) for line in body.splitlines() if line.strip()]
    for it in items:
        if isinstance(it, dict) and "header" in it:
            schema = it["header"].get("schema", "")
            cols = [c.strip().split(" ")[0].strip("`") for c in schema.split(",") if c.strip()]
        elif isinstance(it, dict) and "columnNames" in it:
            cols = it["columnNames"]
        elif isinstance(it, dict) and "row" in it:
            rows.append(it["row"]["columns"])
        elif isinstance(it, list):
            rows.append(it)
        elif isinstance(it, dict) and it.get("@type", "").endswith("error"):
            raise RuntimeError(it.get("message", str(it)))
    cols = cols or [f"col{i}" for i in range(len(rows[0]) if rows else 0)]
    return [dict(zip(cols, row)) for row in rows]


def _exec(sql: str) -> None:
    r = requests.post(f"{_base()}/ksql", headers=_HEADERS,
                      data=json.dumps({"ksql": sql, "streamsProperties": {}}),
                      timeout=TIMEOUT, verify=TLS_VERIFY)
    if r.status_code != 200:
        raise RuntimeError(f"ksqlDB {r.status_code}: {r.text[:300]}")


def _clean_alert(a: dict) -> dict:
    keep = ("alert_id", "generated_at", "customer_id", "account_id",
            "rule_triggered", "severity", "related_event_ids", "evidence")
    return {k: a.get(k) for k in keep}


def _all_alerts(where: str = "") -> list[dict]:
    out = []
    for stream in ALERT_STREAMS.values():
        out += [_clean_alert(a) for a in _pull(f"SELECT * FROM {stream}{where};")]
    out.sort(key=lambda a: a.get("generated_at") or "", reverse=True)
    return out


def _actioned_alert_ids() -> set[str]:
    try:
        return {r.get("ALERT_ID") for r in _pull("SELECT ALERT_ID FROM case_actions;")}
    except RuntimeError:
        return set()


@tool
def check_confluent_connection() -> str:
    """Check that the agent can reach Confluent ksqlDB. Use when another tool fails
    or when the user asks whether the Confluent connection is working.

    Returns:
        The ksqlDB server version and status, or the error encountered.
    """
    try:
        url = _base()
        r = requests.get(f"{url}/info", timeout=TIMEOUT, verify=TLS_VERIFY)
        return f"Connected via {url} -> HTTP {r.status_code}: {r.text[:300]}"
    except Exception as e:  # noqa: BLE001 - surface any network/TLS error to the user
        return str(e)


@tool
def list_fraud_alerts(rule: str = "", severity: str = "", only_open: bool = True, limit: int = 10) -> list[dict]:
    """List the most recent fraud alerts raised by the real-time detection rules
    running in Confluent (ksqlDB), newest first.

    Args:
        rule: Optional rule filter: amount_anomaly, high_velocity,
            multiple_failed_logins, new_or_unusual_device or impossible_travel.
        severity: Optional severity filter: low, medium or high.
        only_open: If true, hide alerts that already have a recorded case action.
        limit: Maximum number of alerts to return.

    Returns:
        A list of alerts with alert_id, generated_at, customer_id, rule_triggered,
        severity and evidence.
    """
    streams = {rule: ALERT_STREAMS[rule]} if rule in ALERT_STREAMS else ALERT_STREAMS
    alerts = []
    for s in streams.values():
        alerts += [_clean_alert(a) for a in _pull(f"SELECT * FROM {s};")]
    if severity:
        alerts = [a for a in alerts if a.get("severity") == severity]
    if only_open:
        done = _actioned_alert_ids()
        alerts = [a for a in alerts if a.get("alert_id") not in done]
    alerts.sort(key=lambda a: a.get("generated_at") or "", reverse=True)
    return alerts[: max(1, limit)]


@tool
def get_alert(alert_id: str) -> dict:
    """Get one fraud alert with its full evidence.

    Args:
        alert_id: The alert's id (a UUID).

    Returns:
        The alert, or {"error": ...} if no alert has that id.
    """
    hits = _all_alerts(f" WHERE `alert_id` = {_q(alert_id)}")
    return hits[0] if hits else {"error": f"no alert with id {alert_id}"}


@tool
def get_customer_context(customer_id: str) -> dict:
    """Get everything Confluent knows about a customer, for investigating an alert:
    their normal spending baseline, trusted devices, recent transactions and logins,
    all their alerts, and any case actions already recorded.

    Args:
        customer_id: The customer's id, e.g. cust_5f560c49f19d.

    Returns:
        A dictionary of the customer's profile, trusted_devices, recent_transactions,
        recent_logins, alerts and case_actions.
    """
    cid = _q(customer_id)
    alerts = _all_alerts(f" WHERE `customer_id` = {cid}")
    alert_ids = {a["alert_id"] for a in alerts}
    txns = _pull(f"SELECT * FROM txn_stream WHERE CUSTOMER_ID = {cid};")
    logins = _pull(f"SELECT * FROM login_stream WHERE CUSTOMER_ID = {cid};")
    try:
        actions = [a for a in _pull("SELECT * FROM case_actions;") if a.get("ALERT_ID") in alert_ids]
    except RuntimeError:
        actions = []
    return {
        "profile": (_pull(f"SELECT * FROM customer_profiles WHERE CUSTOMER_ID = {cid};") or [None])[0],
        "trusted_devices": _pull(f"SELECT * FROM trusted_devices WHERE CUSTOMER_ID = {cid};"),
        "recent_transactions": txns[-15:],
        "recent_logins": logins[-15:],
        "alerts": alerts,
        "case_actions": actions,
    }


@tool
def record_case_action(alert_id: str, action_type: str, status: str = "recommended", notes: str = "") -> str:
    """Record a decision about an alert by writing it to the Kafka topic
    fraud-copilot.case-actions (the audit trail).

    Use status "recommended" for your own recommendation. Use "approved" or
    "rejected" ONLY when the human analyst has explicitly approved or rejected
    the recommendation in this conversation.

    Args:
        alert_id: The alert this action is about.
        action_type: One of card_lock, contact_customer, no_action, escalate.
        status: One of recommended, approved, rejected.
        notes: Short justification citing the evidence.

    Returns:
        Confirmation of what was written to Kafka.
    """
    if action_type not in ACTION_TYPES:
        return f"Invalid action_type {action_type!r}; use one of {sorted(ACTION_TYPES)}"
    if status not in STATUSES:
        return f"Invalid status {status!r}; use one of {sorted(STATUSES)}"
    actor = "fraud_investigation_agent" if status == "recommended" else "analyst"
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    _exec(
        "INSERT INTO case_actions (ALERT_ID, ACTION_TYPE, STATUS, ACTOR, NOTES, RECORDED_AT) VALUES ("
        f"{_q(alert_id)}, {_q(action_type)}, {_q(status)}, {_q(actor)}, {_q(notes)}, {_q(now)});"
    )
    return f"Wrote {status} {action_type} for alert {alert_id} to Kafka topic fraud-copilot.case-actions at {now}."
