#!/usr/bin/env python3
"""
Apply (or tear down) the Fraud-Copilot ksqlDB rules against any ksqlDB
server through its REST API. Standard library only, so it runs on a
laptop, in a throwaway pod on OpenShift, or anywhere with Python 3.

Usage:
  # local stack (infra/nomos-local)
  python3 streaming/ksqldb/apply_ksql.py --url http://localhost:8088

  # just the sources, or a single rule
  python3 streaming/ksqldb/apply_ksql.py --url http://localhost:8088 --files 00_sources.sql

  # Nomos, from inside the cluster (see docs/nomos-runbook.md for finding the URL)
  python3 apply_ksql.py --url http://<ksqldb-service>.confluent.svc.cluster.local:8088

  # tear down: stop our queries and drop our streams/tables (topics are kept)
  python3 streaming/ksqldb/apply_ksql.py --url http://localhost:8088 --drop

--drop only touches objects defined in these .sql files. It never runs
TERMINATE ALL, because the Nomos ksqlDB cluster is shared.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEFAULT_FILES = [
    "00_sources.sql",
    "01_amount_anomaly.sql",
    "02_high_velocity.sql",
    "03_multiple_failed_logins.sql",
    "04_new_or_unusual_device.sql",
    "05_impossible_travel.sql",
    "06_case_actions.sql",
]
STREAMS_PROPERTIES = {"ksql.streams.auto.offset.reset": "earliest"}
OBJECT_RE = re.compile(
    r"CREATE\s+(STREAM|TABLE)\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_][A-Za-z0-9_]*)", re.I
)


def split_statements(sql: str) -> list[str]:
    """Drop full-line `--` comments, then split on semicolons outside quotes."""
    lines = [ln for ln in sql.splitlines() if not ln.strip().startswith("--")]
    text = "\n".join(lines)
    out, buf, in_quote = [], [], False
    for ch in text:
        if ch == "'":
            in_quote = not in_quote
        if ch == ";" and not in_quote:
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt + ";")
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        out.append(tail + ";")
    return out


def post(url: str, statement: str) -> list | dict:
    body = json.dumps({"ksql": statement, "streamsProperties": STREAMS_PROPERTIES}).encode()
    req = urllib.request.Request(
        url.rstrip("/") + "/ksql",
        data=body,
        headers={"Content-Type": "application/vnd.ksql.v1+json; charset=utf-8"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")
        try:
            detail = json.loads(detail).get("message", detail)
        except Exception:
            pass
        raise RuntimeError(detail) from None


def apply(url: str, files: list[str]) -> None:
    for name in files:
        for stmt in split_statements((HERE / name).read_text()):
            first_line = stmt.splitlines()[0]
            try:
                result = post(url, stmt)
            except RuntimeError as e:
                print(f"[FAIL] {name}: {first_line}\n       {e}", file=sys.stderr)
                sys.exit(1)
            status = ""
            if isinstance(result, list) and result:
                status = (result[0].get("commandStatus") or {}).get("message", "")
            print(f"[ok]   {name}: {first_line}  {status}")


def drop(url: str, files: list[str]) -> None:
    objects = []  # (kind, NAME) in creation order
    for name in files:
        for kind, obj in OBJECT_RE.findall((HERE / name).read_text()):
            objects.append((kind.upper(), obj.upper()))
    ours = {obj for _, obj in objects}

    queries = post(url, "SHOW QUERIES;")[0].get("queries", [])
    for q in queries:
        sinks = {s.upper() for s in q.get("sinks", [])}
        if sinks & ours:
            post(url, f"TERMINATE {q['id']};")
            print(f"[term] {q['id']} -> {', '.join(sorted(sinks))}")

    for kind, obj in reversed(objects):
        try:
            post(url, f"DROP {kind} IF EXISTS {obj};")
            print(f"[drop] {kind} {obj}")
        except RuntimeError as e:
            print(f"[warn] DROP {kind} {obj}: {e}", file=sys.stderr)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default="http://localhost:8088", help="ksqlDB server URL")
    p.add_argument("--files", nargs="*", default=DEFAULT_FILES, help="which .sql files, in order")
    p.add_argument("--drop", action="store_true", help="terminate our queries and drop our objects")
    args = p.parse_args()

    if args.drop:
        drop(args.url, args.files)
    else:
        apply(args.url, args.files)


if __name__ == "__main__":
    main()
