"""
Load reference data from data-gen/fixtures/ into the two compacted-style
topics the ksqlDB rules join against:

  fraud-copilot.customer-profiles   key = customer_id
      from customer_behavior.json (spending baseline per customer)
  fraud-copilot.trusted-devices     key = '<customer_id>:<device_id>'
      from devices.json, trusted devices only

Run it after streaming/ksqldb/00_sources.sql (which creates the topics)
and before the producers. Re-running is safe: same keys, so the ksqlDB
tables just keep the latest value.

Usage (from the repo root, same env loading as the producers):
  python3 -m streaming.producers.reference_loader --sink kafka
  python3 -m streaming.producers.reference_loader --sink stdout   # dry run
"""

from __future__ import annotations

import argparse

try:
    from .common import Sink, load_fixture
except ImportError:  # run as a plain script from streaming/producers/
    from common import Sink, load_fixture  # type: ignore

PROFILE_FIELDS = (
    "customer_id",
    "avg_transaction_amount",
    "stddev_transaction_amount",
    "avg_daily_transaction_count",
)
DEVICE_FIELDS = ("customer_id", "device_id", "device_type", "os")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--sink", choices=["kafka", "stdout", "file", "ksql"], default="stdout")
    p.add_argument("--profiles-topic", default="fraud-copilot.customer-profiles")
    p.add_argument("--devices-topic", default="fraud-copilot.trusted-devices")
    args = p.parse_args()

    profiles = Sink(args.sink, args.profiles_topic)
    for row in load_fixture("customer_behavior.json"):
        profiles.send({k: row.get(k) for k in PROFILE_FIELDS}, key=row["customer_id"])
    profiles.flush()

    devices = Sink(args.sink, args.devices_topic)
    for d in load_fixture("devices.json"):
        if not d.get("trusted"):
            continue
        devices.send({k: d.get(k) for k in DEVICE_FIELDS}, key=f"{d['customer_id']}:{d['device_id']}")
    devices.flush()

    print(
        f"Loaded {profiles.sent_count} customer profiles -> {args.profiles_topic}, "
        f"{devices.sent_count} trusted devices -> {args.devices_topic} (sink={args.sink})"
    )


if __name__ == "__main__":
    main()
