"""
Scripted demo trigger: an account-takeover story for one real customer,
sent to Nomos through the ksqlDB relay (KSQL_URL in infra/.env).

  1. 4 failed logins from an unknown IP       -> multiple_failed_logins
  2. successful login, unknown device, abroad  -> new_or_unusual_device
                                                 + impossible_travel
  3. a purchase ~12x the customer's average    -> amount_anomaly
  4. 6 quick small card charges                -> high_velocity

The windowed rules (2 and 4) emit when their window closes: about 3-4
minutes after the trigger, provided traffic keeps flowing. The script
keeps a trickle of normal logins/transactions going for 4 minutes for
exactly that reason. Ctrl-C after the last alert appears.

Run from the repo root:  python3 -m demo.trigger_account_takeover [--customer cust_xxx]
"""

from __future__ import annotations

import argparse
import os
import random
import time
import uuid

from streaming.producers.common import _ksql_insert, _ksql_post, load_fixture


def ev(**kw):
    return {"event_id": str(uuid.uuid4()), **kw}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--customer", default=None)
    p.add_argument("--trickle-seconds", type=int, default=240)
    a = p.parse_args()
    url = os.environ.get("KSQL_URL")
    if not url:
        raise SystemExit("Set KSQL_URL in infra/.env (the Control Center ksqlDB relay).")

    customers = {c["customer_id"]: c for c in load_fixture("customers.json")}
    profiles = {b["customer_id"]: b for b in load_fixture("customer_behavior.json")}
    devices = [d for d in load_fixture("devices.json") if d["trusted"]]
    cid = a.customer or random.choice(list(profiles))
    c, prof = customers[cid], profiles[cid]
    home = c["home_location"]
    acct = c["accounts"][0]
    card = acct["cards"][0]["card_id"]
    own_dev = next((d["device_id"] for d in devices if d["customer_id"] == cid), "dev_unknown_home")
    abroad = {"city": "Lagos", "country": "NG"} if home["country"] != "NG" else {"city": "Oslo", "country": "NO"}
    print(f"Customer {cid} ({home['city']}, {home['country']}), avg spend {prof['avg_transaction_amount']}")

    L, T = "fraud-copilot.login-events", "fraud-copilot.transactions"
    login = lambda dev, ok, loc, ip, reason=None: ev(customer_id=cid, device_id=dev, ip_address=ip,
        location=loc, auth_method="password", success=ok, failure_reason=reason)
    txn = lambda amt, card_id, cat, loc: ev(customer_id=cid, account_id=acct["account_id"], card_id=card_id,
        amount=round(amt, 2), currency="USD", merchant_id="merch_demo_" + cat, merchant_category=cat,
        channel="online", device_id=None, location=loc)
    home_l = {"city": home["city"], "country": home["country"]}
    home_t = {**home_l, "lat": home["lat"], "lon": home["lon"]}
    abroad_t = {**abroad, "lat": 6.5, "lon": 3.4}

    stmts = [_ksql_insert(L, login(own_dev, True, home_l, "73.12.40.8"), None)]
    stmts += [_ksql_insert(L, login(own_dev, False, abroad, "102.89.3.77", "bad_password"), None) for _ in range(4)]
    stmts += [_ksql_insert(L, login("dev_attacker_" + uuid.uuid4().hex[:8], True, abroad, "102.89.3.77"), None)]
    stmts += [_ksql_insert(T, txn(prof["avg_transaction_amount"] * 12, card, "electronics", abroad_t), None)]
    stmts += [_ksql_insert(T, txn(random.uniform(1, 9), card, "gift_cards", abroad_t), None) for _ in range(6)]
    _ksql_post(url, stmts)
    print(f"Sent {len(stmts)} attack events. Instant alerts should appear now; windowed ones in ~3-4 min.")

    others = [x for x in profiles if x != cid]
    end = time.time() + a.trickle_seconds
    while time.time() < end:
        o = customers[random.choice(others)]
        ol = {"city": o["home_location"]["city"], "country": o["home_location"]["country"]}
        _ksql_post(url, [
            _ksql_insert(L, ev(customer_id=o["customer_id"], device_id="dev_bg", ip_address="10.0.0.2",
                location=ol, auth_method="otp", success=True, failure_reason=None), None),
            _ksql_insert(T, ev(customer_id=o["customer_id"], account_id=o["accounts"][0]["account_id"],
                card_id=o["accounts"][0]["cards"][0]["card_id"], amount=round(random.uniform(10, 80), 2),
                currency="USD", merchant_id="merch_bg", merchant_category="grocery", channel="card_present",
                device_id=None, location={**ol, "lat": o["home_location"]["lat"], "lon": o["home_location"]["lon"]}), None),
        ])
        time.sleep(5)
    print("Done. Ask the agent: 'What needs attention right now?'")


if __name__ == "__main__":
    main()
