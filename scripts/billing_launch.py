#!/usr/bin/env python3
"""Billing launch: every team that exists now is internal, every registered
relay install is grandfathered.

Runs once at the first deploy of the billing code, against the deployment's
own tables (never a list in source): teams created after `--launch-at` start
on Free. Dry run by default; `--apply` writes. Running it again changes
nothing (every write is "only if absent").

It prints counts only. No team id, name or install id is printed, logged or
written to a file.

    python3 scripts/billing_launch.py \\
        --main-table coderhelm-prod --billing-table coderhelm-prod-billing-data \\
        --settings-table coderhelm-prod-settings --users-table coderhelm-prod-users \\
        --launch-at 2026-12-11T18:00:00Z [--apply] [--region us-east-1]

What it writes, per team (`pk=TEAM#<id>`, `sk=META`, created before the
launch): a billing row `sk=BILLING` with `{plan: team, state: internal,
internal: true, internal_reason: launch, internal_set_at, internal_set_by:
launch-script, version: 1}` when the team has none. Per relay install
(`pk=HYBRID#<id>`, `sk=INSTALL` in the settings table; replay claims and
GitHub link rows in that partition are skipped): `sk=RELAYBILL {state:
grandfathered}` when it has none. Plus one staff audit entry with the counts.
"""

import argparse
import datetime
import os
import sys

CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def ulid(now):
    """A time-ordered id for the staff audit entry."""
    ms = int(now.timestamp() * 1000)
    rand = int.from_bytes(os.urandom(10), "big")
    n = (ms << 80) | rand
    out = []
    for _ in range(26):
        out.append(CROCKFORD[n & 31])
        n >>= 5
    return "".join(reversed(out))


def parse_time(s):
    if not s:
        return None
    try:
        t = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=datetime.timezone.utc)
    return t


def scan_all(table, **kwargs):
    """Every item a scan returns, across pages."""
    items = []
    start = None
    while True:
        args = dict(kwargs)
        if start:
            args["ExclusiveStartKey"] = start
        r = table.scan(**args)
        items.extend(r.get("Items", []))
        start = r.get("LastEvaluatedKey")
        if not start:
            return items


def is_conditional_failure(e):
    resp = getattr(e, "response", None) or {}
    return resp.get("Error", {}).get("Code") == "ConditionalCheckFailedException"


def put_if_absent(table, item):
    """True when written; False when the item was already there."""
    try:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(pk)")
        return True
    except Exception as e:  # botocore's ClientError, or a test fake's
        if is_conditional_failure(e):
            return False
        raise


def exists(table, pk, sk):
    return "Item" in table.get_item(Key={"pk": pk, "sk": sk}, ConsistentRead=True)


def teams_before(main_table, launch_at):
    """Team ids (`TEAM#...`) whose META was created before the launch. A
    team without a readable `created_at` existed before billing: included."""
    items = scan_all(
        main_table,
        FilterExpression="begins_with(pk, :p) AND sk = :m",
        ExpressionAttributeValues={":p": "TEAM#", ":m": "META"},
        ProjectionExpression="pk, sk, created_at",
    )
    out = []
    for i in items:
        created = parse_time(i.get("created_at"))
        if created is None or created < launch_at:
            out.append(i["pk"])
    return out


def installs(settings_table, launch_at):
    """Installs registered before the launch (`HYBRID#<id>` / `INSTALL`). An
    install without a readable `created_at` existed before billing: included."""
    items = scan_all(
        settings_table,
        FilterExpression="begins_with(pk, :p) AND sk = :s",
        ExpressionAttributeValues={":p": "HYBRID#", ":s": "INSTALL"},
        ProjectionExpression="pk, sk, created_at",
    )
    out = []
    for i in items:
        if i.get("sk") != "INSTALL":
            continue
        created = parse_time(i.get("created_at"))
        if created is None or created < launch_at:
            out.append(i["pk"])
    return out


def billing_role_records(users_table):
    """How many user records hold the older `billing` role (a number only)."""
    if users_table is None:
        return None
    n = 0
    for _ in scan_all(
        users_table,
        FilterExpression="#r = :b",
        ExpressionAttributeNames={"#r": "role"},
        ExpressionAttributeValues={":b": "billing"},
        ProjectionExpression="pk",
    ):
        n += 1
    return n


def run(main_table, billing_table, settings_table, users_table, launch_at, apply, now=None):
    """Returns the counts. Writes only with `apply`."""
    now = now or datetime.datetime.now(datetime.timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    counts = {"teams_marked_internal": 0, "teams_with_a_billing_row": 0,
              "installs_grandfathered": 0, "installs_with_a_relay_row": 0,
              "installs_moved_to_grandfathered": 0,
              "billing_role_records": billing_role_records(users_table)}
    for team in teams_before(main_table, launch_at):
        row = {
            "pk": team, "sk": "BILLING", "plan": "team", "state": "internal",
            "internal": True, "internal_reason": "launch", "internal_set_at": stamp,
            "internal_set_by": "launch-script", "version": 1,
            "updated_at": stamp, "updated_from": "job:billing_launch",
        }
        if apply:
            written = put_if_absent(billing_table, row)
        else:
            written = not exists(billing_table, team, "BILLING")
        counts["teams_marked_internal" if written else "teams_with_a_billing_row"] += 1
    for install in installs(settings_table, launch_at):
        row = {"pk": install, "sk": "RELAYBILL", "state": "grandfathered",
               "version": 1, "grandfathered_at": stamp}
        if apply:
            written = put_if_absent(billing_table, row)
        else:
            written = not exists(billing_table, install, "RELAYBILL")
        if written:
            counts["installs_grandfathered"] += 1
            continue
        # A relay row from before the launch (a billed call, staff): every
        # install registered before the launch is grandfathered whatever it
        # says, keeping its other fields.
        existing = billing_table.get_item(
            Key={"pk": install, "sk": "RELAYBILL"}, ConsistentRead=True
        ).get("Item") or {}
        if existing.get("state") == "grandfathered":
            counts["installs_with_a_relay_row"] += 1
            continue
        if apply:
            moved = dict(existing)
            moved.update({
                "state": "grandfathered",
                "grandfathered_at": stamp,
                "version": int(existing.get("version") or 0) + 1,
                "updated_at": stamp,
            })
            billing_table.put_item(Item=moved)
        counts["installs_moved_to_grandfathered"] += 1
    if apply:
        billing_table.put_item(Item={
            "pk": "STAFFAUDIT", "sk": ulid(now), "kind": "billing.launch",
            "actor": "launch-script", "at": stamp,
            "launch_at": launch_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "counts": {k: v for k, v in counts.items() if v is not None},
        })
    return counts


LABELS = [
    ("teams_marked_internal", "teams marked internal"),
    ("teams_with_a_billing_row", "teams that already had a billing row"),
    ("installs_grandfathered", "installs grandfathered"),
    ("installs_with_a_relay_row", "installs that already had a relay row"),
    ("installs_moved_to_grandfathered", "installs moved to grandfathered"),
    ("billing_role_records", "billing-role records"),
]


def report(counts, apply):
    """The printed report: fixed labels and whole numbers, nothing else."""
    mode = "applied" if apply else "dry run (nothing written; --apply writes)"
    lines = ["billing launch: " + mode]
    for key, label in LABELS:
        value = counts.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            lines.append("%s: %d" % (label, value))
    return "\n".join(lines)


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--main-table", required=True)
    ap.add_argument("--billing-table", required=True)
    ap.add_argument("--settings-table", required=True)
    ap.add_argument("--users-table")
    ap.add_argument("--launch-at", required=True, help="RFC 3339, e.g. 2026-12-11T18:00:00Z")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--region")
    a = ap.parse_args(argv)
    launch_at = parse_time(a.launch_at)
    if launch_at is None:
        ap.error("--launch-at must be an RFC 3339 time")
    import boto3  # only when run for real; the tests pass fakes

    db = boto3.resource("dynamodb", region_name=a.region) if a.region else boto3.resource("dynamodb")
    counts = run(
        db.Table(a.main_table), db.Table(a.billing_table), db.Table(a.settings_table),
        db.Table(a.users_table) if a.users_table else None, launch_at, a.apply,
    )
    print(report(counts, a.apply))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
