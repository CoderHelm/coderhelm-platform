"""Tests for billing_launch.py against in-memory tables (invented teams).

    python3 -m unittest discover -s scripts -p 'test_billing_*.py'
"""

import datetime
import io
import os
import sys
import unittest
from contextlib import redirect_stdout

sys.path.insert(0, os.path.dirname(__file__))
import billing_launch as bl  # noqa: E402


class Conditional(Exception):
    response = {"Error": {"Code": "ConditionalCheckFailedException"}}


class FakeTable:
    """Enough of a boto3 Table: paged scans that honour the filters the
    script sends, conditional puts, gets."""

    def __init__(self, items=()):
        self.items = {(i["pk"], i["sk"]): dict(i) for i in items}
        self.puts = 0

    def _match(self, item, values):
        if ":p" in values and not item["pk"].startswith(values[":p"]):
            return False
        if ":m" in values and item["sk"] != values[":m"]:
            return False
        if ":s" in values and item["sk"] != values[":s"]:
            return False
        if ":b" in values and item.get("role") != values[":b"]:
            return False
        return True

    def scan(self, ExpressionAttributeValues=None, ExclusiveStartKey=None, **_):
        values = ExpressionAttributeValues or {}
        keys = sorted(self.items)
        start = 0
        if ExclusiveStartKey:
            start = keys.index((ExclusiveStartKey["pk"], ExclusiveStartKey["sk"])) + 1
        page = keys[start:start + 2]
        out = {"Items": [dict(self.items[k]) for k in page if self._match(self.items[k], values)]}
        if start + 2 < len(keys):
            last = page[-1]
            out["LastEvaluatedKey"] = {"pk": last[0], "sk": last[1]}
        return out

    def put_item(self, Item, ConditionExpression=None):
        key = (Item["pk"], Item["sk"])
        if ConditionExpression and key in self.items:
            raise Conditional()
        self.items[key] = dict(Item)
        self.puts += 1

    def get_item(self, Key, ConsistentRead=False):
        k = (Key["pk"], Key["sk"])
        return {"Item": self.items[k]} if k in self.items else {}


LAUNCH = bl.parse_time("2026-12-11T18:00:00Z")
NOW = datetime.datetime(2026, 12, 11, 18, 5, tzinfo=datetime.timezone.utc)


def world():
    main = FakeTable([
        {"pk": "TEAM#acme", "sk": "META", "created_at": "2026-01-02T03:04:05Z"},
        {"pk": "TEAM#globex", "sk": "META", "created_at": "2026-12-11T17:59:59+00:00"},
        {"pk": "TEAM#initech", "sk": "META"},  # no created_at: existed before billing
        {"pk": "TEAM#later", "sk": "META", "created_at": "2026-12-11T18:00:00Z"},
        {"pk": "TEAM#acme", "sk": "WELCOME_SENT"},
        {"pk": "USER#someone", "sk": "META"},
    ])
    billing = FakeTable([
        {"pk": "TEAM#globex", "sk": "BILLING", "plan": "free", "state": "free", "version": 3},
    ])
    settings = FakeTable([
        {"pk": "HYBRID#inst-a", "sk": "INSTALL"},
        {"pk": "HYBRID#inst-a", "sk": "GHLINK#101"},
        {"pk": "HYBRID#inst-a", "sk": "REPLAY#x"},
        {"pk": "HYBRID#inst-b", "sk": "INSTALL"},
        {"pk": "TEAM#acme", "sk": "SETTINGS#MODEL_PROVIDER"},
    ])
    users = FakeTable([
        {"pk": "TEAM#acme", "sk": "USER#1", "role": "billing"},
        {"pk": "TEAM#acme", "sk": "USER#2", "role": "admin"},
    ])
    return main, billing, settings, users


class LaunchTests(unittest.TestCase):
    def test_marks_teams_created_before_launch_and_grandfathers_installs(self):
        main, billing, settings, users = world()
        c = bl.run(main, billing, settings, users, LAUNCH, apply=True, now=NOW)
        self.assertEqual(c["teams_marked_internal"], 2)
        self.assertEqual(c["teams_with_a_billing_row"], 1)
        self.assertEqual(c["installs_grandfathered"], 2)
        self.assertEqual(c["billing_role_records"], 1)
        acme = billing.items[("TEAM#acme", "BILLING")]
        self.assertEqual(
            {k: acme[k] for k in ("plan", "state", "internal", "internal_reason", "internal_set_by", "version")},
            {"plan": "team", "state": "internal", "internal": True, "internal_reason": "launch",
             "internal_set_by": "launch-script", "version": 1},
        )
        self.assertIn(("TEAM#initech", "BILLING"), billing.items)
        self.assertNotIn(("TEAM#later", "BILLING"), billing.items, "created at the launch: Free")
        # An existing row is left alone.
        self.assertEqual(billing.items[("TEAM#globex", "BILLING")]["state"], "free")
        self.assertEqual(billing.items[("HYBRID#inst-a", "RELAYBILL")]["state"], "grandfathered")
        self.assertNotIn(("HYBRID#inst-a#GHLINK#101", "RELAYBILL"), billing.items)
        relay_rows = [k for k in billing.items if k[1] == "RELAYBILL"]
        self.assertEqual(sorted(relay_rows), [("HYBRID#inst-a", "RELAYBILL"), ("HYBRID#inst-b", "RELAYBILL")])
        audits = [v for k, v in billing.items.items() if k[0] == "STAFFAUDIT"]
        self.assertEqual(len(audits), 1)
        self.assertEqual(audits[0]["counts"]["teams_marked_internal"], 2)

    def test_every_install_registered_before_launch_is_grandfathered_whatever_its_row(self):
        main, billing, settings, users = world()
        settings.items[("HYBRID#inst-c", "INSTALL")] = {
            "pk": "HYBRID#inst-c", "sk": "INSTALL", "created_at": "2026-12-11T18:30:00Z"}
        # Rows a billed call or staff wrote before the launch ran.
        billing.items[("HYBRID#inst-a", "RELAYBILL")] = {
            "pk": "HYBRID#inst-a", "sk": "RELAYBILL", "state": "stopped", "version": 4,
            "first_part_at": "2026-12-01T00:00:00Z"}
        billing.items[("HYBRID#inst-b", "RELAYBILL")] = {
            "pk": "HYBRID#inst-b", "sk": "RELAYBILL", "state": "free_month", "version": 1}
        c = bl.run(main, billing, settings, users, LAUNCH, apply=True, now=NOW)
        self.assertEqual(c["installs_moved_to_grandfathered"], 2)
        a = billing.items[("HYBRID#inst-a", "RELAYBILL")]
        self.assertEqual((a["state"], a["version"], a["first_part_at"]),
                         ("grandfathered", 5, "2026-12-01T00:00:00Z"))
        self.assertEqual(billing.items[("HYBRID#inst-b", "RELAYBILL")]["state"], "grandfathered")
        # Registered after the launch: no free relay.
        self.assertNotIn(("HYBRID#inst-c", "RELAYBILL"), billing.items)
        # A second run changes nothing.
        c = bl.run(main, billing, settings, users, LAUNCH, apply=True, now=NOW)
        self.assertEqual(c["installs_moved_to_grandfathered"], 0)
        self.assertEqual(c["installs_with_a_relay_row"], 2)

    def test_a_second_run_changes_nothing(self):
        main, billing, settings, users = world()
        bl.run(main, billing, settings, users, LAUNCH, apply=True, now=NOW)
        before = {k: v for k, v in billing.items.items() if k[0] != "STAFFAUDIT"}
        c = bl.run(main, billing, settings, users, LAUNCH, apply=True, now=NOW)
        after = {k: v for k, v in billing.items.items() if k[0] != "STAFFAUDIT"}
        self.assertEqual(before, after)
        self.assertEqual(c["teams_marked_internal"], 0)
        self.assertEqual(c["installs_grandfathered"], 0)
        self.assertEqual(c["teams_with_a_billing_row"], 3)

    def test_dry_run_writes_nothing_and_counts_the_same(self):
        main, billing, settings, users = world()
        c = bl.run(main, billing, settings, users, LAUNCH, apply=False, now=NOW)
        self.assertEqual(billing.puts, 0)
        self.assertEqual((c["teams_marked_internal"], c["installs_grandfathered"]), (2, 2))

    def test_prints_counts_only(self):
        main, billing, settings, users = world()
        c = bl.run(main, billing, settings, users, LAUNCH, apply=True, now=NOW)
        text = bl.report(c, True)
        for secret in ("acme", "globex", "initech", "inst-a", "TEAM#", "HYBRID#"):
            self.assertNotIn(secret, text)
        self.assertIn("teams marked internal: 2", text)

    def test_main_refuses_a_bad_launch_time(self):
        with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), \
                redirect_stderr_quiet():
            bl.main(["--main-table", "a", "--billing-table", "b", "--settings-table", "c",
                     "--launch-at", "yesterday"])

    def test_other_errors_are_not_swallowed(self):
        class Boom(Exception):
            response = {"Error": {"Code": "ProvisionedThroughputExceededException"}}

        class Broken(FakeTable):
            def put_item(self, Item, ConditionExpression=None):
                raise Boom()

        main, _, settings, users = world()
        with self.assertRaises(Boom):
            bl.run(main, Broken(), settings, users, LAUNCH, apply=True, now=NOW)


class redirect_stderr_quiet:
    def __enter__(self):
        self._old = sys.stderr
        sys.stderr = io.StringIO()

    def __exit__(self, *a):
        sys.stderr = self._old
        return False


if __name__ == "__main__":
    unittest.main()
