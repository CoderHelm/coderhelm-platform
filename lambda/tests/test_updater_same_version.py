"""An update never replaces an update to the same version. A scheduled update
held for a person (it changes permissions) left no update "running", so the
next hourly check started the same release again: a new change set, and the
one waiting was marked superseded, every hour, and never applied. The next
start for the same version now continues the prepared one.

The replay: the beta channel at any hour, an hourly check and the 5-minute
poll, against a change set CloudFormation takes hours to make.

Run: python3 -m unittest discover -s lambda/tests
"""

import json
import unittest
from datetime import timedelta

import test_updater_native as base

u = base.u
ROLE = base.ROLE
BETA = "v1.1.0-beta.20261105"
NEXT = "v1.2.0-beta.20261106"
START = base.NOW.replace(hour=9, minute=26)
# What widens permissions in this replay: a function URL anyone may call.
WIDENS = [{"ResourceChange": {"Action": "Add", "ResourceType": "AWS::Lambda::Permission", "LogicalResourceId": "PublicInvoke"}}]


def only_fakes(test, fakes):
    """No test here reaches AWS: a client that isn't faked fails the test."""
    saved = u.client

    def client(name, region=None):
        if name not in fakes:
            raise AssertionError(f"{name} would reach AWS")
        return fakes[name]
    u.client = client
    test.addCleanup(setattr, u, "client", saved)


def release(tag, at="2026-10-30T00:00:00Z"):
    return {"tag_name": tag, "name": tag, "body": "", "html_url": "", "published_at": at, "prerelease": True}


class SlowCfn(base.FakeCfn):
    """CloudFormation with a change set per CreateChangeSet: each is made
    after `polls` reads, runs once executed, and the stack ends UPDATE_COMPLETE."""

    def __init__(self, polls):
        super().__init__()
        self.polls = polls
        self.sets = {}
        self.nested["nested-api"] = {"Changes": []}

    def create_change_set(self, **kw):
        self.created.append(kw)
        cs_id = f"arn:cs/{len(self.created)}"
        self.sets[cs_id] = {"reads": 0, "executed": False}
        return {"Id": cs_id}

    def describe_change_set(self, ChangeSetName, StackName=None, IncludePropertyValues=False, NextToken=None):
        if ChangeSetName in self.nested:
            return self.nested[ChangeSetName]
        s = self.sets[ChangeSetName]
        s["reads"] += 1
        if s["executed"]:
            self.cs = {"Status": "CREATE_COMPLETE", "ExecutionStatus": "EXECUTE_COMPLETE"}
        elif s["reads"] <= self.polls:
            self.cs = {"Status": "CREATE_IN_PROGRESS", "ExecutionStatus": "UNAVAILABLE"}
        else:
            self.cs = {"Status": "CREATE_COMPLETE", "ExecutionStatus": "AVAILABLE"}
        return super().describe_change_set(ChangeSetName, StackName, IncludePropertyValues, NextToken)

    def execute_change_set(self, ChangeSetName, StackName):
        super().execute_change_set(ChangeSetName, StackName)
        self.sets[ChangeSetName]["executed"] = True


class HourlyChecks(unittest.TestCase):
    def setUp(self):
        self.store = u.Store(base.FakeDynamo(), "t")
        u._clients["lambda"] = base.FakeLambda()
        self._saved = (u.fetch_template, u.notify, u.model_check)
        u.fetch_template = lambda url, opener=None: base.TEMPLATE
        self.sent = []
        u.notify = lambda subject, text, env=None, **kw: self.sent.append((subject, kw.get("what"))) or 1
        u.model_check = lambda store, env, now, version, *a, **k: {"version": version, "results": [], "checked_at": now.isoformat()}
        self.env = dict(base.ENV, DEPLOY_ROLE_ARN=ROLE)
        self.store.put("AUTO_UPDATE", {"auto": True, "channel": "beta", "day": "any", "gap_hours": 2})
        self.releases = [release(BETA)]
        for v in (BETA, NEXT):
            self.store.put(f"MANIFEST#{v}", {"verified": True, "manifest": None, "template_sha256": base.SHA})

    def tearDown(self):
        u.fetch_template, u.notify, u.model_check = self._saved
        u._clients.pop("cloudformation", None)
        u._clients.pop("lambda", None)

    def replay(self, cfn, hours, start=START):
        """Every hour the check, and every 5 minutes the poll, as the schedules run them."""
        u._clients["cloudformation"] = cfn
        only_fakes(self, {"cloudformation": cfn, "lambda": u._clients["lambda"], "iam": base.FakeIam()})
        out = []
        for h in range(hours):
            at = start + timedelta(hours=h)
            out.append(u.handle({"action": "tick"}, self.env, self.store, at, fetch=lambda repo: self.releases))
            for m in range(5, 60, 5):
                u.handle({"action": "native_poll"}, self.env, self.store, at + timedelta(minutes=m))
        return out

    def history(self):
        return self.store.history(50)

    def test_a_slow_change_set_is_applied_once_and_never_replaced(self):
        # CloudFormation takes about 4 hours to make the change set (48 polls):
        # past the 3 hours an update counts as running, so later checks start it again.
        cfn = SlowCfn(polls=48)
        self.replay(cfn, hours=7)
        self.assertEqual(len(cfn.created), 1, "one change set for one version")
        self.assertEqual(cfn.executed, ["arn:cs/1"])
        self.assertEqual(cfn.deleted, [])
        rows = self.history()
        self.assertEqual([(h["version"], h["status"]) for h in rows], [(BETA, "succeeded")])
        self.assertNotIn("superseded", json.dumps(rows))

    def test_a_held_update_waits_for_a_person_and_isnt_prepared_again(self):
        # Held: it widens permissions. The checks of the next hours change nothing.
        cfn = SlowCfn(polls=3)
        cfn.nested["nested-api"] = {"Changes": WIDENS}
        ticks = self.replay(cfn, hours=6)
        self.assertEqual(len(cfn.created), 1)
        self.assertEqual((cfn.executed, cfn.deleted), ([], []))
        (row,) = self.history()
        self.assertEqual(row["status"], "review")
        self.assertIn("auto-update held: it changes permissions", row["reason"])
        for d in ticks[1:]:
            self.assertEqual(d["action"], "none", d)
            self.assertIn(f"the update to {BETA} is prepared and waits: auto-update held", d["reason"])
        # Told once, with the one thing to do.
        self.assertEqual(self.sent, [(f"update to {BETA} needs your OK", "review")])
        # The admin agrees to the permission change: the same change set applies, and the update ends applied.
        at = START + timedelta(hours=6)
        r = u.handle({"action": "update_now", "version": BETA, "actor": "owner@example.org", "accept_permissions": True},
                     self.env, self.store, at, fetch=lambda repo: self.releases)
        self.assertEqual((r["id"], r.get("continued")), (row["id"], True))
        u.handle({"action": "native_poll"}, self.env, self.store, at + timedelta(minutes=1))
        u.handle({"action": "native_poll"}, self.env, self.store, at + timedelta(minutes=6))
        self.assertEqual((len(cfn.created), cfn.executed), (1, ["arn:cs/1"]))
        rows = self.history()
        self.assertEqual([(h["version"], h["status"]) for h in rows], [(BETA, "succeeded")])
        self.assertEqual(rows[0]["confirmed"]["by"], "owner@example.org")

    def test_auto_update_turned_on_again_applies_the_one_waiting(self):
        cfn = SlowCfn(polls=2)
        u._clients["cloudformation"] = cfn
        self.store.put("AUTO_UPDATE", {"auto": True, "channel": "beta", "day": "any", "gap_hours": 2})
        self.replay(cfn, hours=1)
        self.assertEqual(cfn.executed, ["arn:cs/1"])
        self.assertEqual([h["status"] for h in self.history()], ["succeeded"])

    def test_a_newer_release_still_replaces_the_one_waiting(self):
        cfn = SlowCfn(polls=1)
        cfn.nested["nested-api"] = {"Changes": WIDENS}
        self.replay(cfn, hours=2)
        self.releases = [release(NEXT, "2026-10-31T11:00:00Z"), release(BETA)]
        self.replay(cfn, hours=1, start=START + timedelta(hours=2))
        rows = {h["version"]: h for h in self.history()}
        self.assertEqual(rows[BETA]["status"], "superseded")
        self.assertIn(f"replaced by the update to {NEXT}", rows[BETA]["reason"])
        self.assertEqual(rows[NEXT]["status"], "review")
        self.assertEqual(len(cfn.created), 2)


class RefusedStarts(unittest.TestCase):
    """An hourly check that can't start its update says so once, and the rest
    of the check (reminders, the digest) still runs."""

    def setUp(self):
        self.store = u.Store(base.FakeDynamo(), "t")
        self._saved = (u.notify, u.model_check, u.begin)
        self.sent = []
        u.notify = lambda subject, text, env=None, **kw: self.sent.append((subject, kw.get("what"), kw.get("facts"))) or 1
        u.model_check = lambda store, env, now, version, *a, **k: {"version": version, "results": []}
        self.env = dict(base.ENV, DEPLOY_ROLE_ARN=ROLE)
        self.store.put("AUTO_UPDATE", {"auto": True, "channel": "beta", "day": "any"})

    def tearDown(self):
        u.notify, u.model_check, u.begin = self._saved

    def tick(self, at, why="the release's template isn't the verified one", kind=None):
        def refuse(*a, **k):
            raise (kind or u.StartRefused)(why)
        u.begin = refuse
        return u.handle({"action": "tick"}, self.env, self.store, at, fetch=lambda repo: [release(BETA)])

    def test_a_refusal_that_repeats_is_emailed_once(self):
        d = self.tick(START)
        self.assertEqual(d["action"], "none")
        self.assertIn("couldn't start", d["reason"])
        self.assertEqual(self.sent, [])  # once can be a passing thing
        for h in range(1, 5):
            self.tick(START + timedelta(hours=h))
        self.assertEqual(len(self.sent), 1, self.sent)
        subject, what, facts = self.sent[0]
        self.assertEqual((subject, what), (f"auto-update to {BETA} keeps failing to start", "failed"))
        self.assertIn("isn't the verified one", facts["reason"])
        self.assertIn("Update history", facts["action"])
        only_fakes(self, {"cloudformation": base.FakeCfn(), "iam": base.FakeIam()})
        status = u.handle({"action": "status"}, self.env, self.store, START, fetch=lambda repo: [])
        self.assertEqual(status["auto_refused"]["count"], 5)

    def test_waits_are_never_counted_or_emailed(self):
        # The release still publishing, its template not verified yet, another
        # update being prepared or running: each passes by itself.
        waits = [(u.ReleaseNotReady, "the release is still being published"),
                 (u.ReleaseNotReady, "its template isn't verified yet"),
                 (ValueError, "the update to v1.0.5 is still being prepared; try again in a minute"),
                 (ValueError, "an update is already running")]
        for h, (kind, why) in enumerate(waits * 2):
            d = self.tick(START + timedelta(hours=h), why, kind)
            self.assertEqual(d["action"], "none")
            self.assertIn("waiting", d["reason"])
        self.assertEqual(self.sent, [])
        self.assertNotIn("auto_refused", self.store.get("UPDATE_STATE") or {})
        self.assertEqual(self.store.history(), [])

    def test_a_wait_between_refusals_neither_counts_nor_clears(self):
        self.tick(START)
        self.tick(START + timedelta(hours=1), "an update is already running", ValueError)
        self.assertEqual(self.store.get("UPDATE_STATE")["auto_refused"]["count"], 1)
        self.assertEqual(self.sent, [])
        self.tick(START + timedelta(hours=2))
        self.assertEqual(len(self.sent), 1)

    def test_begin_marks_only_its_recorded_refusals(self):
        # A refusal begin writes as not_started is a StartRefused; a wait is not.
        store = u.Store(base.FakeDynamo(), "t")
        cfn = base.FakeCfn()
        only_fakes(self, {"cloudformation": cfn, "lambda": base.FakeLambda(), "iam": base.FakeIam()})
        u.begin = self._saved[2]
        saved = u.native_propose
        self.addCleanup(setattr, u, "native_propose", saved)
        u.native_propose = lambda *a, **k: (_ for _ in ()).throw(ValueError("the release's template isn't the verified one"))
        with self.assertRaises(u.StartRefused):
            u.begin(store, self.env, START, BETA, "auto", "update", scheduled=True)
        self.assertEqual([h["status"] for h in store.history()], ["not_started"])
        u.native_propose = lambda *a, **k: (_ for _ in ()).throw(u.ReleaseNotReady("still publishing"))
        with self.assertRaises(u.ReleaseNotReady) as cm:
            u.begin(store, self.env, START + timedelta(minutes=1), BETA, "auto", "update", scheduled=True)
        self.assertNotIsInstance(cm.exception, u.StartRefused)
        self.assertEqual(len(store.history()), 1)

    def test_a_start_clears_the_count(self):
        self.tick(START)
        u.begin = lambda *a, **k: {"id": "UPDATE#x", "status": "preparing"}
        u.handle({"action": "tick"}, self.env, self.store, START + timedelta(hours=1), fetch=lambda repo: [release(BETA)])
        self.assertNotIn("auto_refused", self.store.get("UPDATE_STATE"))


if __name__ == "__main__":
    unittest.main()
