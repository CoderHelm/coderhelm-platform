"""A release check that is still running is a wait, never a refusal. The
hourly check said "a model this release calls was refused; checking again
daily" while the release's signature was still being checked, minutes
before the check passed. Pending, stalled and refused now each have their
own reason; only a refused model is told to the admins, and the next hourly
check installs once the check has passed.

Run: python3 -m unittest discover -s lambda/tests
"""

import unittest
from datetime import timedelta

import test_updater as t

u = t.u
AT = t.SUNDAY_3AM


class Reasons(unittest.TestCase):
    def test_pending_stalled_and_refused_are_distinct(self):
        v = "v1.1.0"
        refused = {"version": v, "results": [{"model": "m", "status": "fail", "required": True}]}
        self.assertEqual(u.check_hold({"version": v, "pending": True, "results": []}, v), ("pending", u.CHECK_PENDING))
        self.assertEqual(u.check_hold({"version": v, "stalled": True, "results": []}, v), ("stalled", u.CHECK_STALLED))
        self.assertEqual(u.check_hold(refused, v), ("refused", u.CHECK_REFUSED))
        self.assertIsNone(u.check_hold({"version": v, "ok": True, "results": []}, v))
        self.assertIsNone(u.check_hold(refused, "v1.2.0"))
        self.assertEqual(len({u.CHECK_PENDING, u.CHECK_STALLED, u.CHECK_REFUSED}), 3)
        for wait in (u.CHECK_PENDING, u.CHECK_STALLED):
            self.assertNotIn("refused", wait)
            self.assertNotIn("daily", wait)
        # A refused model only waits for a person when it's a model the release needs.
        optional = {"version": v, "results": [{"model": "m", "status": "fail", "required": False}]}
        self.assertIsNone(u.check_hold(optional, v))

    def test_decide_gives_each_its_own_reason(self):
        on = dict(t.ON, channel="stable")
        for record, kind in (({"version": "v1.1.0", "pending": True, "results": []}, "pending"),
                             ({"version": "v1.1.0", "stalled": True, "results": []}, "stalled"),
                             ({"version": "v1.1.0", "results": [{"status": "fail", "required": True}]}, "refused")):
            d = u.decide(AT, on, "v1.0.0", [t.rel("v1.1.0")], {}, record)
            self.assertEqual((d["action"], d["check"]), ("notify", kind))
            self.assertEqual(d["reason"], dict(pending=u.CHECK_PENDING, stalled=u.CHECK_STALLED, refused=u.CHECK_REFUSED)[kind])

    def test_notify_blocked_never_tells_a_wait(self):
        sent = []
        saved = u.notify
        u.notify = lambda *a, **k: sent.append(a[0]) or 1
        self.addCleanup(setattr, u, "notify", saved)
        store = u.Store(t.FakeDynamo(), "t")
        for record in ({"version": "v1.1.0", "pending": True, "results": [{"status": "fail", "required": True}]},
                       {"version": "v1.1.0", "stalled": True, "results": [{"status": "fail", "required": True}]}):
            u.notify_blocked(store, {}, dict(record, checked_at=AT.isoformat()))
        self.assertEqual(sent, [])


class HourlyCheck(unittest.TestCase):
    """The hourly check against a release whose signature is still being checked
    (ModelCheck's install: auto-update on, a daily window, a fake worker)."""

    releases = t.ModelCheck.releases
    tick = t.ModelCheck.tick

    def setUp(self):
        t.ModelCheck.setUp(self)
        self.db.items.pop(("SYSTEM", "MANIFEST#v1.1.0"))
        self.worker.refuse = set()
        self.cb = t.FakeCodeBuild()
        u._clients["codebuild"] = self.cb
        self.addCleanup(u._clients.pop, "codebuild", None)

    def verified(self):
        # The release check reports back: signature and checksums verified.
        self.store.put("MANIFEST#v1.1.0", {"verified": True, "manifest": t.MANIFEST})

    def test_pending_is_a_wait_and_the_next_hour_installs(self):
        # The beta channel at any hour, so the next hourly check is one that may install.
        self.store.put("AUTO_UPDATE", {"auto": True, "channel": "beta", "day": "any"})
        d = self.tick(AT)
        self.assertEqual((d["action"], d["reason"], d["check"]), ("notify", u.CHECK_PENDING, "pending"))
        self.assertTrue(self.store.get("MODEL_CHECK")["pending"])
        # No refusal: nothing to the admins, and no update started.
        self.assertEqual(self.notices, [])
        self.assertEqual([b for b in self.builds if b[2] == "update"], [])
        # Minutes later the check passes; the next hourly check installs.
        self.verified()
        d = self.tick(AT + timedelta(hours=1))
        self.assertEqual(d["action"], "update", d)
        self.assertIn(("v1.1.0", "auto", "update"), self.builds)
        self.assertEqual(self.notices, [])

    def test_a_check_that_didnt_finish_is_started_again_and_says_so(self):
        self.tick(AT)
        mc = self.store.get("MODEL_CHECK")
        mc.update(pending=False, stalled=True)
        self.store.put("MODEL_CHECK", mc)
        state = self.store.get("UPDATE_STATE")
        state["verifying"]["at"] = (AT - timedelta(hours=2)).isoformat()
        self.store.put("UPDATE_STATE", state)
        checks = len([b for b in self.builds if b[2] == "release-check"])
        d = self.tick(AT + timedelta(hours=1))
        self.assertEqual((d["reason"], d["check"]), (u.CHECK_STALLED, "stalled"))
        self.assertEqual(len([b for b in self.builds if b[2] == "release-check"]), checks + 1)
        self.assertEqual(self.notices, [])

    def test_a_refused_model_is_still_told_once(self):
        self.verified()
        self.worker.refuse = {"claude-sonnet-5-5"}
        d = self.tick(AT)
        self.assertEqual((d["reason"], d["check"]), (u.CHECK_REFUSED, "refused"))
        self.assertEqual(self.notices, ["update to v1.1.0 needs your OK"])
        self.tick(AT + timedelta(hours=1))
        self.assertEqual(self.notices, ["update to v1.1.0 needs your OK"])


if __name__ == "__main__":
    unittest.main()
