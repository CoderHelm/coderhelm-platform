"""Unit tests for the stuck-run sweep's pure helpers.

Run: python3 -m unittest discover -s lambda/tests
"""

import importlib.util
import pathlib
import unittest

HANDLER = pathlib.Path(__file__).resolve().parents[1] / "stuck-run-cleanup" / "handler.py"
_spec = importlib.util.spec_from_file_location("stuck_run_cleanup_handler", HANDLER)
sweep = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sweep)


class OverCeiling(unittest.TestCase):
    def test_under_every_ceiling_is_left_alone(self):
        self.assertIsNone(sweep.over_ceiling({}))
        self.assertIsNone(
            sweep.over_ceiling(
                {
                    "ceil_passes": sweep.MAX_RUN_PASSES,
                    "ceil_continuations": sweep.MAX_RUN_CONTINUATIONS,
                    "ceil_worked_secs": sweep.MAX_RUN_WORKED_SECS,
                    "ceil_spend_usd": sweep.MAX_RUN_SPEND_USD,
                }
            )
        )

    def test_each_ceiling_has_its_own_code(self):
        for field, value, code in [
            ("ceil_passes", sweep.MAX_RUN_PASSES + 1, "ceiling_passes"),
            ("ceil_continuations", sweep.MAX_RUN_CONTINUATIONS + 1, "ceiling_continuations"),
            ("ceil_worked_secs", sweep.MAX_RUN_WORKED_SECS + 1, "ceiling_worked_time"),
            ("ceil_spend_usd", sweep.MAX_RUN_SPEND_USD + 1, "ceiling_spend"),
            ("ceil_tokens", sweep.MAX_RUN_TOKENS + 1, "ceiling_tokens"),
        ]:
            self.assertEqual(sweep.over_ceiling({field: value})[0], code)

    def test_the_teams_own_token_limits_on_the_run_decide(self):
        today = sweep.datetime.now(sweep.timezone.utc).strftime("%Y-%m-%d")
        run = {"ceil_tokens": 700000, "ceil_day": today, "ceil_day_tokens": 600000}
        # Under the defaults.
        self.assertIsNone(sweep.over_ceiling(run))
        # Over the team's lower day limit.
        over = sweep.over_ceiling({**run, "ceil_limit_day": 500000, "ceil_limit_run": 5000000})
        self.assertEqual(over[0], "ceiling_day_tokens")
        self.assertIn("500,000", over[1])
        # Over the team's lower run limit.
        over = sweep.over_ceiling({**run, "ceil_limit_run": 650000, "ceil_limit_day": 9000000})
        self.assertEqual(over[0], "ceiling_tokens")

    def test_the_scan_asks_for_the_limits_the_ceiling_reads(self):
        source = HANDLER.read_text()
        scan = source[source.index('"ProjectionExpression": ('):]
        scan = scan[: scan.index("),")]
        for field in ("ceil_limit_run", "ceil_limit_day", "ceil_day", "ceil_day_tokens"):
            self.assertIn(field, scan)

    def test_the_reason_notes_the_pull_request_or_the_branch(self):
        with_pr = sweep.over_ceiling_reason("the limit", {"pr_url": "https://x/1", "pr_number": 1})
        self.assertIn("https://x/1", with_pr)
        no_pr = sweep.over_ceiling_reason("the limit", {}, "coderhelm/x")
        self.assertIn("`coderhelm/x`", no_pr)
        self.assertIn("Retry", no_pr)

    def test_the_handoff_waits_on_a_person_and_keeps_steps_from_restarting(self):
        update, values = sweep.over_ceiling_update("R1", "ceiling_spend", "why", "now")
        self.assertEqual(values[":new"], "needs_input")
        self.assertEqual(values[":sri"], "needs_input#R1")
        self.assertIs(values[":yes"], True)
        self.assertIn("guard_open = :yes", update)
        self.assertIn("loop_stop_reason = :code", update)

    def test_a_run_over_it_is_ended_whatever_its_last_update_says(self):
        import datetime as dt

        now = dt.datetime.now(dt.timezone.utc).isoformat()
        run = {
            "team_id": "T",
            "run_id": "R",
            "status": "running",
            "updated_at": now,
            "ceil_spend_usd": sweep.MAX_RUN_SPEND_USD + 1,
        }
        updates = []

        class Table:
            def scan(self, **kw):
                return {"Items": [run]}

            def update_item(self, **kw):
                updates.append(kw)

        class Db:
            class meta:
                class client:
                    class exceptions:
                        ConditionalCheckFailedException = KeyError

            def Table(self, _name):
                return Table()

        sweep._dynamodb = Db()
        try:
            out = sweep.handler({}, None)
        finally:
            sweep._dynamodb = None
        self.assertEqual(out["over_ceiling"], 1)
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0]["ExpressionAttributeValues"][":new"], "needs_input")


class LastKnownPass(unittest.TestCase):
    def test_current_pass_wins(self):
        self.assertEqual(sweep.last_known_pass({"current_pass": "implement"}), "implement")

    def test_cleared_pass_falls_back_to_history(self):
        run = {
            "current_pass": "",
            "pass_history": [{"pass": "plan"}, {"pass": "implement"}],
        }
        self.assertEqual(sweep.last_known_pass(run), "implement")

    def test_a_state_is_not_a_pass(self):
        run = {"current_pass": "awaiting_ci", "pass_history": [{"pass": "pr"}]}
        self.assertEqual(sweep.last_known_pass(run), "pr")

    def test_checkpoint_then_trace(self):
        self.assertEqual(sweep.last_known_pass({}, "implement_started", ""), "implement")
        self.assertEqual(sweep.last_known_pass({}, "", "security"), "security")

    def test_nothing_known(self):
        self.assertEqual(sweep.last_known_pass({}), "")


class Message(unittest.TestCase):
    def test_never_unknown_pass(self):
        self.assertNotIn("unknown", sweep.failure_message(""))
        self.assertIn("before its first pass", sweep.failure_message(""))
        self.assertEqual(
            sweep.failure_message("plan"),
            "Run timed out during plan pass (auto-cleanup)",
        )
        self.assertEqual(sweep.BEFORE_FIRST_PASS, "before its first pass")


class Swept(unittest.TestCase):
    def test_only_stuck_working_runs_are_swept(self):
        self.assertEqual(sweep.SWEPT_STATUSES, ("running", "awaiting_ci"))
        for status in ("closed", "cancelled", "completed", "failed", "needs_input"):
            self.assertNotIn(status, sweep.SWEPT_STATUSES)

    def test_closed_is_a_state_not_a_pass(self):
        self.assertIn("closed", sweep.NOT_A_PASS)
        run = {"current_pass": "closed", "pass_history": [{"pass": "implement"}]}
        self.assertEqual(sweep.last_known_pass(run), "implement")


class Rounds(unittest.TestCase):
    NOW = sweep.datetime(2026, 10, 26, 15, 0, tzinfo=sweep.timezone.utc)

    def test_a_round_inside_its_own_budget_is_not_swept(self):
        # The run is days old; its round started a few minutes ago.
        run = {
            "created_at": "2026-10-20T09:00:00+00:00",
            "round": {"state": "running", "deadline_at": "2026-10-26T15:05:00+00:00"},
        }
        self.assertTrue(sweep.round_in_budget(run, self.NOW))
        # Past the deadline and the grace period, it is.
        late = self.NOW + sweep.timedelta(seconds=300 + sweep.ROUND_SWEEP_GRACE_SECONDS + 1)
        self.assertFalse(sweep.round_in_budget(run, late))

    def test_a_round_without_a_deadline_uses_its_start_and_the_budget(self):
        run = {"round": {"state": "running", "started_at": "2026-10-26T14:55:00+00:00"}}
        self.assertTrue(sweep.round_in_budget(run, self.NOW))

    def test_a_parked_round_or_no_round_has_no_budget_to_wait_for(self):
        self.assertFalse(sweep.round_in_budget({}, self.NOW))
        parked = {"round": {"state": "pending", "deadline_at": "2026-10-26T16:00:00+00:00"}}
        self.assertFalse(sweep.round_in_budget(parked, self.NOW))

    def test_a_stuck_run_with_an_open_pr_is_not_failed(self):
        run = {
            "pr_number": 4,
            "current_pass": "implement",
            "round": {
                "kind": "review_fix",
                "number": 3,
                "feedback": "Add the button",
                "wip_branch": "coderhelm-wip/feature/x",
                "base_sha": "abc",
            },
        }
        self.assertTrue(sweep.has_pull_request(run))
        rec = sweep.incomplete_record(run, "implement", "2026-10-26T15:00:00+00:00")
        self.assertEqual(rec["kind"], "review_fix")
        self.assertEqual(rec["number"], 3)
        self.assertEqual(rec["feedback"], "Add the button")
        self.assertEqual(rec["wip_branch"], "coderhelm-wip/feature/x")
        self.assertEqual(rec["base_sha"], "abc")
        line = sweep.status_line(rec["reason"])
        self.assertTrue(line.startswith("Pull request open; the last fix round didn't finish:"))
        self.assertNotIn("failed", line.lower())

    def test_a_stuck_resume_keeps_what_the_unfinished_round_was_asked(self):
        left = {
            "kind": "feedback",
            "feedback": "Say it shorter",
            "scoped": False,
            "wip_branch": "coderhelm-wip/feature/x",
            "base_sha": "abc",
            "held": True,
            "asked": ["m2"],
            "stalled": 1,
            "took_up": '{"security":true,"planned":null}',
        }
        run = {"pr_number": 4, "current_pass": "feedback", "round_incomplete": left}
        rec = sweep.incomplete_record(run, "feedback", "2026-10-26T15:00:00+00:00")
        self.assertEqual({k: rec[k] for k in left}, left)
        # A round of its own on the run is the one that stopped.
        run["round"] = {"kind": "review_fix", "feedback": "Add the button"}
        rec = sweep.incomplete_record(run, "feedback", "2026-10-26T15:00:00+00:00")
        self.assertEqual((rec["kind"], rec["feedback"]), ("review_fix", "Add the button"))
        self.assertFalse(rec["held"])

    def test_the_round_kind_falls_back_to_the_pass(self):
        self.assertEqual(sweep.round_kind({}, "ci_fix:2"), "ci_fix")
        self.assertEqual(sweep.round_kind({}, "feedback"), "feedback")
        self.assertEqual(sweep.round_kind({}, "implement"), "review_fix")
        self.assertEqual(sweep.round_kind({}, "security_fix:1"), "security_fix")

    def test_no_pr_means_no_pr(self):
        self.assertFalse(sweep.has_pull_request({}))
        self.assertFalse(sweep.has_pull_request({"pr_number": 0, "pr_url": ""}))
        self.assertTrue(sweep.has_pull_request({"pr_url": "https://example.com/pull/1"}))


if __name__ == "__main__":
    unittest.main()


class StepQueued(unittest.TestCase):
    NOW = sweep.datetime(2026, 10, 28, 12, 0, tzinfo=sweep.timezone.utc)

    def at(self, minutes):
        return (self.NOW - sweep.timedelta(minutes=minutes)).isoformat()

    def test_a_queued_step_not_started_is_not_stuck(self):
        run = {"updated_at": self.at(40), "step_queued_at": self.at(39)}
        self.assertTrue(sweep.step_queued(run, self.NOW))

    def test_a_started_step_that_died_is_swept(self):
        run = {"updated_at": self.at(30), "step_queued_at": self.at(45)}
        self.assertFalse(sweep.step_queued(run, self.NOW))

    def test_a_step_queued_too_long_is_swept(self):
        run = {"updated_at": self.at(60 * 8), "step_queued_at": self.at(60 * 7)}
        self.assertFalse(sweep.step_queued(run, self.NOW))

    def test_no_step_queued(self):
        self.assertFalse(sweep.step_queued({"updated_at": self.at(30)}, self.NOW))


class LocalWait(unittest.TestCase):
    NOW = StepQueued.NOW

    def ts(self, minutes_from_now):
        return int((self.NOW + sweep.timedelta(minutes=minutes_from_now)).timestamp())

    def at(self, minutes_ago):
        return (self.NOW - sweep.timedelta(minutes=minutes_ago)).isoformat()

    def test_a_cloud_run_is_never_held_here(self):
        run = {"executor": "cloud", "local_state": "running", "lease_until": self.ts(5)}
        self.assertFalse(sweep.local_wait(run, self.NOW))

    def test_a_run_waiting_for_its_machine_within_its_fallback_is_left_alone(self):
        for state in ("queued", "offered", "waiting_for_machine", "awaiting_start"):
            run = {"executor": "local", "local_state": state, "local_fallback_at": self.ts(10)}
            self.assertTrue(sweep.local_wait(run, self.NOW), state)

    def test_a_live_lease_is_left_alone(self):
        run = {"executor": "local", "local_state": "running", "lease_until": self.ts(2)}
        self.assertTrue(sweep.local_wait(run, self.NOW))

    def test_past_its_wait_and_the_grace_it_is_swept(self):
        run = {
            "executor": "local",
            "local_state": "running",
            "lease_until": self.ts(-120),
            "local_fallback_at": self.ts(-120),
            "updated_at": self.at(120),
        }
        self.assertFalse(sweep.local_wait(run, self.NOW))

    def test_a_run_waiting_on_its_person_waits_a_bounded_time(self):
        run = {"executor": "local", "local_state": "limit", "updated_at": self.at(60)}
        self.assertTrue(sweep.local_wait(run, self.NOW))
        old = {"executor": "local", "local_state": "needs_answer", "updated_at": self.at(60 * 80)}
        self.assertFalse(sweep.local_wait(old, self.NOW))

    def test_an_interrupted_run_is_left_until_the_cloud_takes_it(self):
        run = {
            "executor": "local", "local_state": "interrupted", "lease_until": self.ts(2),
            "local_fallback_at": 0, "updated_at": self.at(300),
        }
        self.assertTrue(sweep.local_wait(run, self.NOW))
        quiet = {**run, "lease_until": self.ts(-90), "local_fallback_at": self.ts(240)}
        self.assertTrue(sweep.local_wait(quiet, self.NOW))
        self.assertFalse(sweep.local_wait({**quiet, "local_fallback_at": self.ts(-60)}, self.NOW))

    def test_a_started_run_with_no_time_waits_for_its_machine(self):
        run = {
            "executor": "local", "local_state": "offered", "local_fallback_at": 0,
            "updated_at": self.at(180),
        }
        self.assertTrue(sweep.local_wait(run, self.NOW))
        self.assertFalse(sweep.local_wait({**run, "updated_at": self.at(60 * 73)}, self.NOW))

    def test_a_run_that_finished_or_moved_is_not_waiting(self):
        for state in ("pushed", "moved_to_cloud", "check_failed", "refused"):
            run = {"executor": "local", "local_state": state, "lease_until": self.ts(5)}
            self.assertFalse(sweep.local_wait(run, self.NOW), state)


class Landing(unittest.TestCase):
    """Finished work from a machine is landed again, never failed first."""

    LANDING = {
        "team_id": "T", "run_id": "R", "round": 1, "epoch": 3,
        "upload_key": "local-runs/T/R/1/upload-1.json", "regenerate": [], "flags": [],
    }

    def sweep_one(self, **more):
        import datetime as dt
        import json

        now = dt.datetime.now(dt.timezone.utc)
        run = {
            "team_id": "T", "run_id": "R", "status": "running", "executor": "local",
            "local_state": "checking", "local_round": 1, "lease_until": 0,
            "lease_epoch": 4, "local_landing_epoch": 4,
            "local_fallback_at": 0, "local_landing": json.dumps(self.LANDING),
            "updated_at": (now - dt.timedelta(hours=3)).isoformat(), **more,
        }
        updates, sent = [], []

        class Table:
            def scan(self, **kw):
                return {"Items": [run]}

            def update_item(self, **kw):
                updates.append(kw)

            def query(self, **kw):
                return {"Items": []}

            def get_item(self, **kw):
                return {}

        class Db:
            class meta:
                class client:
                    class exceptions:
                        ConditionalCheckFailedException = KeyError

            def Table(self, _name):
                return Table()

        class Queue:
            def send_message(self, **kw):
                sent.append(json.loads(kw["MessageBody"]))

        before = (sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL)
        sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL = Db(), Queue(), "q"
        try:
            sweep.handler({}, None)
        finally:
            sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL = before
        failed = [u for u in updates if u["ExpressionAttributeValues"].get(":new") == "failed"]
        self.updates = updates
        return sent, failed

    def ago(self, minutes):
        import time

        return int(time.time()) - minutes * 60

    def test_a_refused_upload_is_named_when_its_run_ends(self):
        said = "CoderHelm refused the work its machine sent"
        for more in ({"pr_number": 7}, {}):
            self.sweep_one(local_state="refused", local_landing="", **more)
            (ended,) = self.updates
            values = ended["ExpressionAttributeValues"]
            why = values[":inc"]["reason"] if more else values[":err"]
            self.assertIn(said, why)
            self.assertNotIn("time limit", why)
        # Its round went to the cloud since.
        self.sweep_one(executor="cloud", local_state="refused", local_landing="", pr_number=7)
        (ended,) = self.updates
        self.assertIn("time limit", ended["ExpressionAttributeValues"][":inc"]["reason"])

    def test_only_a_run_that_didnt_move_since_it_was_read_is_ended(self):
        self.sweep_one(executor="cloud", local_state="", local_landing="", pr_number=7)
        (ended,) = self.updates
        was = ended["ExpressionAttributeValues"][":was"]
        self.assertIn("updated_at = :was", ended["ConditionExpression"])
        self.assertTrue(was)
        # A run that never said when it moved is ended as one that still doesn't.
        created = "2026-10-26T10:00:00+00:00"
        self.sweep_one(
            executor="cloud", local_state="", local_landing="", updated_at=None, created_at=created
        )
        for u in self.updates:
            self.assertIn("attribute_not_exists(updated_at)", u["ConditionExpression"])

    def test_a_move_to_the_cloud_with_work_goes_on(self):
        sent, _ = self.sweep_one(
            executor="cloud", local_state="moved_to_cloud", local_round=2
        )
        self.assertEqual(sent, [{**self.LANDING, "type": "LocalLand"}])
        sent, _ = self.sweep_one(executor="cloud", local_landing="")
        self.assertEqual(sent, [])

    def test_a_queued_step_that_goes_on_from_it_is_waited_for(self):
        import datetime as dt

        queued = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=30)
        sent, updates = self.sweep_one(
            local_state="pushed", step_queued_at=queued.isoformat()
        )
        self.assertEqual((sent, updates), ([], []))

    def test_a_quiet_landing_is_sent_again(self):
        sent, failed = self.sweep_one(local_landing_sent_at=self.ago(20))
        self.assertEqual(sent, [{**self.LANDING, "type": "LocalLand"}])
        self.assertEqual(failed, [])

    def test_one_just_queued_or_being_worked_on_is_left_alone(self):
        for more in (
            {"local_landing_sent_at": self.ago(2)},
            {"local_landing_sent_at": self.ago(60), "lease_until": self.ago(-2)},
        ):
            self.assertEqual(self.sweep_one(**more), ([], []))

    def test_a_run_nobody_started_again_ends_and_says_where_its_work_is(self):
        import datetime as dt

        now = dt.datetime.now(dt.timezone.utc)
        for more, says in (
            ({"local_checkpoint": "k"}, "Nothing was removed: the work it sent"),
            ({}, "It had sent no work"),
            ({"local_state": "held_files"}, "Nothing was removed: its work is kept"),
            ({"pr_number": 7}, "Nothing on its pull request was removed"),
            ({"status": "awaiting_ci", "pr_number": 7}, "Nothing on its pull request was removed"),
            ({"local_checkpoint": "k", "local_round_kind": "plan"}, "It was still planning"),
            ({"local_state": "queued"}, "for its machine to take it"),
            ({"local_state": "offered", "local_checkpoint": "k"}, "the work it sent"),
        ):
            waits = {"local_state": "awaiting_start", "local_landing": "", **more}
            day = {**waits, "updated_at": (now - dt.timedelta(hours=24)).isoformat()}
            self.assertEqual(self.sweep_one(**day), ([], []), says)
            late = {**waits, "updated_at": (now - dt.timedelta(hours=73)).isoformat()}
            self.sweep_one(**late)
            self.assertEqual(len(self.updates), 1, says)
            values = self.updates[0]["ExpressionAttributeValues"]
            why = values.get(":err") or values[":inc"]["reason"]
            self.assertIn("waited 3 days", why)
            self.assertIn(says, why)
            self.assertIn("Retry", why)
            update = self.updates[0]["UpdateExpression"].split(" REMOVE ")
            self.assertIn("local_wait_ended = :now", update[0])

    def test_a_run_that_went_on_since_it_was_read_is_not_ended(self):
        import datetime as dt

        old = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=73)
        waits = {"local_state": "awaiting_start", "local_landing": "", "updated_at": old.isoformat()}
        for epoch, says in ((4, "lease_epoch = :was_epoch"), (None, "attribute_not_exists(lease_epoch)")):
            self.sweep_one(**waits, lease_epoch=epoch)
            only = self.updates[0]["ConditionExpression"]
            self.assertIn("local_state = :was_state", only)
            self.assertIn(says, only)
            values = self.updates[0]["ExpressionAttributeValues"]
            self.assertEqual((values[":was_state"], values.get(":was_epoch")), ("awaiting_start", epoch))

    def test_another_stop_says_nothing_of_a_wait(self):
        _, failed = self.sweep_one(local_state="running", local_landing="")
        self.assertNotIn("waited", failed[0]["ExpressionAttributeValues"][":err"])
        self.assertNotIn("local_wait_ended", failed[0]["UpdateExpression"])

    def test_after_enough_tries_the_run_ends_and_keeps_its_landing(self):
        sent, failed = self.sweep_one(
            local_landing_sent_at=self.ago(60), local_landing_sends=sweep.LANDING_MAX_SENDS
        )
        self.assertEqual(sent, [])
        self.assertEqual(len(failed), 1)
        self.assertNotIn("local_landing", failed[0]["UpdateExpression"])

    def test_an_earlier_rounds_landing_is_not_sent(self):
        import json

        sent, _ = self.sweep_one(local_round=2)
        self.assertEqual(sent, [])
        # Unless it came back for the cloud's checks.
        back = {**self.LANDING, "cloud": "it was asleep"}
        sent, _ = self.sweep_one(local_round=2, local_landing=json.dumps(back))
        self.assertEqual(sent, [{**back, "type": "LocalLand"}])

    def test_a_landing_the_run_moved_on_without_is_not_sent(self):
        for more in (
            {"lease_epoch": 5},
            {"local_landing_epoch": None},
            {"executor": "cloud", "lease_epoch": 6},
        ):
            self.assertEqual(self.sweep_one(**more)[0], [], more)

    def test_a_fix_round_of_a_completed_run_is_landed_or_left_to_retry(self):
        sent, _ = self.sweep_one(status="completed", pr_number=7)
        self.assertEqual(sent, [{**self.LANDING, "type": "LocalLand"}])
        done = {
            "status": "completed", "pr_number": 7,
            "local_landing_sent_at": self.ago(60),
            "local_landing_sends": sweep.LANDING_MAX_SENDS,
        }
        sent, failed = self.sweep_one(**done)
        self.assertEqual((sent, failed), ([], []))
        self.assertIn(":inc", self.updates[0]["ExpressionAttributeValues"])
        # Said once, and a run with nothing left to land is never touched.
        self.sweep_one(**done, round_incomplete={"kind": "ci_fix"})
        self.assertEqual(self.updates, [])
        self.sweep_one(status="completed", local_landing="")
        self.assertEqual(self.updates, [])

    def test_a_run_that_waits_for_a_person_is_landed_or_left_to_retry(self):
        waits = {"status": "needs_input", "pr_number": 7, "waiting_on": '{"action": "Answer"}'}
        sent, _ = self.sweep_one(**waits)
        self.assertEqual(sent, [{**self.LANDING, "type": "LocalLand"}])
        sent, failed = self.sweep_one(
            **waits, local_landing_sent_at=self.ago(60),
            local_landing_sends=sweep.LANDING_MAX_SENDS,
        )
        self.assertEqual(failed, [])
        self.assertNotIn("LocalLand", [m["type"] for m in sent])
        values = self.updates[0]["ExpressionAttributeValues"]
        self.assertEqual((":inc" in values, values[":status"]), (True, "needs_input"))
        # Its person has it: nothing lands.
        sent, _ = self.sweep_one(**waits, local_state="taken_over", lease_epoch=5)
        self.assertEqual(sent, [])

    def a_round(self, minutes, **more):
        import datetime as dt

        now = dt.datetime.now(dt.timezone.utc)
        return {
            "kind": "feedback", "number": 2, "state": "running", "feedback": "Rename it",
            "started_at": (now - dt.timedelta(minutes=minutes + 13)).isoformat(),
            "deadline_at": (now - dt.timedelta(minutes=minutes)).isoformat(),
            "wip_branch": "coderhelm-wip/fern-12", **more,
        }

    def test_a_dead_round_never_holds_back_a_fix_for_good(self):
        parked = {"state": "pending"}
        for clears, more in (
            (True, {}),
            (True, {"status": "failed"}),
            # It works, or a worker still writes.
            (False, {"round": self.a_round(-5)}),
            (False, {"writer_until": self.ago(-5)}),
            # Its next step can still come.
            (False, {"round": self.a_round(30, **parked), "updated_at": ""}),
            (True, {"round": self.a_round(500, **parked), "updated_at": ""}),
            # Without a branch the fix takes its place; without a fix nothing waits.
            (False, {"round": self.a_round(30, wip_branch="")}),
            (False, {"local_follow_next": "[]"}),
        ):
            here = {"local_state": "pushed", "local_landing": ""}
            run = {**self.waits(round=self.a_round(30), **here), **more}
            del run["round_incomplete"]
            self.sweep_one(**run)
            self.assertEqual(len(self.updates), int(clears), more)
            if clears:
                self.assertIn("REMOVE #round", self.updates[0]["UpdateExpression"])
                left = self.updates[0]["ExpressionAttributeValues"][":inc"]
                self.assertEqual(
                    (left["kind"], left["wip_branch"], left["feedback"]),
                    ("feedback", "coderhelm-wip/fern-12", "Rename it"),
                )

    def test_a_machine_that_sleeps_never_makes_its_round_a_dead_one(self):
        import datetime as dt

        # Overnight, and over a long weekend: closed, offline, or waiting for
        # its person, with every clock of the round long over.
        for hours in (10, 100):
            quiet = {
                "updated_at": (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=hours)).isoformat(),
                "lease_until": self.ago(hours * 60), "local_fallback_at": self.ago(hours * 60 - 10),
                "local_landing": "", "executor": "local",
            }
            for state in (
                "queued", "offered", "awaiting_start", "waiting_for_machine", "running", "uploading",
                "checking", "stopped_reporting", "limit", "needs_answer", "held_files",
                "interrupted", "taken_over",
            ):
                for parked in ("running", "pending"):
                    run = self.waits(
                        round=self.a_round(hours * 60, state=parked), local_state=state, **quiet
                    )
                    del run["round_incomplete"]
                    self.sweep_one(**run)
                    self.assertEqual(self.updates, [], (hours, state, parked))

    def test_a_run_that_waited_for_ci_ends_without_its_dead_round(self):
        import datetime as dt

        old = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=40)).isoformat()
        for dead, rnd in ((True, self.a_round(2000)), (False, None)):
            self.sweep_one(
                status="awaiting_ci", pr_number=7, updated_at=old, local_landing="",
                local_state="", executor="cloud", round=rnd,
            )
            last = self.updates[-1]
            self.assertEqual(last["ExpressionAttributeValues"][":new"], "completed")
            for part in ("REMOVE #round", "#inc = :inc"):
                self.assertEqual(part in last["UpdateExpression"], dead)
            self.assertEqual("#round" in last["ExpressionAttributeNames"], dead)

    def waits(self, by="sam", **more):
        import json

        said = [{"ids": ["4"], "message": {"type": "feedback", "trigger_author": by}}]
        return {
            "status": "completed", "pr_number": 7, "round_incomplete": {"kind": "ci_fix"},
            "local_landing_sent_at": self.ago(30),
            "local_landing_sends": sweep.LANDING_MAX_SENDS,
            "local_follow_next": json.dumps(said), **more,
        }

    def test_who_waits_for_work_that_never_landed_is_told_once(self):
        key = self.LANDING["upload_key"]
        over = sweep.LANDING_MAX_SENDS + len(sweep.LANDING_SLOW_SECONDS)
        for tells, more in (
            (True, {}),
            (False, {"local_told_landing": key}),
            (False, {"local_follow_next": "[]"}),
            (False, {"by": "checks[bot]"}),
            (True, {"status": "failed"}),
            # It ends as completed first, and is told then.
            (False, {"status": "running"}),
            # Nothing is left to try: once more.
            (True, {"local_landing_sends": over, "local_told_landing": key}),
            (False, {"local_landing_sends": over, "local_told_landing": f"{key}#over"}),
            (False, {"local_landing_sends": over, "local_landing_sent_at": self.ago(2000)}),
        ):
            sent, _ = self.sweep_one(**self.waits(**more))
            told = [{"what": "given_back"}] if tells else []
            self.assertEqual([m.get("tick") for m in sent], told, more)

    def test_finished_work_a_comment_waits_for_is_sent_for_days(self):
        sends = sweep.LANDING_MAX_SENDS
        for minutes in (60, 1440, 1440, 1440):
            for ago, goes in ((minutes - 5, False), (minutes + 1, True)):
                sent, _ = self.sweep_one(**self.waits(
                    local_landing_sends=sends, local_landing_sent_at=self.ago(ago),
                    local_told_landing=self.LANDING["upload_key"],
                ))
                land = [{**self.LANDING, "type": "LocalLand"}] if goes else []
                self.assertEqual(sent, land, (sends, ago))
            sends += 1
        # The same on a run that failed; without a comment only Retry lands it.
        late = {"status": "failed", "local_landing_sent_at": self.ago(61)}
        for waits, lands in ((self.waits(**late), 1), ({**self.waits(**late), "local_follow_next": ""}, 0)):
            sent, failed = self.sweep_one(**waits)
            self.assertEqual(([m["type"] for m in sent], failed), (["LocalLand"] * lands, []))
        # After about three days it needs a person; and with nobody waiting
        # it is left to Retry at once.
        for more in ({"local_landing_sends": sends}, {"local_follow_next": ""}):
            sent, _ = self.sweep_one(**self.waits(**{"local_landing_sent_at": self.ago(9000), **more}))
            self.assertEqual(sent, [], more)

    def test_a_run_that_waited_for_ci_offers_retry_for_its_landing(self):
        import datetime as dt

        old = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=40)
        self.sweep_one(
            status="awaiting_ci", pr_number=7, updated_at=old.isoformat(),
            local_landing_sent_at=self.ago(60), local_landing_sends=sweep.LANDING_MAX_SENDS,
        )
        self.assertIn("#inc = :inc", self.updates[-1]["UpdateExpression"])
        self.assertEqual(self.updates[-1]["ExpressionAttributeValues"][":new"], "completed")

    def test_the_scan_reads_what_it_needs(self):
        source = HANDLER.read_text()
        scan = source[source.index('"ProjectionExpression": ('):]
        scan = scan[: scan.index("),")]
        for field in ("local_round", "local_landing", "local_landing_sends", "local_landing_sent_at"):
            self.assertIn(field, scan)
        # DynamoDB refuses the whole scan when a field is named twice.
        named = scan.split('": (', 1)[1].replace('"', "").replace("\n", " ")
        fields = [f.strip() for f in named.split("+ ")[0].split(",") if f.strip()]
        fields += sweep.WAIT_FIELDS
        self.assertEqual(sorted(fields), sorted(set(fields)))


class GivenBack(unittest.TestCase):
    """A run given back by its branch is told to go on again, never ended."""

    def sweep_one(self, **more):
        import datetime as dt
        import json

        now = dt.datetime.now(dt.timezone.utc)
        run = {
            "team_id": "T", "run_id": "R", "status": "running", "executor": "local",
            "local_state": "running", "local_round": 1, "lease_until": 0, "local_fallback_at": 0,
            "local_given_branch": "fern-12", "local_given_sent_at": 0,
            "updated_at": (now - dt.timedelta(hours=3)).isoformat(), **more,
        }
        updates, sent = [], []

        class Table:
            def scan(self, **kw):
                return {"Items": [run]}

            def update_item(self, **kw):
                updates.append(kw)

            def query(self, **kw):
                return {"Items": []}

            def get_item(self, **kw):
                return {}

        class Db:
            class meta:
                class client:
                    class exceptions:
                        ConditionalCheckFailedException = KeyError

            def Table(self, _name):
                return Table()

        class Queue:
            def send_message(self, **kw):
                sent.append(json.loads(kw["MessageBody"]))

        before = (sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL)
        sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL = Db(), Queue(), "q"
        try:
            sweep.handler({}, None)
        finally:
            sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL = before
        ended = [u for u in updates if ":new" in u["ExpressionAttributeValues"]]
        return sent, ended

    TICK = {"type": "LocalTick", "team_id": "T", "run_id": "R", "round": 1, "tick": {"what": "given_back"}}

    def test_one_nobody_started_is_sent_again(self):
        # Also when the worker stopped after it took the run, and with an
        # open pull request.
        for more in ({}, {"executor": "cloud", "local_state": "moved_to_cloud"}, {"pr_number": 7, "status": "awaiting_ci"}):
            self.assertEqual(self.sweep_one(**more), ([self.TICK], []), more)

    def test_one_just_sent_or_queued_is_left_alone(self):
        import datetime as dt
        import time

        queued = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=30)
        for more in (
            {"local_given_sent_at": int(time.time()) - 60},
            {"step_queued_at": queued.isoformat()},
        ):
            self.assertEqual(self.sweep_one(**more), ([], []), more)

    def test_it_ends_after_enough_tries_and_nothing_else_is_sent(self):
        # The worker is told once more: what waited for the run comes then.
        sent, ended = self.sweep_one(local_given_sends=sweep.GIVEN_MAX_SENDS)
        self.assertEqual((sent, len(ended)), ([self.TICK], 1))
        self.assertIn("on `fern-12`", ended[0]["ExpressionAttributeValues"][":err"])
        sent, _ = self.sweep_one(local_given_branch="")
        self.assertEqual(sent, [])

    def test_a_run_its_person_has_is_never_ended(self):
        import datetime as dt

        long_ago = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=3)).isoformat()
        for status in ("running", "awaiting_ci"):
            taken = {
                "status": status, "local_state": "taken_over", "local_given_branch": "",
                "updated_at": long_ago, "pr_number": 7, "ceil_passes": 10**6,
            }
            self.assertEqual(self.sweep_one(**taken), ([], []), status)

    def test_the_scan_reads_what_it_needs(self):
        source = HANDLER.read_text()
        scan = source[source.index('"ProjectionExpression": ('):]
        scan = scan[: scan.index("),")]
        for field in ("local_round", "local_given_branch", "local_given_sent_at", "local_given_sends"):
            self.assertIn(field, scan)


class PlanOwed(unittest.TestCase):
    NOW = StepQueued.NOW

    def at(self, minutes_ago):
        return (self.NOW - sweep.timedelta(minutes=minutes_ago)).isoformat()

    def test_a_run_owing_part_of_its_plan_is_the_workers_to_restart_first(self):
        run = {"updated_at": self.at(30), "plan_owed": 1}
        self.assertTrue(sweep.plan_owed_wait(run, self.NOW))

    def test_past_the_longer_wait_it_is_swept_as_usual(self):
        run = {"updated_at": self.at(61), "plan_owed": 1}
        self.assertFalse(sweep.plan_owed_wait(run, self.NOW))

    def test_nothing_owed_is_swept_as_usual(self):
        self.assertFalse(sweep.plan_owed_wait({"updated_at": self.at(30)}, self.NOW))
        self.assertFalse(sweep.plan_owed_wait({"updated_at": self.at(30), "plan_owed": 0}, self.NOW))


class WaitingOnAPerson(unittest.TestCase):
    """A needs_input run never waits for nothing (services/common/src/run_wait.rs)."""

    NOW = sweep.datetime(2026, 11, 5, 15, 0, tzinfo=sweep.timezone.utc)

    def _sweep(self, runs):
        updates, sent = [], []

        class Table:
            def scan(self, **kw):
                return {"Items": runs}

            def update_item(self, **kw):
                updates.append(kw)

        class Db:
            class meta:
                class client:
                    class exceptions:
                        ConditionalCheckFailedException = KeyError

            def Table(self, _name):
                return Table()

        class Sqs:
            def send_message(self, **kw):
                sent.append(sweep.json.loads(kw["MessageBody"]))

        sweep._dynamodb, sweep._sqs = Db(), Sqs()
        old_url, sweep.TICKET_QUEUE_URL = sweep.TICKET_QUEUE_URL, "https://sqs/q"
        try:
            out = sweep.handler({}, None)
        finally:
            sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL = None, None, old_url
        return out, updates, sent

    def test_a_stalled_run_with_its_pull_request_is_found_and_handed_to_review(self):
        # It did its work, opened a draft pull request with a check's finding
        # as its open item, and waited with no question for three days.
        run = {
            "team_id": "T",
            "run_id": "R",
            "status": "needs_input",
            "updated_at": "2026-11-02T10:00:00+00:00",
            "pr_number": 7,
            "pr_url": "https://github.com/o/r/pull/7",
            "error_message": "A check blocked the pull request: a required file is missing",
            "questions": '{"questions":[],"asked_at":""}',
        }
        self.assertFalse(sweep.asks_something(run))
        out, updates, sent = self._sweep([run])
        self.assertEqual(out["waiting_named"], 1)
        self.assertEqual(out["stuck_count"], 0)
        self.assertEqual(len(updates), 1)
        wait = sweep.json.loads(updates[0]["ExpressionAttributeValues"][":w"])
        self.assertEqual(wait["action"], "Review pull request #7")
        self.assertIn("a required file is missing", wait["detail"])
        self.assertEqual(wait["url"], "https://github.com/o/r/pull/7")
        self.assertEqual(updates[0]["ConditionExpression"], "#s = :ni")
        self.assertEqual(sent, [{"type": "run_waiting", "team_id": "T", "run_id": "R", "why": "named"}])
        # Never failed or completed: still waiting, now for something named.
        self.assertNotIn(":new", updates[0]["ExpressionAttributeValues"])

    def test_a_passed_question_deadline_goes_ahead_with_the_default_once(self):
        run = {
            "team_id": "T",
            "run_id": "R",
            "status": "needs_input",
            "updated_at": self.NOW.isoformat(),
            "questions": '{"questions":[{"id":"q1","question":"Monthly or yearly?"}]}',
            "ask_default": "Monthly",
            "ask_deadline": (self.NOW - sweep.timedelta(hours=1)).isoformat(),
        }
        self.assertTrue(sweep.deadline_passed(run, self.NOW))
        out, updates, sent = self._sweep([run])
        self.assertEqual(out["waiting_defaulted"], 1)
        self.assertIn("attribute_not_exists(ask_default_taken_at)", updates[0]["ConditionExpression"])
        self.assertEqual(sent, [{"type": "run_waiting", "team_id": "T", "run_id": "R", "why": "deadline"}])
        # Before the deadline, or already taken, or with no default: nothing.
        early = dict(run, ask_deadline=(self.NOW + sweep.timedelta(hours=1)).isoformat())
        self.assertFalse(sweep.deadline_passed(early, self.NOW))
        self.assertFalse(sweep.deadline_passed(dict(run, ask_default=""), self.NOW))
        out, _, sent = self._sweep([dict(run, ask_default_taken_at=self.NOW.isoformat())])
        self.assertEqual(out["waiting_defaulted"], 0)
        self.assertNotIn("deadline", [m["why"] for m in sent])

    def _sweep_projected(self, runs):
        """The sweep against a table that returns only the fields its scan
        names, as DynamoDB does."""
        updates, sent = [], []

        class Table:
            def scan(self, **kw):
                names = kw.get("ExpressionAttributeNames", {})
                fields = {names.get(f.strip(), f.strip()) for f in kw["ProjectionExpression"].split(",")}
                return {"Items": [{k: v for k, v in r.items() if k in fields} for r in runs]}

            def update_item(self, **kw):
                updates.append(kw)

        class Db:
            class meta:
                class client:
                    class exceptions:
                        ConditionalCheckFailedException = KeyError

            def Table(self, _name):
                return Table()

        class Sqs:
            def send_message(self, **kw):
                sent.append(sweep.json.loads(kw["MessageBody"]))

        sweep._dynamodb, sweep._sqs = Db(), Sqs()
        old_url, sweep.TICKET_QUEUE_URL = sweep.TICKET_QUEUE_URL, "https://sqs/q"
        try:
            out = sweep.handler({}, None)
        finally:
            sweep._dynamodb, sweep._sqs, sweep.TICKET_QUEUE_URL = None, None, old_url
        return out, updates, sent

    def test_a_stated_default_is_taken_from_what_the_scan_reads(self):
        # A run asks a question, says what it will do if no one answers in a
        # day, and keeps the default and deadline on its record. The sweep's
        # scan must read those fields, or the default is never taken.
        run = {
            "team_id": "T",
            "run_id": "R",
            "status": "needs_input",
            "created_at": "2025-03-10T10:00:00+00:00",
            "updated_at": "2025-03-10T10:05:00+00:00",
            "questions": '{"questions":[{"id":"q1","question":"Which settings page?"}],'
            '"asked_at":"2025-03-10T10:05:00+00:00"}',
            "ask_default": "Build on the current settings page",
            "ask_deadline": "2025-03-11T10:05:00+00:00",
            "ask_question": "Which settings page?",
        }
        out, updates, sent = self._sweep_projected([run])
        self.assertEqual(out["waiting_defaulted"], 1)
        self.assertEqual(out["waiting_reminded"], 0)
        self.assertEqual(sent, [{"type": "run_waiting", "team_id": "T", "run_id": "R", "why": "deadline"}])
        # Taken once: a record that says so is reminded at most, never defaulted again.
        out, _, sent = self._sweep_projected([dict(run, ask_default_taken_at=self.NOW.isoformat())])
        self.assertEqual(out["waiting_defaulted"], 0)
        self.assertNotIn("deadline", [m["why"] for m in sent])

    def test_a_question_is_reminded_once_however_often_its_record_changes(self):
        # A run that asked before waits were recorded (questions, no
        # waiting_on). Each reminder's note moves updated_at; a wait counted
        # from updated_at would fall due again every day.
        run = {
            "team_id": "T",
            "run_id": "R",
            "status": "needs_input",
            "created_at": "2025-03-03T09:00:00+00:00",
            "questions": '{"questions":[{"id":"q1","question":"Which branch?"}],'
            '"asked_at":"2025-03-03T09:05:00+00:00"}',
        }
        first = sweep.datetime(2025, 3, 7, 9, 0, 1, tzinfo=sweep.timezone.utc)
        self.assertTrue(sweep.reminder_due(dict(run, updated_at="2025-03-03T09:05:01+00:00"), first))
        # The reminder is sent; its note moves updated_at a second later.
        after = dict(
            run,
            wait_reminded_at="2025-03-07T09:00:00+00:00",
            updated_at="2025-03-07T09:00:01+00:00",
        )
        for days in (1, 2, 14):
            self.assertFalse(sweep.reminder_due(after, first + sweep.timedelta(days=days, minutes=10)))
        self.assertEqual(sweep.wait_since(after).isoformat(), "2025-03-03T09:05:00+00:00")
        out, updates, sent = self._sweep_projected([after])
        self.assertEqual(out["waiting_reminded"], 0)
        self.assertEqual(sent, [])

    def test_without_a_pull_request_it_waits_for_a_retry(self):
        wait = sweep.named_wait({"error_message": "stopped"}, "now")
        self.assertIn("Retry", wait["action"])
        self.assertEqual(wait["detail"], "stopped")

    # Runs that stopped before waits were recorded wrote why only in their
    # progress notes (an open pull request already existed) or in their
    # outside-change report (unsure where the fix belongs).
    NOTES = [
        {"message": "Plan generated", "timestamp": "2025-03-03T09:00:00+00:00"},
        {
            "message": "An open pull request for ABC-1 already exists in o/r: #9. I didn't open another.",
            "timestamp": "2025-03-03T09:05:00+00:00",
        },
        {
            "message": "This run was waiting with nothing asked; it now waits for: Read why",
            "timestamp": "2025-03-07T09:00:00+00:00",
        },
        {"message": "Reminder: still waiting after 24 hours for: Read why", "timestamp": "2025-03-08T09:00:00+00:00"},
    ]
    REPORT = (
        "**Not sure yet where the fix belongs**\n\n"
        "**What I found:** The setting has no default value.\n\n"
        "**What I checked**\n- [code] read settings.ts"
    )

    def test_a_pull_request_wait_hands_nothing_back_and_shows_no_json(self):
        run = {
            "pr_number": "12",
            "pr_url": "https://github.com/acme/bookstore/pull/12",
            "error_message": 'GitHub refused the pull request: Validation Failed: {"message":"Validation Failed","errors":[{"field":"title"}],"status":"422"}.',
        }
        detail = sweep.named_wait(run, "now")["detail"]
        self.assertEqual(
            detail,
            "Open on the pull request: GitHub refused the pull request: Validation Failed. "
            "Push a fix or comment on it, and CoderHelm picks it up from there.",
        )
        self.assertNotIn("Mark it ready", detail)
        self.assertNotIn('"', detail)

    def test_the_reason_is_read_from_the_last_stop_note(self):
        wait = sweep.named_wait({"progress_notes": self.NOTES}, "now")
        self.assertEqual(
            wait["detail"], "An open pull request for ABC-1 already exists in o/r: #9. I didn't open another."
        )
        # The outside-change report comes before the notes; error_message first of all.
        run = {"progress_notes": self.NOTES, "outside_change_report": self.REPORT}
        self.assertEqual(
            sweep.named_wait(run, "now")["detail"],
            "Not sure yet where the fix belongs: The setting has no default value.",
        )
        self.assertEqual(sweep.named_wait(dict(run, error_message="stopped"), "now")["detail"], "stopped")
        # A routine step note says where it stopped, never that it is a reason.
        steps = [{"message": "Triaged as simple complexity"}, {"message": "Plan generated"}] + self.NOTES[2:]
        self.assertEqual(
            sweep.named_wait({"progress_notes": steps}, "now")["detail"],
            "It stopped right after its last step (Plan generated) without saying why.",
        )
        # Only the sweep's own notes: nothing said.
        self.assertEqual(sweep.named_wait({"progress_notes": self.NOTES[2:]}, "now")["detail"], sweep.NOTHING_SAID)
        self.assertEqual(sweep.named_wait({}, "now")["detail"], sweep.NOTHING_SAID)
        long = sweep.named_wait({"progress_notes": [{"message": "x " * 400}]}, "now")["detail"]
        self.assertLessEqual(len(long), sweep.REASON_CHARS)

    def test_a_wait_named_without_a_reason_gets_it_once_without_a_notice(self):
        wait = sweep.json.dumps(
            {"action": "Read why CoderHelm stopped this run", "detail": sweep.NOTHING_SAID, "since": "2026-11-11T15:00:00+00:00"}
        )
        run = {"team_id": "T", "run_id": "R", "status": "needs_input", "waiting_on": wait, "progress_notes": self.NOTES}
        out, updates, sent = self._sweep([run])
        self.assertEqual(out["waiting_explained"], 1)
        written = sweep.json.loads(updates[0]["ExpressionAttributeValues"][":w"])
        self.assertIn("already exists", written["detail"])
        self.assertEqual(written["since"], "2026-11-11T15:00:00+00:00")
        self.assertEqual(sent, [])
        # Once filled in (or with nothing to say), it is left alone.
        explained = dict(run, waiting_on=sweep.json.dumps(written))
        self.assertFalse(sweep.said_nothing(explained))
        self.assertFalse(sweep.said_nothing(dict(run, progress_notes=[])))

    def test_one_reminder_after_the_wait(self):
        wait = sweep.json.dumps({"action": "Review pull request #7", "since": "2026-11-04T16:00:00+00:00"})
        run = {"team_id": "T", "run_id": "R", "status": "needs_input", "waiting_on": wait}
        self.assertTrue(sweep.asks_something(run))
        self.assertFalse(sweep.reminder_due(run, self.NOW))
        later = self.NOW + sweep.timedelta(hours=2)
        self.assertTrue(sweep.reminder_due(run, later))
        reminded = dict(run, wait_reminded_at="2026-11-05T16:30:00+00:00")
        self.assertFalse(sweep.reminder_due(reminded, later + sweep.timedelta(days=3)))

        old = dict(run, waiting_on=sweep.json.dumps({"action": "Answer", "since": "2026-11-01T00:00:00+00:00"}))
        out, updates, sent = self._sweep([old])
        self.assertEqual(out["waiting_reminded"], 1)
        self.assertIn("attribute_not_exists(#r)", updates[0]["ConditionExpression"])
        self.assertEqual(sent[0]["why"], "reminder")

    def test_a_run_paused_on_the_token_limit_gets_no_reminder(self):
        # It waits on nobody: it resumes by itself when the month turns or
        # the limit is raised.
        wait = sweep.json.dumps({
            "action": "Paused: this month's token limit is used up (40.3M of 40M).",
            "since": "2026-11-01T00:00:00+00:00",
            "handback": "usage_limit",
            "pause": {"kind": "token_limit", "limit": "new tokens", "used": 40300000,
                      "max": 40000000, "resumes_at": "2026-12-01T00:00:00+00:00"},
        })
        run = {"team_id": "T", "run_id": "R", "status": "needs_input", "waiting_on": wait}
        self.assertFalse(sweep.reminder_due(run, self.NOW + sweep.timedelta(days=5)))
        out, updates, sent = self._sweep([run])
        self.assertEqual(out["waiting_reminded"], 0)
        self.assertEqual(sent, [])

    def test_a_run_with_questions_and_a_fresh_wait_is_left_alone(self):
        run = {
            "team_id": "T",
            "run_id": "R",
            "status": "needs_input",
            "updated_at": self.NOW.isoformat(),
            "questions": '{"questions":[{"id":"q1","question":"Which one?"}]}',
        }
        self.assertTrue(sweep.asks_something(run))
        self.assertFalse(sweep.reminder_due(run, self.NOW))

    def test_the_message_is_one_the_worker_reads(self):
        contract = sweep.json.loads(
            (HANDLER.parents[2] / "services/common/contract/worker_messages.json").read_text()
        )
        sample = contract["scheduled"]["run_waiting"]
        msg = sweep.waiting_message({"team_id": "T", "run_id": "R"}, "reminder")
        self.assertEqual(set(msg), set(sample))
        self.assertEqual(msg["type"], sample["type"])

    def test_over_its_ceiling_it_waits_for_something_named(self):
        _, values = sweep.over_ceiling_update("R1", "ceiling_spend", "why", "now")
        self.assertIn("Retry", sweep.json.loads(values[":wo"])["action"])
