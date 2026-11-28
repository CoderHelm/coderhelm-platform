import base64
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import dashboard_pin as dp  # noqa: E402

OLD = "a" * 40
NEW = "b" * 40
NEWER = "c" * 40
MAIN = "d" * 40
VERSIONS = json.dumps({"about": "x", "dashboardRef": OLD}, indent=2) + "\n"


def run(name, status="completed", conclusion="success"):
    return {"name": name, "status": status, "conclusion": conclusion}


class Verdict(unittest.TestCase):
    def test_green_only_when_every_check_finished_green(self):
        self.assertEqual(dp.checks_verdict([run("a"), run("b", conclusion="skipped"), run("c", conclusion="neutral")], "pending"), "green")
        self.assertEqual(dp.checks_verdict([run("a"), run("b", conclusion="failure")], "pending"), "red")
        self.assertEqual(dp.checks_verdict([run("a"), run("b", conclusion="cancelled")], "success"), "red")
        self.assertEqual(dp.checks_verdict([run("a"), run("b", status="in_progress", conclusion=None)], "pending"), "pending")

    def test_no_checks_is_never_green(self):
        self.assertEqual(dp.checks_verdict([], "pending"), "pending")
        self.assertEqual(dp.checks_verdict([], "success"), "pending")

    def test_a_failed_status_is_red(self):
        self.assertEqual(dp.checks_verdict([run("a")], "failure"), "red")
        self.assertEqual(dp.checks_verdict([run("a")], "error"), "red")


class Choose(unittest.TestCase):
    def test_newest_green_commit_after_the_pin(self):
        v = {NEWER: "green", NEW: "green"}
        self.assertEqual(dp.choose([NEWER, NEW, OLD], OLD, v.get)[0], NEWER)

    def test_a_red_head_falls_back_to_the_newest_green(self):
        v = {NEWER: "red", NEW: "green"}
        self.assertEqual(dp.choose([NEWER, NEW, OLD], OLD, v.get)[0], NEW)

    def test_a_head_still_checking_waits(self):
        v = {NEWER: "pending", NEW: "green"}
        self.assertIsNone(dp.choose([NEWER, NEW, OLD], OLD, v.get)[0])

    def test_stops_at_the_pin(self):
        seen = []
        self.assertEqual(dp.choose([OLD, NEW], OLD, lambda c: seen.append(c) or "green")[0], OLD)
        self.assertEqual(seen, [])
        self.assertEqual(dp.choose([NEWER, OLD], OLD, {NEWER: "red"}.get)[0], OLD)

    def test_nothing_green_in_the_window(self):
        self.assertIsNone(dp.choose([NEWER, NEW], OLD, lambda c: "red")[0])


class Plan(unittest.TestCase):
    def call_for(self, status):
        def call(method, path, body=None):
            if path.endswith("/commits?sha=main&per_page=50"):
                return [{"sha": NEW}, {"sha": OLD}]
            if "/check-runs" in path:
                return {"check_runs": [run("CI")]}
            if path.endswith("/status"):
                return {"state": "pending"}
            if "/compare/" in path:
                self.assertIn(f"{OLD}...{NEW}", path)
                return {"status": status}
            raise AssertionError(path)
        return call

    def test_pins_only_a_commit_ahead_of_the_pin(self):
        self.assertEqual(dp.plan(self.call_for("ahead"), OLD)[0], NEW)
        for s in ("behind", "diverged", "identical"):
            self.assertIsNone(dp.plan(self.call_for(s), OLD)[0], s)


class FakeGitHub:
    """The calls Pinner makes, against a tiny in-memory repository."""

    def __init__(self, pr_pin=None, branch=False, verified=True, refuse_pr=False):
        self.calls = []
        self.files = {MAIN: VERSIONS}
        self.branch = branch
        self.verified = verified
        self.refuse_pr = refuse_pr
        self.pr = None
        if pr_pin:
            self.files["head"] = dp.with_pin(VERSIONS, pr_pin)
            self.pr = {"number": 7, "head": {"sha": "head"}}
            self.branch = True

    def __call__(self, method, path, body=None):
        self.calls.append((method, path, body))
        p = path.removeprefix("/repos/o/r")
        if method == "GET" and p == "/git/ref/heads/main":
            return {"object": {"sha": MAIN}}
        if method == "GET" and p.startswith("/contents/selfhost/versions.json?ref="):
            return {"content": base64.b64encode(self.files[p.split("=")[1]].encode()).decode()}
        if method == "GET" and p.startswith("/pulls?state=open&base=main&head=o:dashboard-pin"):
            return [self.pr] if self.pr else []
        if method == "GET" and p == "/git/ref/heads/dashboard-pin":
            if not self.branch:
                raise dp.ApiError(404, "Not Found")
            return {}
        if method == "GET" and p == f"/git/commits/{MAIN}":
            return {"tree": {"sha": "tree0"}}
        if method == "POST" and p == "/git/trees":
            return {"sha": "tree1"}
        if method == "POST" and p == "/git/commits":
            return {"sha": "e" * 40, "verification": {"verified": self.verified, "reason": "valid" if self.verified else "unsigned"}}
        if method == "POST" and p == "/pulls":
            if self.refuse_pr:
                raise dp.ApiError(403, "GitHub Actions is not permitted to create or approve pull requests.")
            return {"number": 8}
        if method in ("POST", "PATCH"):
            return {}
        raise AssertionError((method, path))

    def did(self, method, path):
        return [b for m, p, b in self.calls if m == method and p == "/repos/o/r" + path]


class Pinner(unittest.TestCase):
    def test_opens_one_labelled_pull_request_with_a_verified_commit(self):
        gh = FakeGitHub()
        out = dp.Pinner("o/r", gh).run(NEW)
        self.assertIn("opened #8", out)
        (tree,) = gh.did("POST", "/git/trees")
        self.assertEqual(tree["base_tree"], "tree0")
        self.assertEqual(json.loads(tree["tree"][0]["content"])["dashboardRef"], NEW)
        self.assertEqual(json.loads(tree["tree"][0]["content"])["about"], "x")
        (commit,) = gh.did("POST", "/git/commits")
        self.assertEqual(commit["parents"], [MAIN])
        for own in ("author", "committer", "signature"):
            self.assertNotIn(own, commit, "GitHub signs it only without these")
        self.assertEqual(gh.did("POST", "/git/refs"), [{"ref": "refs/heads/dashboard-pin", "sha": "e" * 40}])
        (pr,) = gh.did("POST", "/pulls")
        self.assertEqual((pr["head"], pr["base"]), ("dashboard-pin", "main"))
        self.assertEqual(gh.did("POST", "/issues/8/labels"), [{"labels": ["ch-review"]}])
        self.assertEqual(gh.did("POST", "/actions/workflows/ci.yml/dispatches"), [])

    def test_updates_the_open_pull_request_in_place(self):
        gh = FakeGitHub(pr_pin=NEW)
        out = dp.Pinner("o/r", gh).run(NEWER, dispatch_ci=True)
        self.assertIn("updated #7", out)
        self.assertEqual(gh.did("POST", "/pulls"), [])
        self.assertEqual(gh.did("PATCH", "/git/refs/heads/dashboard-pin"), [{"sha": "e" * 40, "force": True}])
        self.assertEqual(gh.did("PATCH", "/pulls/7")[0]["title"], dp.title(NEWER))
        self.assertEqual(gh.did("POST", "/actions/workflows/ci.yml/dispatches"), [{"ref": "dashboard-pin"}])

    def test_a_pull_request_that_already_pins_the_target_is_not_pushed(self):
        gh = FakeGitHub(pr_pin=NEW)
        self.assertIn("already pins", dp.Pinner("o/r", gh).run(NEW, dispatch_ci=True))
        self.assertEqual(gh.did("POST", "/git/commits"), [])
        self.assertEqual(gh.did("PATCH", "/git/refs/heads/dashboard-pin"), [])
        self.assertEqual(gh.did("POST", "/actions/workflows/ci.yml/dispatches"), [])

    def test_closes_the_pull_request_once_main_pins_the_target(self):
        gh = FakeGitHub(pr_pin=NEW)
        self.assertIn("closed", dp.Pinner("o/r", gh).run(OLD))
        self.assertEqual(gh.did("PATCH", "/pulls/7"), [{"state": "closed"}])
        self.assertEqual(gh.did("POST", "/git/commits"), [])

    def test_an_unverified_commit_never_moves_the_branch(self):
        gh = FakeGitHub(verified=False)
        with self.assertRaises(SystemExit):
            dp.Pinner("o/r", gh).run(NEW)
        self.assertEqual(gh.did("POST", "/git/refs"), [])
        self.assertEqual(gh.did("POST", "/pulls"), [])

    def test_a_refused_pull_request_says_what_is_missing(self):
        gh = FakeGitHub(refuse_pr=True)
        with self.assertRaises(SystemExit) as e:
            dp.Pinner("o/r", gh).run(NEW)
        self.assertIn("create pull requests", str(e.exception))

    def test_the_text_names_no_arrow_and_the_full_shas(self):
        b = dp.body(OLD, NEW)
        self.assertIn(OLD, b)
        self.assertIn(NEW, b)
        for glyph in (chr(0x2192), chr(0x21D2), chr(0x279C), "->"):
            self.assertNotIn(glyph, b + dp.title(NEW))


if __name__ == "__main__":
    unittest.main()
