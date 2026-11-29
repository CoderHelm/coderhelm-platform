"""Tests for deploy_gate.py, against a fake GitHub API, and its wiring into
deploy.yml: deploys follow CI on main, a burst of merges deploys once.

Run: python3 -m unittest discover -s .github/scripts
"""

import contextlib
import io
import os
import pathlib
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import deploy_gate as g  # noqa: E402

REPO = "o/r"
A, B, C = ("a" * 40, "b" * 40, "c" * 40)


def ci(sha, conclusion="success", event="push", branch="main"):
    return {"head_sha": sha, "conclusion": conclusion, "event": event, "head_branch": branch}


class Decide(unittest.TestCase):
    def test_ci_passing_on_main_s_head_deploys_it(self):
        changed, why = g.decide("workflow_run", C, ci(C), main_head=C, last_deployed=A)
        self.assertTrue(changed, why)

    def test_a_red_ci_deploys_nothing(self):
        for c in ("failure", "cancelled", "timed_out", None):
            changed, why = g.decide("workflow_run", C, ci(C, c), main_head=C, last_deployed=A)
            self.assertFalse(changed, c)
            self.assertIn("not deployed", why)

    def test_only_cis_push_run_on_main_counts(self):
        for t in (ci(C, event="pull_request"), ci(C, event="merge_group"), ci(C, branch="feature")):
            self.assertFalse(g.decide("workflow_run", C, t, main_head=C)[0], t)

    def test_an_older_commit_skips_when_main_moved_on(self):
        # The run for A was started after B and C merged: C's own CI run deploys C.
        changed, why = g.decide("workflow_run", C, ci(A), main_head=C, last_deployed=None)
        self.assertFalse(changed)
        self.assertIn("deploys it", why)
        # main moved on after this run started.
        self.assertFalse(g.decide("workflow_run", B, ci(B), main_head=C)[0])

    def test_a_burst_of_merges_deploys_once_the_newest_head(self):
        # A, B and C merge within one CI run's time; each CI run finishes
        # with main at C. Runs are serialized; each sees what the one before
        # it deployed.
        deployed = []
        for done in (A, B, C, C):  # C's run started twice (a re-run, or the schedule)
            changed, _ = g.decide("workflow_run", C, ci(done), main_head=C,
                                  last_deployed=deployed[-1] if deployed else A)
            if changed:
                deployed.append(C)
        self.assertEqual(deployed, [C])

    def test_the_schedule_deploys_main_s_head_unless_it_is_deployed(self):
        self.assertTrue(g.decide("schedule", C, last_deployed=B)[0])
        self.assertFalse(g.decide("schedule", C, last_deployed=C)[0])
        # Unknown: fail open, so a hiccup never stops deploys.
        self.assertTrue(g.decide("schedule", C, last_deployed=None)[0])
        self.assertTrue(g.decide("workflow_run", C, ci(C), main_head=None, last_deployed=None)[0])

    def test_by_hand_always_deploys(self):
        self.assertTrue(g.decide("workflow_dispatch", C, last_deployed=C)[0])

    def test_already_deployed_skips_on_workflow_run(self):
        self.assertFalse(g.decide("workflow_run", C, ci(C), main_head=C, last_deployed=C)[0])

    def test_other_events_deploy_nothing(self):
        self.assertFalse(g.decide("push", C)[0])


class Fake:
    def __init__(self, answers):
        self.answers, self.paths = answers, []

    def __call__(self, path):
        self.paths.append(path)
        for prefix, answer in self.answers.items():
            if path.startswith(prefix):
                if isinstance(answer, Exception):
                    raise answer
                return answer
        raise RuntimeError(f"404 {path}")


def deploy_run(rid, sha, repo=REPO):
    return {"id": rid, "head_sha": sha, "head_branch": "main", "head_repository": {"full_name": repo}}


class LastDeployed(unittest.TestCase):
    def test_a_run_that_skipped_is_not_a_deploy(self):
        # The newest successful run (2) skipped; run 1's CDK Deploy shipped A.
        fake = Fake({
            f"/repos/{REPO}/actions/workflows/deploy.yml/runs": {"workflow_runs": [deploy_run(2, C), deploy_run(1, A)]},
            f"/repos/{REPO}/actions/runs/2/jobs": {"jobs": [{"name": "Gate (batch window)", "conclusion": "success"},
                                                             {"name": "CDK Deploy", "conclusion": "skipped"}]},
            f"/repos/{REPO}/actions/runs/1/jobs": {"jobs": [{"name": "CDK Deploy", "conclusion": "success"}]},
        })
        self.assertEqual(g.last_deployed(REPO, fake), A)

    def test_another_repository_s_run_never_counts(self):
        fake = Fake({
            f"/repos/{REPO}/actions/workflows/deploy.yml/runs": {"workflow_runs": [deploy_run(1, C, repo="x/fork")]},
            f"/repos/{REPO}/actions/runs/1/jobs": {"jobs": [{"name": "CDK Deploy", "conclusion": "success"}]},
        })
        self.assertIsNone(g.last_deployed(REPO, fake))

    def test_an_unreadable_github_is_unknown(self):
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertIsNone(g.last_deployed(REPO, Fake({})))
            self.assertIsNone(g.main_head(REPO, Fake({})))
        self.assertEqual(g.main_head(REPO, Fake({f"/repos/{REPO}/git/ref/heads/main": {"object": {"sha": C}}})), C)


class Main(unittest.TestCase):
    def run_main(self, env, fake):
        with tempfile.NamedTemporaryFile("r+", delete=False) as out:
            pass
        try:
            env = {"GITHUB_REPOSITORY": REPO, "GITHUB_OUTPUT": out.name, **env}
            with contextlib.redirect_stdout(io.StringIO()) as said:
                self.assertEqual(g.main(env, fake), 0)
            return pathlib.Path(out.name).read_text(), said.getvalue()
        finally:
            os.unlink(out.name)

    def test_writes_the_verdict_for_the_next_steps(self):
        fake = Fake({
            f"/repos/{REPO}/git/ref/heads/main": {"object": {"sha": C}},
            f"/repos/{REPO}/actions/workflows/deploy.yml/runs": {"workflow_runs": []},
        })
        env = {"EVENT": "workflow_run", "SHA": C, "RUN_EVENT": "push", "RUN_HEAD_BRANCH": "main",
               "RUN_HEAD_SHA": C, "RUN_CONCLUSION": "success"}
        self.assertEqual(self.run_main(env, fake)[0], "changed=true\n")
        env["RUN_HEAD_SHA"] = A
        self.assertEqual(self.run_main(env, fake)[0], "changed=false\n")

    def test_by_hand_reads_nothing(self):
        fake = Fake({})
        self.assertEqual(self.run_main({"EVENT": "workflow_dispatch", "SHA": C}, fake)[0], "changed=true\n")
        self.assertEqual(fake.paths, [])


class Wiring(unittest.TestCase):
    """deploy.yml follows CI on main, keeps its fallback and its rules."""

    @classmethod
    def setUpClass(cls):
        import yaml
        cls.doc = yaml.safe_load((HERE.parent / "workflows" / "deploy.yml").read_text())
        cls.on = cls.doc.get("on", cls.doc.get(True))

    def test_triggers(self):
        wr = self.on["workflow_run"]
        self.assertEqual(wr["workflows"], ["CI"])
        self.assertEqual(wr["types"], ["completed"])
        self.assertEqual(wr["branches"], ["main"])
        self.assertIn("schedule", self.on)
        self.assertIn("workflow_dispatch", self.on)
        ci = yaml_name(HERE.parent / "workflows" / "ci.yml")
        self.assertEqual(ci, "CI", "workflow_run names CI by its name")

    def test_deploys_are_serialized_and_never_cancelled(self):
        self.assertEqual(self.doc["concurrency"], {"group": "deploy", "cancel-in-progress": False})

    def test_the_gate_decides_with_the_script_then_requires_green_ci(self):
        gate = self.doc["jobs"]["gate"]
        self.assertIn("github.event.workflow_run.event == 'push'", gate["if"])
        self.assertIn("github.event.workflow_run.head_repository.full_name == github.repository", gate["if"])
        steps = gate["steps"]
        names = [s.get("id") or s.get("name") for s in steps]
        g_step = steps[names.index("g")]
        self.assertEqual(g_step["run"], "python3 .github/scripts/deploy_gate.py")
        self.assertEqual(g_step["env"]["SHA"], "${{ github.sha }}")
        self.assertEqual(g_step["env"]["RUN_HEAD_SHA"], "${{ github.event.workflow_run.head_sha }}")
        self.assertLess(names.index("g"), names.index("CI passed on this commit of main"))
        checkout = steps[0]
        self.assertTrue(checkout["uses"].startswith("actions/checkout@"))
        self.assertNotIn("ref", checkout["with"])
        self.assertFalse(checkout["with"]["persist-credentials"])


class BetaAfterDeploy(unittest.TestCase):
    """A deploy that shipped something starts one beta; a skipped run starts none."""

    @classmethod
    def setUpClass(cls):
        import yaml
        cls.jobs = yaml.safe_load((HERE.parent / "workflows" / "deploy.yml").read_text())["jobs"]

    def test_only_after_a_deploy_that_ran(self):
        beta = self.jobs["beta"]
        self.assertIn("deploy", beta["needs"])
        self.assertIn("needs.gate.outputs.changed == 'true'", beta["if"])
        self.assertIn("github.ref == 'refs/heads/main'", beta["if"])

    def test_stable_by_hand_or_a_beta_never_both(self):
        self.assertIn("&& inputs.stable_release", self.jobs["release"]["if"])
        self.assertIn("!(github.event_name == 'workflow_dispatch' && inputs.stable_release)", self.jobs["beta"]["if"])

    def test_a_burst_of_merges_starts_at_most_one_beta_per_gap(self):
        # Each deploy that ran starts one run; the gap in auto_release.py
        # (too_soon) cuts at most one of them.
        import auto_release as ar
        from datetime import datetime, timedelta, timezone
        now = datetime(2000, 1, 1, tzinfo=timezone.utc)
        published = []
        for minutes in (0, 25, 50, 75):
            t = now + timedelta(minutes=minutes)
            if not ar.too_soon(published, t, 4):
                published.append(t)
        self.assertEqual(published, [now])


def yaml_name(path):
    import yaml
    return yaml.safe_load(path.read_text())["name"]


if __name__ == "__main__":
    unittest.main()
