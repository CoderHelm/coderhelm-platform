"""Tests for release_wait.py, against a fake GitHub API, and its wiring into
auto-release.yml and release.yml: a lost runner is retried once, a failed
build never.

Run: python3 -m unittest discover -s .github/scripts
"""

import pathlib
import sys
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import release_wait as w  # noqa: E402

REPO = "o/r"
TAG = "v1.2.3-beta.20000101"
SHA = "c" * 40
LOST = "The hosted runner lost communication with the server. Anything in your workflow that terminates the runner process, starves it for CPU/Memory, or blocks its network access can cause this error."


def step(name, status="completed", conclusion="success"):
    return {"name": name, "status": status, "conclusion": conclusion}


def lost_build(jid=2):
    # A runner lost mid build: the job failed, the build step never finished.
    return {"id": jid, "name": "Build", "conclusion": "failure",
            "steps": [step("Set up job"), step("Build gateway and worker (no build cache)", "in_progress", None),
                      step("Checksums", "pending", None)]}


def broken_build(jid=2):
    return {"id": jid, "name": "Build", "conclusion": "failure",
            "steps": [step("Set up job"), step("Build gateway and worker (no build cache)", conclusion="failure"),
                      step("Checksums", conclusion="skipped")]}


OK = {"id": 1, "name": "Check the tag", "conclusion": "success", "steps": [step("Set up job")]}
SKIPPED = {"id": 3, "name": "Sign and publish", "conclusion": "skipped", "steps": []}


class Classify(unittest.TestCase):
    def test_a_lost_runner_is_infra(self):
        self.assertEqual(w.classify([OK, lost_build(), SKIPPED], {2: [{"message": LOST}]})[0], "infra")
        # Without the annotation, the unfinished step alone says so.
        self.assertEqual(w.classify([OK, lost_build(), SKIPPED], {})[0], "infra")

    def test_a_time_limit_or_a_system_cancel_is_infra(self):
        hung = {**broken_build(), "conclusion": "cancelled",
                "steps": [step("Build gateway and worker (no build cache)", conclusion="cancelled")]}
        notes = {2: [{"message": "The job running on runner X has exceeded the maximum execution time of 60 minutes."}]}
        self.assertEqual(w.classify([hung], notes)[0], "infra")
        # Ended with no step failing and no explanation: not the build's doing.
        self.assertEqual(w.classify([{**hung, "steps": [step("Set up job")]}], {})[0], "infra")
        self.assertEqual(w.classify([{"id": 9, "name": "Build", "conclusion": "startup_failure", "steps": []}], {})[0], "infra")

    def test_a_step_that_failed_is_the_build(self):
        notes = {2: [{"message": "Process completed with exit code 101."}]}
        self.assertEqual(w.classify([OK, broken_build(), SKIPPED], notes)[0], "build")

    def test_any_real_failure_wins_over_infra(self):
        self.assertEqual(w.classify([lost_build(2), broken_build(4)], {})[0], "build")

    def test_a_person_cancelling_is_not_retried(self):
        notes = {2: [{"message": "The run was canceled by @someone."}]}
        self.assertEqual(w.classify([{**lost_build(), "conclusion": "cancelled"}], notes)[0], "cancelled")

    def test_no_failed_job_is_not_retried(self):
        self.assertEqual(w.classify([OK, SKIPPED], {})[0], "build")


class FakeGitHub:
    """One Release run whose attempts end as listed."""

    def __init__(self, attempts, notes=None, polls_running=1):
        self.attempts, self.notes = attempts, notes or {}
        self.attempt, self.reruns, self.calls = 1, 0, []
        self.running = polls_running

    def __call__(self, path, method="GET"):
        self.calls.append((method, path))
        base = f"/repos/{REPO}/actions"
        if path.startswith(f"{base}/workflows/release.yml/runs?branch={TAG}"):
            return {"workflow_runs": [{"id": 7, "head_branch": TAG, "head_sha": SHA}]}
        if path == f"{base}/runs/7/rerun-failed-jobs" and method == "POST":
            self.reruns += 1
            self.attempt += 1
            self.running = 1
            return None
        if path == f"{base}/runs/7":
            if self.running:
                self.running -= 1
                return {"id": 7, "status": "in_progress", "conclusion": None, "run_attempt": self.attempt}
            conclusion, _ = self.attempts[self.attempt - 1]
            return {"id": 7, "status": "completed", "conclusion": conclusion, "run_attempt": self.attempt}
        if path.startswith(f"{base}/runs/7/attempts/"):
            n = int(path.split("/attempts/")[1].split("/")[0])
            return {"jobs": self.attempts[n - 1][1]}
        if path.startswith(f"/repos/{REPO}/check-runs/"):
            return self.notes.get(int(path.split("/")[-2]), [])
        raise RuntimeError(f"404 {path}")


def wait(fake):
    said = []
    code = w.Waiter(REPO, call=fake, sleep=lambda s: None, log=said.append).run(TAG, SHA)
    return code, "\n".join(said)


class Waiting(unittest.TestCase):
    def test_success_needs_no_retry(self):
        fake = FakeGitHub([("success", [OK])])
        self.assertEqual(wait(fake)[0], 0)
        self.assertEqual(fake.reruns, 0)

    def test_a_lost_runner_is_run_again_once_and_waited_for(self):
        fake = FakeGitHub([("failure", [OK, lost_build(), SKIPPED]), ("success", [OK])], notes={2: [{"message": LOST}]})
        code, said = wait(fake)
        self.assertEqual((code, fake.reruns), (0, 1))
        self.assertIn("succeeded on its retry", said)

    def test_only_once(self):
        fake = FakeGitHub([("failure", [lost_build()]), ("failure", [lost_build()])])
        code, said = wait(fake)
        self.assertEqual((code, fake.reruns), (1, 1))
        self.assertIn("after its one retry", said)

    def test_a_failed_build_is_never_retried(self):
        fake = FakeGitHub([("failure", [OK, broken_build(), SKIPPED])])
        code, said = wait(fake)
        self.assertEqual((code, fake.reruns), (1, 0))
        self.assertIn("the build failed", said)

    def test_a_run_already_on_its_second_attempt_is_not_retried(self):
        # The waiting job itself run again later: the run had its retry.
        fake = FakeGitHub([("failure", [lost_build()]), ("failure", [lost_build()])])
        fake.attempt = 2
        self.assertEqual(wait(fake)[0], 1)
        self.assertEqual(fake.reruns, 0)

    def test_no_run_on_the_tag_fails(self):
        def none(path, method="GET"):
            return {"workflow_runs": []}
        said = []
        self.assertEqual(w.Waiter(REPO, call=none, sleep=lambda s: None, log=said.append).run(TAG, SHA), 1)
        self.assertIn("no Release run started", said[-1])

    def test_main_checks_its_arguments(self):
        import contextlib
        import io
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(w.main(["release_wait.py", TAG, "abc"]), 2)
            self.assertEqual(w.main(["release_wait.py", "$(x)", SHA]), 2)


class Wiring(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import yaml
        cls.auto = yaml.safe_load((HERE.parent / "workflows" / "auto-release.yml").read_text())
        cls.release = yaml.safe_load((HERE.parent / "workflows" / "release.yml").read_text())

    def test_the_waiting_job_alone_may_run_actions_again(self):
        job = self.auto["jobs"]["release-run"]
        self.assertEqual(job["permissions"], {"contents": "read", "actions": "write", "checks": "read"})
        self.assertNotIn("environment", job)
        run = job["steps"][-1]
        self.assertEqual(run["run"], 'python3 .github/scripts/release_wait.py "$TAG" "$COMMIT"')
        checkout = job["steps"][0]
        self.assertEqual(checkout["with"]["sparse-checkout"], ".github/scripts/release_wait.py")
        self.assertFalse(checkout["with"]["persist-credentials"])
        self.assertIn("release-run", self.auto["jobs"]["publish"]["needs"])
        self.assertTrue(job["if"].startswith("${{ !cancelled()"))

    def test_a_hung_build_fails_within_the_hour(self):
        build = self.release["jobs"]["build"]
        self.assertEqual(build["timeout-minutes"], 60)
        # Two runs of it fit in the waiting job's time.
        self.assertGreater(self.auto["jobs"]["release-run"]["timeout-minutes"], 2 * build["timeout-minutes"])


if __name__ == "__main__":
    unittest.main()
