import io
import unittest

from release_retry import decide, main, not_acquired

REPO = "CoderHelm/coderhelm-platform"
UNTAKEN = [
    {"annotation_level": "failure", "message": "The job was not acquired by Runner of type hosted even after multiple attempts"},
    {"annotation_level": "notice", "message": "Due to capacity constraints, jobs targeting macOS arm64 runners may experience longer queue times."},
]


def run(**kw):
    r = {
        "id": 1,
        "path": ".github/workflows/runner-release.yml",
        "repository": {"full_name": REPO},
        "status": "completed",
        "conclusion": "failure",
        "run_attempt": 1,
    }
    r.update(kw)
    return r


def job(id, name, conclusion, steps=None):
    return {"id": id, "name": name, "conclusion": conclusion, "steps": steps or []}


class NotAcquired(unittest.TestCase):
    def test_the_annotation_and_no_step(self):
        self.assertTrue(not_acquired(job(1, "Build", "cancelled"), UNTAKEN))

    def test_a_job_that_ran_steps_was_taken(self):
        j = job(1, "Build", "cancelled", [{"name": "Set up job", "conclusion": "success"}])
        self.assertFalse(not_acquired(j, UNTAKEN))

    def test_a_cancel_without_the_annotation(self):
        self.assertFalse(not_acquired(job(1, "Build", "cancelled"), [{"message": "The operation was canceled."}]))


class Decide(unittest.TestCase):
    def test_reruns_when_only_untaken_jobs_went_wrong(self):
        jobs = [job(1, "Build (macOS arm64 and x86_64)", "cancelled"), job(2, "Build (linux-x86_64)", "success"), job(3, "Sign and publish", "skipped")]
        action, why = decide(run(), jobs, {1: UNTAKEN}, REPO)
        self.assertEqual(action, "rerun")
        self.assertIn("attempt 2", why)

    def test_leaves_a_real_failure(self):
        jobs = [job(1, "Build (macOS arm64 and x86_64)", "cancelled"), job(2, "Build (linux-x86_64)", "failure")]
        action, why = decide(run(), jobs, {1: UNTAKEN, 2: [{"message": "Process completed with exit code 101."}]}, REPO)
        self.assertEqual(action, "leave")
        self.assertIn("Build (linux-x86_64)", why)

    def test_leaves_a_run_someone_cancelled(self):
        jobs = [job(1, "Install end to end (macos-arm64)", "cancelled", [{"conclusion": "cancelled"}])]
        self.assertEqual(decide(run(conclusion="cancelled"), jobs, {1: [{"message": "The operation was canceled."}]}, REPO)[0], "leave")

    def test_stops_after_the_last_attempt(self):
        jobs = [job(1, "Sign and notarize (macOS)", "cancelled")]
        action, why = decide(run(run_attempt=3), jobs, {1: UNTAKEN}, REPO)
        self.assertEqual(action, "leave")
        self.assertIn("by hand", why)

    def test_only_this_repositorys_release_workflow(self):
        jobs = [job(1, "Build", "cancelled")]
        self.assertEqual(decide(run(path=".github/workflows/ci.yml"), jobs, {1: UNTAKEN}, REPO)[0], "leave")
        self.assertEqual(decide(run(repository={"full_name": "someone/fork"}), jobs, {1: UNTAKEN}, REPO)[0], "leave")

    def test_a_passed_or_unfinished_run(self):
        self.assertEqual(decide(run(conclusion="success"), [], {}, REPO)[0], "leave")
        self.assertEqual(decide(run(status="in_progress", conclusion=None), [job(1, "B", "cancelled")], {1: UNTAKEN}, REPO)[0], "leave")


class FakeApi:
    def __init__(self, runs, jobs, annotations):
        self.runs, self.jobs, self.annotations, self.calls = list(runs), jobs, annotations, []

    def call(self, method, path):
        self.calls.append((method, path))
        if path.startswith("actions/runs/") and path.count("/") == 2:
            return self.runs.pop(0) if len(self.runs) > 1 else self.runs[0]
        if "/attempts/" in path:
            return {"jobs": self.jobs}
        if path.startswith("check-runs/"):
            return self.annotations.get(int(path.split("/")[1]), [])
        if path.endswith("rerun-failed-jobs"):
            return None
        raise AssertionError(path)


class Main(unittest.TestCase):
    def env(self):
        return {"RUN_ID": "7", "GITHUB_REPOSITORY": REPO, "GH_TOKEN": "t"}

    def test_waits_for_the_run_then_reruns(self):
        api = FakeApi([run(status="in_progress", conclusion=None), run()], [job(5, "Build (macOS arm64 and x86_64)", "cancelled")], {5: UNTAKEN})
        slept = []
        self.assertEqual(main(self.env(), api=api, sleep=slept.append, out=io.StringIO()), 0)
        self.assertEqual(slept, [30])
        self.assertIn(("GET", "actions/runs/7/attempts/1/jobs?per_page=100"), api.calls)
        self.assertEqual(api.calls[-1], ("POST", "actions/runs/7/rerun-failed-jobs"))

    def test_leaves_a_real_failure_alone(self):
        api = FakeApi([run()], [job(5, "Build (linux-x86_64)", "failure", [{"conclusion": "failure"}])], {})
        self.assertEqual(main(self.env(), api=api, sleep=lambda s: None, out=io.StringIO()), 0)
        self.assertNotIn(("POST", "actions/runs/7/rerun-failed-jobs"), api.calls)

    def test_a_run_id_is_digits(self):
        env = dict(self.env(), RUN_ID="7; rm -rf /")
        self.assertEqual(main(env, api=FakeApi([run()], [], {}), out=io.StringIO()), 1)


if __name__ == "__main__":
    unittest.main()
