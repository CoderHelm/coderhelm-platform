import contextlib
import io
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from tested_tree import decide, main, safe_decide, tested_commit  # noqa: E402

REPO = "o/r"
SHA = "1" * 40      # the squash commit pushed to main
PARENT = "2" * 40   # main before the push
HEAD = "3" * 40     # the pull request's head
MERGE = "4" * 40    # refs/pull/7/merge, what the pull request run tested
TREE = "5" * 40
BLOB = "6" * 40
RUN = 99
JOB = 500

LOG = (
    "2026-12-16T15:02:26Z [command]/usr/bin/git -c protocol.version=2 fetch --no-tags "
    f"--prune origin +refs/heads/*:refs/remotes/origin/* +{MERGE}:refs/remotes/pull/7/merge\n"
    f"2026-12-16T15:02:30Z HEAD is now at 44444444 Merge {HEAD} into {PARENT}\n"
)


def world():
    """GitHub as it is when the reuse holds; each test breaks one thing."""
    return {
        f"/repos/{REPO}/commits/{SHA}/pulls": [{
            "number": 7,
            "merged_at": "2026-12-16T18:00:00Z",
            "merge_commit_sha": SHA,
            "base": {"ref": "main"},
            "head": {"sha": HEAD},
        }],
        f"/repos/{REPO}/actions/workflows/ci.yml/runs?event=pull_request&head_sha={HEAD}&per_page=20": {
            "workflow_runs": [{
                "id": RUN, "run_number": 40, "path": ".github/workflows/ci.yml",
                "event": "pull_request", "head_sha": HEAD,
                "status": "completed", "conclusion": "success",
            }],
        },
        f"/repos/{REPO}/actions/runs/{RUN}/jobs?filter=latest&per_page=100": {
            "total_count": 3,
            "jobs": [
                {"id": JOB, "name": "Workflow security", "conclusion": "success"},
                {"id": 501, "name": "Rust (clippy)", "conclusion": "success"},
                {"id": 502, "name": "Customer details guard (CI)", "conclusion": "skipped"},
            ],
        },
        f"/repos/{REPO}/actions/jobs/{JOB}/logs": LOG,
        f"/repos/{REPO}/git/commits/{MERGE}": {
            "tree": {"sha": TREE}, "parents": [{"sha": PARENT}, {"sha": HEAD}],
        },
        f"/repos/{REPO}/git/commits/{SHA}": {
            "tree": {"sha": TREE}, "parents": [{"sha": PARENT}],
        },
        f"/repos/{REPO}/contents/.github/workflows/ci.yml?ref={MERGE}": {"sha": BLOB},
        f"/repos/{REPO}/contents/.github/workflows/ci.yml?ref={SHA}": {"sha": BLOB},
    }


def run(w, before=PARENT, parent=PARENT, verdict="green"):
    def get(path):
        v = w[path]
        if isinstance(v, Exception):
            raise v
        return v

    return safe_decide(REPO, SHA, parent, before, get=get, get_text=get,
                       parent_verdict=lambda s: verdict)


class TestedTree(unittest.TestCase):
    def test_the_same_tree_tested_and_passed(self):
        ok, why = run(world())
        self.assertTrue(ok, why)

    def test_main_moved_so_the_tree_differs(self):
        w = world()
        w[f"/repos/{REPO}/git/commits/{SHA}"]["tree"]["sha"] = "7" * 40
        self.assertFalse(run(w)[0])

    def test_tested_on_an_older_main(self):
        w = world()
        w[f"/repos/{REPO}/git/commits/{MERGE}"]["parents"][0]["sha"] = "8" * 40
        ok, why = run(w)
        self.assertFalse(ok)
        self.assertIn("main moved", why)

    def test_tested_another_head(self):
        w = world()
        w[f"/repos/{REPO}/git/commits/{MERGE}"]["parents"][1]["sha"] = "8" * 40
        self.assertFalse(run(w)[0])

    def test_a_failed_or_unfinished_run(self):
        for status, conclusion in [("completed", "failure"), ("completed", "cancelled"),
                                   ("in_progress", None), ("completed", "skipped")]:
            w = world()
            r = w[f"/repos/{REPO}/actions/workflows/ci.yml/runs?event=pull_request&head_sha={HEAD}&per_page=20"]
            r["workflow_runs"][0].update(status=status, conclusion=conclusion)
            self.assertFalse(run(w)[0], (status, conclusion))

    def test_the_newest_run_decides(self):
        w = world()
        r = w[f"/repos/{REPO}/actions/workflows/ci.yml/runs?event=pull_request&head_sha={HEAD}&per_page=20"]
        r["workflow_runs"].append(dict(r["workflow_runs"][0], id=100, run_number=41, conclusion="failure"))
        self.assertFalse(run(w)[0])

    def test_a_partial_run(self):
        for conclusion in ["failure", "cancelled", None, "neutral", "action_required"]:
            w = world()
            w[f"/repos/{REPO}/actions/runs/{RUN}/jobs?filter=latest&per_page=100"]["jobs"][1]["conclusion"] = conclusion
            self.assertFalse(run(w)[0], conclusion)

    def test_jobs_not_all_listed(self):
        w = world()
        w[f"/repos/{REPO}/actions/runs/{RUN}/jobs?filter=latest&per_page=100"]["total_count"] = 120
        self.assertFalse(run(w)[0])
        w[f"/repos/{REPO}/actions/runs/{RUN}/jobs?filter=latest&per_page=100"] = {"total_count": 0, "jobs": []}
        self.assertFalse(run(w)[0])

    def test_another_workflow_file(self):
        w = world()
        r = w[f"/repos/{REPO}/actions/workflows/ci.yml/runs?event=pull_request&head_sha={HEAD}&per_page=20"]
        r["workflow_runs"][0]["path"] = ".github/workflows/other.yml"
        self.assertFalse(run(w)[0])

    def test_a_different_ci_yml_blob(self):
        w = world()
        w[f"/repos/{REPO}/contents/.github/workflows/ci.yml?ref={SHA}"]["sha"] = "9" * 40
        ok, why = run(w)
        self.assertFalse(ok)
        self.assertIn("differs", why)

    def test_more_than_one_commit_in_the_push(self):
        for before in ["8" * 40, "0" * 40, "", None]:
            self.assertFalse(run(world(), before=before)[0], before)

    def test_no_parent(self):
        for parent in ["", None, "abc"]:
            self.assertFalse(run(world(), parent=parent, before=parent)[0], parent)

    def test_not_one_pull_request(self):
        w = world()
        prs = w[f"/repos/{REPO}/commits/{SHA}/pulls"]
        for value in [[], prs + prs, {"message": "Not Found"}]:
            w[f"/repos/{REPO}/commits/{SHA}/pulls"] = value
            self.assertFalse(run(w)[0], value)

    def test_a_pull_request_that_did_not_merge_as_this_commit(self):
        for change in [{"merged_at": None}, {"merge_commit_sha": "8" * 40},
                       {"base": {"ref": "release"}}, {"head": {}}]:
            w = world()
            w[f"/repos/{REPO}/commits/{SHA}/pulls"][0].update(change)
            self.assertFalse(run(w)[0], change)

    def test_the_parent_did_not_pass(self):
        for verdict in ["red", "pending", None, "success"]:
            self.assertFalse(run(world(), verdict=verdict)[0], verdict)

    def test_no_merge_commit_in_the_log(self):
        for log in ["", "HEAD is now at abc", LOG.replace("pull/7/", "pull/8/")]:
            w = world()
            w[f"/repos/{REPO}/actions/jobs/{JOB}/logs"] = log
            self.assertFalse(run(w)[0], log)

    def test_api_errors(self):
        for path in world():
            w = world()
            w[path] = RuntimeError("HTTP Error 403")
            ok, why = run(w)
            self.assertFalse(ok, path)
        w = world()
        del w[f"/repos/{REPO}/git/commits/{MERGE}"]
        self.assertFalse(run(w)[0])

    def test_the_parent_verdict_raising(self):
        def boom(_):
            raise RuntimeError("HTTP Error 500")

        def get(path):
            return world()[path]

        self.assertFalse(safe_decide(REPO, SHA, PARENT, PARENT, get=get, get_text=get,
                                     parent_verdict=boom)[0])

    def test_without_safe_decide_errors_raise(self):
        with self.assertRaises(KeyError):
            decide(REPO, SHA, PARENT, PARENT, get=lambda p: {}[p], get_text=lambda p: "")

    def test_tested_commit(self):
        self.assertEqual(tested_commit(LOG, 7), MERGE)
        self.assertIsNone(tested_commit(LOG, 8))
        self.assertIsNone(tested_commit(None, 7))

    def test_main_without_a_repository_prints_false(self):
        saved = os.environ.pop("GITHUB_REPOSITORY", None)
        out = io.StringIO()
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(["tested_tree.py", SHA, PARENT, PARENT]), 0)
                self.assertEqual(main(["tested_tree.py"]), 0)
            self.assertEqual(out.getvalue().split(), ["false", "false"])
        finally:
            if saved is not None:
                os.environ["GITHUB_REPOSITORY"] = saved


if __name__ == "__main__":
    unittest.main()
