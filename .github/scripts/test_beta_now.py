"""scripts/release/beta-now.sh against a stand-in gh, and the waiting and
gap rules around it: a person's beta never waits for the gap or its waiter,
and the gap between betas after deploys can be set, 0 included.

Run: python3 -m unittest discover -s .github/scripts
"""

import json
import os
import pathlib
import stat
import subprocess
import tempfile
import textwrap
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "release" / "beta-now.sh"
REPO = "o/r"
A, B = "a" * 40, "b" * 40

FAKE_GH = textwrap.dedent('''\
    #!/usr/bin/env python3
    """Answers gh api from $FAKE_RUNS and $FAKE_JOBS; logs every call."""
    import json, os, sys
    args = sys.argv[1:]
    with open(os.environ["FAKE_LOG"], "a") as f:
        f.write(json.dumps(args) + "\\n")
    if args[:1] == ["api"]:
        path = args[1]
        jq = args[args.index("--jq") + 1] if "--jq" in args else None
        if "/workflows/deploy.yml/runs" in path:
            runs = json.loads(os.environ["FAKE_RUNS"])
            repo = os.environ["FAKE_REPO"]
            ok = [r for r in runs if r["head_branch"] == "main" and r["head_repository"]["full_name"] == repo
                  and r["event"] in ("push", "schedule", "workflow_dispatch", "workflow_run")]
            print("\\n".join(f"{r['id']}\\t{r['head_sha']}" for r in ok))
        elif "/jobs" in path:
            run = path.split("/runs/")[1].split("/")[0]
            jobs = json.loads(os.environ["FAKE_JOBS"]).get(run, [])
            print(sum(1 for j in jobs if j["name"] == "CDK Deploy" and j["conclusion"] == "success"))
        sys.exit(0)
    if args[:2] == ["workflow", "run"]:
        sys.exit(0)
    sys.exit(3)
''')


def run(runs, jobs, *extra):
    with tempfile.TemporaryDirectory() as d:
        gh = pathlib.Path(d) / "gh"
        gh.write_text(FAKE_GH)
        gh.chmod(gh.stat().st_mode | stat.S_IEXEC)
        log = pathlib.Path(d) / "log"
        log.write_text("")
        env = {**os.environ, "PATH": f"{d}:{os.environ['PATH']}", "FAKE_LOG": str(log),
               "FAKE_RUNS": json.dumps(runs), "FAKE_JOBS": json.dumps(jobs), "FAKE_REPO": REPO,
               "GITHUB_REPOSITORY": REPO}
        p = subprocess.run(["bash", str(SCRIPT), *extra], env=env, capture_output=True, text=True)
        calls = [json.loads(line) for line in log.read_text().splitlines() if line]
        return p, calls


def deploy_run(rid, sha, event="push", repo=REPO, branch="main"):
    return {"id": rid, "head_sha": sha, "event": event, "head_branch": branch,
            "head_repository": {"full_name": repo}}


class BetaNow(unittest.TestCase):
    def test_starts_a_beta_of_the_newest_commit_a_cdk_deploy_shipped(self):
        # Run 3 (main's head, B) skipped its deploy; run 2 shipped A.
        runs = [deploy_run(3, B), deploy_run(2, A)]
        jobs = {"3": [{"name": "CDK Deploy", "conclusion": "skipped"}],
                "2": [{"name": "CDK Deploy", "conclusion": "success"}]}
        p, calls = run(runs, jobs)
        self.assertEqual(p.returncode, 0, p.stderr)
        started = [c for c in calls if c[:2] == ["workflow", "run"]]
        self.assertEqual(started, [["workflow", "run", "auto-release.yml", "-R", REPO, "--ref", "main",
                                    "-f", "mode=beta", "-f", f"commit={A}"]])
        self.assertIn(f"Deployed: {A} (deploy run 2)", p.stdout)

    def test_another_repository_or_branch_never_counts(self):
        runs = [deploy_run(5, B, repo="x/fork"), deploy_run(4, B, branch="feature")]
        jobs = {"5": [{"name": "CDK Deploy", "conclusion": "success"}],
                "4": [{"name": "CDK Deploy", "conclusion": "success"}]}
        p, calls = run(runs, jobs)
        self.assertEqual(p.returncode, 1)
        self.assertFalse([c for c in calls if c[:2] == ["workflow", "run"]])

    def test_no_deploy_starts_nothing(self):
        p, calls = run([], {})
        self.assertEqual(p.returncode, 1)
        self.assertIn("nothing to release", p.stderr)
        self.assertFalse([c for c in calls if c[:2] == ["workflow", "run"]])

    def test_dry_run_starts_nothing(self):
        p, calls = run([deploy_run(2, A)], {"2": [{"name": "CDK Deploy", "conclusion": "success"}]}, "--dry-run")
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn(f"-f commit={A}", p.stdout)
        self.assertFalse([c for c in calls if c[:2] == ["workflow", "run"]])


def load(name):
    return yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text())


class Waiting(unittest.TestCase):
    def test_a_persons_beta_never_shares_a_lock_with_the_gap_waiter(self):
        # The waiter sleeps for hours; auto-release.yml's group holds releases.
        auto = load("auto-release.yml")["concurrency"]["group"]
        follow = load("beta-follow-up.yml")["concurrency"]["group"]
        self.assertEqual(auto, "auto-release")
        self.assertNotIn("auto-release", follow)
        # And the waiter only reads while it waits: it never holds a release job.
        due = load("beta-follow-up.yml")["jobs"]["due"]
        self.assertEqual(due["permissions"], {"contents": "read", "actions": "read"})

    def test_the_gap_can_be_set_and_zero_is_allowed(self):
        doc = load("auto-release.yml")
        self.assertEqual(doc["env"]["BETA_GAP_HOURS"], "4")
        plan = next(s for s in doc["jobs"]["plan"]["steps"] if s.get("id") == "plan")
        self.assertEqual(plan["env"]["GAP_SETTING"], "${{ vars.BETA_GAP_HOURS }}")
        script = plan["run"]
        # The setting is read before the gap is used, and only a number counts.
        self.assertLess(script.index('BETA_GAP_HOURS="$GAP_SETTING"'),
                        script.index('[ "$MODE" = beta-after-deploy ] && gap="$BETA_GAP_HOURS"'))
        for value, used in (("0", "0"), ("1.5", "1.5"), ("4", "4"), ("", "4"), ("soon", "4"), ("-1", "4")):
            out = subprocess.run(
                ["bash", "-c", script.split("gap=0")[0] + 'printf %s "$BETA_GAP_HOURS"'],
                env={**os.environ, "GAP_SETTING": value, "BETA_GAP_HOURS": "4"},
                capture_output=True, text=True)
            self.assertEqual(out.stdout.splitlines()[-1], used, value)

    def test_cache_builds_never_take_every_runner(self):
        jobs = load("caches.yml")["jobs"]
        self.assertNotIn("needs", jobs["lambdas"])
        self.assertEqual(jobs["rust-lint"]["needs"], "lambdas")
        self.assertEqual(jobs["rust-test"]["needs"], "rust-lint")
        # The Linux install test restores the gateway leg's cache: no job of its own.
        self.assertNotIn("install-e2e", jobs)
        self.assertEqual(jobs["rust-test"]["strategy"]["max-parallel"], 2)


if __name__ == "__main__":
    unittest.main()
