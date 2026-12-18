"""Did CI pass on this commit of main, in the merge queue?

Every commit of main lands through GitHub's merge queue: the queue builds
the exact commit that will become main's head (a gh-readonly-queue/main/...
branch), CI (.github/workflows/ci.yml) runs on it in full (merge_group),
and only when the required checks pass does main move to that very commit,
same SHA. So the queue's run is the one full test of the commit that ships,
the merged result, not a pull request's head: two pull requests that each
passed alone are tested together there. CI does not run again on main.
The hosted deploy (deploy.yml) and the self-host releases (auto-release.yml)
ship a commit of main only when CI's merge-queue run on exactly that commit
succeeded; that run also built and attested the Lambdas the deploy ships.

The verdict is CI's newest merge-queue run for the commit, on a queue
branch of main in this repository (a re-run counts: a re-run keeps the run
and updates its conclusion):

- green    the run succeeded;
- red      the run finished any other way (failed, cancelled, timed out);
- absent   no such run exists: the commit reached main without the merge
           queue (an administrator's bypass). Never green: it ships once a
           queued merge on top of it passes (that run tests it too).
- pending  a run that has not finished after waiting up to --wait seconds,
           or GitHub could not be read. Never green.

Prints the verdict and exits 0 only on green.

    python3 .github/scripts/main_ci.py COMMIT [--wait SECONDS]   # in Actions
"""

import json
import os
import sys
import time
import urllib.request

WORKFLOW = ".github/workflows/ci.yml"
QUEUE_BRANCH = "gh-readonly-queue/main/"
POLL_SECS = 30
# GitHub lists a run a few seconds after it starts; a commit whose queue run
# is still missing after this long never went through the queue.
ABSENT_AFTER_SECS = 90


def api(path):
    """GET one GitHub API path as JSON; any failure raises."""
    base = os.environ.get("GITHUB_API_URL", "https://api.github.com")
    req = urllib.request.Request(base + path)
    req.add_header("Accept", "application/vnd.github+json")
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def latest(runs, sha, repo):
    """CI's newest merge-queue run on main for `sha`, or None."""
    own = [
        r for r in runs
        if r.get("path") == WORKFLOW
        and r.get("head_sha") == sha
        and r.get("event") == "merge_group"
        and (r.get("head_branch") or "").startswith(QUEUE_BRANCH)
        and (r.get("head_repository") or {}).get("full_name") == repo
    ]
    if not own:
        return None
    return max(own, key=lambda r: (r.get("run_number") or 0, r.get("id") or 0))


def verdict(run):
    """'green', 'red', or None while there is no finished run."""
    if run is None or run.get("status") != "completed":
        return None
    return "green" if run.get("conclusion") == "success" else "red"


def run(repo, sha, get=api, sleep=time.sleep, now=time.monotonic, wait=0):
    """'green', 'red', 'absent' or 'pending' for CI on `sha`, waiting up to `wait` seconds."""
    start = now()
    deadline = start + wait
    path = f"/repos/{repo}/actions/workflows/ci.yml/runs?event=merge_group&head_sha={sha}&per_page=20"
    while True:
        missing = False
        try:
            r = latest(get(path).get("workflow_runs") or [], sha, repo)
            v = verdict(r)
            if v:
                return v
            missing = r is None
        except Exception as e:
            print(f"could not read CI's runs: {e}", file=sys.stderr)
        if missing and (now() - start >= ABSENT_AFTER_SECS or now() >= deadline):
            return "absent"
        if now() >= deadline:
            return "pending"
        sleep(POLL_SECS)


def main(argv):
    args = argv[1:]
    wait = 0
    if len(args) == 3 and args[1] == "--wait":
        wait = int(args[2])
        args = args[:1]
    if len(args) != 1 or len(args[0]) != 40:
        print("usage: main_ci.py COMMIT [--wait SECONDS] (COMMIT: a full SHA)", file=sys.stderr)
        return 2
    sha = args[0]
    result = run(os.environ["GITHUB_REPOSITORY"], sha, wait=wait)
    print(result)
    if result == "red":
        print(f"::error::CI's merge-queue run failed on {sha}: it is not shipped. "
              "A fix merged through the queue ships once CI passes on it.")
    elif result == "absent":
        print(f"::error::{sha} reached main without the merge queue (no CI merge-queue run tested it): "
              "it is not shipped. Merge through the queue (gh pr merge without --admin); the next queued "
              "merge on top of it is tested with it and ships both.")
    elif result == "pending":
        print(f"::error::CI's merge-queue run has not passed on {sha} yet: it is not shipped.")
    return 0 if result == "green" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
