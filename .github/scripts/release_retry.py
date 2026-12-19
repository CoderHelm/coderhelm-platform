"""Re-runs a Runner release run's failed jobs when no machine took them.

GitHub ends a job that no hosted machine picked up (macOS machines are
scarce) as cancelled, with the annotation "The job was not acquired by
Runner of type hosted even after multiple attempts", before any step runs.
runner-release.yml asks this script, through runner-release-retry.yml,
about each of its runs that had a cancelled job. Once the run has finished
it re-runs the run's failed jobs (GitHub keeps every job that passed and
its artifacts, and redoes the rest and what needs them) when:

- the run is this repository's runner-release.yml;
- every job that went wrong is one no machine took (a build that failed, a
  test that failed, a run someone cancelled: a person looks at those);
- the run has had fewer than MAX_ATTEMPTS attempts.

    RUN_ID=<id> GH_TOKEN=... GITHUB_REPOSITORY=owner/repo python3 .github/scripts/release_retry.py
"""

import json
import os
import re
import sys
import time
import urllib.request

WORKFLOW = ".github/workflows/runner-release.yml"
MAX_ATTEMPTS = 3
WENT_WRONG = {"failure", "cancelled", "timed_out", "startup_failure"}
NOT_ACQUIRED = re.compile(r"not acquired by runner", re.IGNORECASE)


def not_acquired(job, annotations):
    """True when no machine took this job: GitHub's annotation, and no step ran."""
    if not any(NOT_ACQUIRED.search(a.get("message") or "") for a in annotations):
        return False
    return not any(s.get("conclusion") not in (None, "skipped") for s in job.get("steps") or [])


def decide(run, jobs, annotations, repository, max_attempts=MAX_ATTEMPTS):
    """('rerun' or 'leave', why). annotations: job id -> its annotations."""
    if run.get("path") != WORKFLOW or (run.get("repository") or {}).get("full_name") != repository:
        return "leave", f"run {run.get('id')} is not this repository's {WORKFLOW}"
    if run.get("status") != "completed":
        return "leave", f"run {run.get('id')} has not finished"
    if run.get("conclusion") == "success":
        return "leave", "the run passed"
    wrong = [j for j in jobs if j.get("conclusion") in WENT_WRONG]
    untaken = [j for j in wrong if not_acquired(j, annotations.get(j["id"], []))]
    others = [j for j in wrong if j not in untaken]
    if not untaken:
        return "leave", "no job of this attempt went untaken by a machine"
    if others:
        names = ", ".join(f"{j['name']} ({j['conclusion']})" for j in others)
        return "leave", f"other jobs went wrong too, for a person to look at: {names}"
    attempt = int(run.get("run_attempt") or 1)
    if attempt >= max_attempts:
        return "leave", f"no machine took {', '.join(j['name'] for j in untaken)} in {attempt} attempts; re-run it by hand"
    return "rerun", f"no machine took {', '.join(j['name'] for j in untaken)}; re-running the failed jobs (attempt {attempt + 1})"


class Api:
    def __init__(self, token, repository, base="https://api.github.com"):
        self.token, self.repository, self.base = token, repository, base.rstrip("/")

    def call(self, method, path):
        req = urllib.request.Request(
            f"{self.base}/repos/{self.repository}/{path}",
            method=method,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            },
        )
        with urllib.request.urlopen(req, timeout=60) as r:
            body = r.read()
        return json.loads(body) if body else None


def wait_for(api, run_id, timeout_s=1800, every_s=30, sleep=time.sleep):
    """The run, once it has finished (the job that asked is part of it)."""
    waited = 0
    while True:
        run = api.call("GET", f"actions/runs/{run_id}")
        if run.get("status") == "completed" or waited >= timeout_s:
            return run
        sleep(every_s)
        waited += every_s


def main(env=os.environ, api=None, sleep=time.sleep, out=sys.stdout):
    run_id = env.get("RUN_ID", "")
    if not run_id.isdigit():
        print(f"::error::RUN_ID must be a run id, not {run_id!r}", file=out)
        return 1
    repository = env["GITHUB_REPOSITORY"]
    api = api or Api(env["GH_TOKEN"], repository, env.get("GITHUB_API_URL", "https://api.github.com"))
    run = wait_for(api, run_id, sleep=sleep)
    attempt = int(run.get("run_attempt") or 1)
    jobs = api.call("GET", f"actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100").get("jobs", [])
    annotations = {
        j["id"]: api.call("GET", f"check-runs/{j['id']}/annotations") or []
        for j in jobs
        if j.get("conclusion") in WENT_WRONG
    }
    action, why = decide(run, jobs, annotations, repository)
    print(why, file=out)
    summary = env.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as f:
            f.write(f"Run {run_id}, attempt {attempt}: {why}\n")
    if action == "rerun":
        api.call("POST", f"actions/runs/{run_id}/rerun-failed-jobs")
    return 0


if __name__ == "__main__":
    sys.exit(main())
