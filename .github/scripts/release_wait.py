"""Waits for the Release run (release.yml) on a tag, and runs it again once
when GitHub's infrastructure, not the build, ended it.

auto-release.yml starts Release on the tag it created and publishes only
once that run succeeded. A hosted runner can be lost mid build (the job ends
with a step still running and an annotation that the runner lost touch with
the server), the system can cancel a job, or a hung step can run into the
job's timeout. None of those is the code's fault, and a second attempt
usually passes. So when the run fails:

- infra   every failed job ended that way: a step left unfinished, no step
          that failed, or an annotation naming a lost runner, a shutdown
          signal, the job's time limit or an internal error. The run's
          failed jobs are run again (rerun-failed-jobs, the same as
          `gh run rerun --failed`) once, on its first attempt only, and
          waited for again.
- build   a step ran and failed: the build is broken, and running it again
          changes nothing. Not retried.
- cancelled  a person cancelled it. Not retried.

Exits 0 only when the run (or its one retry) succeeded.

    python3 .github/scripts/release_wait.py TAG COMMIT   # in auto-release.yml
"""

import json
import os
import re
import sys
import time
import urllib.request

FAILED = {"failure", "cancelled", "timed_out", "startup_failure"}
INFRA = re.compile(
    r"lost communication with the server"
    r"|runner has received a shutdown signal"
    r"|exceeded the maximum execution time"
    r"|hosted runner encountered an error"
    r"|internal server error"
    r"|job was not acquired by runner"
    r"|runner .* did not connect",
    re.I,
)
BY_A_PERSON = re.compile(r"\bcancel+ed by\b", re.I)
FIND_TRIES = 60
FIND_SECS = 10
POLL_SECS = 60


def request(path, method="GET"):
    """One GitHub API call as JSON (None for an empty answer); any failure raises."""
    base = os.environ.get("GITHUB_API_URL", "https://api.github.com")
    req = urllib.request.Request(base + path, method=method)
    req.add_header("Accept", "application/vnd.github+json")
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as r:
        body = r.read()
    return json.loads(body) if body else None


def why_failed(job, annotations):
    """('infra' | 'build' | 'cancelled', reason) for one failed job."""
    name = job.get("name")
    messages = [a.get("message") or "" for a in annotations or []]
    for m in messages:
        if BY_A_PERSON.search(m):
            return "cancelled", f"{name}: {m}"
    for m in messages:
        if INFRA.search(m):
            return "infra", f"{name}: {m}"
    steps = job.get("steps") or []
    unfinished = [s.get("name") for s in steps if s.get("status") != "completed"]
    if unfinished:
        return "infra", f"{name}: the job ended with \"{unfinished[0]}\" unfinished (the runner was lost)"
    failed = [s.get("name") for s in steps if s.get("conclusion") == "failure"]
    if failed:
        return "build", f"{name}: \"{failed[0]}\" failed"
    return "infra", f"{name}: ended {job.get('conclusion')} with no step failing"


def classify(jobs, annotations):
    """('infra' | 'build' | 'cancelled', reasons) for a failed run's jobs.

    annotations maps a job id to its annotations. Retried only when every
    failed job is infra.
    """
    verdicts = [why_failed(j, annotations.get(j.get("id"), [])) for j in jobs if j.get("conclusion") in FAILED]
    if not verdicts:
        return "build", ["no job failed, yet the run did"]
    kinds = {k for k, _ in verdicts}
    kind = "cancelled" if "cancelled" in kinds else "build" if "build" in kinds else "infra"
    return kind, [r for _, r in verdicts]


class Waiter:
    def __init__(self, repo, call=request, sleep=time.sleep, log=print):
        self.repo, self.call, self.sleep, self.log = repo, call, sleep, log

    def find(self, tag, commit):
        path = f"/repos/{self.repo}/actions/workflows/release.yml/runs?branch={tag}&per_page=5"
        for i in range(FIND_TRIES):
            try:
                for r in (self.call(path) or {}).get("workflow_runs") or []:
                    if r.get("head_branch") == tag and r.get("head_sha") == commit:
                        return r["id"]
            except Exception as e:
                self.log(f"could not list the Release runs: {e}")
            if i < FIND_TRIES - 1:
                self.sleep(FIND_SECS)
        return None

    def finished(self, run_id, after_attempt=0):
        """The run once its attempt after `after_attempt` has completed."""
        while True:
            try:
                run = self.call(f"/repos/{self.repo}/actions/runs/{run_id}")
                if run.get("status") == "completed" and (run.get("run_attempt") or 1) > after_attempt:
                    return run
            except Exception as e:
                self.log(f"could not read the Release run: {e}")
            self.sleep(POLL_SECS)

    def verdict(self, run):
        attempt = run.get("run_attempt") or 1
        jobs = (self.call(f"/repos/{self.repo}/actions/runs/{run['id']}/attempts/{attempt}/jobs?per_page=100") or {}).get("jobs") or []
        notes = {}
        for j in jobs:
            if j.get("conclusion") in FAILED:
                try:
                    notes[j.get("id")] = self.call(f"/repos/{self.repo}/check-runs/{j['id']}/annotations") or []
                except Exception as e:
                    self.log(f"could not read the annotations of {j.get('name')}: {e}")
        return classify(jobs, notes)

    def run(self, tag, commit):
        run_id = self.find(tag, commit)
        if not run_id:
            self.log(f"::error::no Release run started on {tag}")
            return 1
        self.log(f"Release run: {os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/{self.repo}/actions/runs/{run_id}")
        run = self.finished(run_id)
        retried = False
        while run.get("conclusion") != "success":
            try:
                kind, reasons = self.verdict(run)
            except Exception as e:
                kind, reasons = "build", [f"its jobs could not be read: {e}"]
            for r in reasons:
                self.log(f"  {r}")
            attempt = run.get("run_attempt") or 1
            if kind != "infra" or retried or attempt > 1:
                why = {"infra": "a lost runner again, after its one retry",
                       "build": "the build failed", "cancelled": "it was cancelled"}[kind]
                self.log(f"::error::the Release run on {tag} ended {run.get('conclusion')}: {why}")
                return 1
            self.log(f"::warning::the Release run on {tag} was ended by GitHub's infrastructure, not the build: "
                     "running its failed jobs again, once")
            self.call(f"/repos/{self.repo}/actions/runs/{run_id}/rerun-failed-jobs", method="POST")
            retried = True
            run = self.finished(run_id, after_attempt=attempt)
        self.log(f"The Release run on {tag} succeeded" + (" on its retry" if retried else ""))
        return 0


def main(argv, env=os.environ):
    if len(argv) != 3 or not re.fullmatch(r"[0-9a-f]{40}", argv[2]) or not re.fullmatch(r"v[0-9A-Za-z.-]+", argv[1]):
        print("usage: release_wait.py TAG COMMIT (TAG: vX.Y.Z..., COMMIT: a full SHA)", file=sys.stderr)
        return 2
    return Waiter(env["GITHUB_REPOSITORY"]).run(argv[1], argv[2])


if __name__ == "__main__":
    sys.exit(main(sys.argv))
