"""Should this run of deploy.yml build and deploy main's head?

deploy.yml starts three ways, and each run deploys the commit it is on
(github.sha), never any other:

- push          a commit landed on main (through the merge queue, whose CI
                run already tested exactly this commit and built its
                Lambdas). Deploys it while it is still main's head. When
                main moved on, the newer commit's own push run deploys that
                commit, so a burst of merges deploys the newest head and
                never each commit on the way.
- schedule      the fallback when GitHub drops a push run: deploys main's
                head unless it is already deployed.
- workflow_dispatch  by hand: always deploys.

Whatever started it, a run skips when main's head is already deployed:
the newest run of deploy.yml on main whose "CDK Deploy" job succeeded is
for that commit. A run that skipped succeeded too, so its conclusion alone
never says what was deployed. Reading GitHub fails open (deploys) for that
check, so a hiccup never stops deploys. The deploy still ships only a
commit CI passed on in the merge queue: the gate runs main_ci.py on it
after this says yes, and a commit that bypassed the queue fails there.

Writes changed=true or changed=false to $GITHUB_OUTPUT and says why.

    python3 .github/scripts/deploy_gate.py    # in deploy.yml's gate job
"""

import os
import sys

import main_ci

DEPLOY_JOB = "CDK Deploy"
EVENTS = ("push", "schedule", "workflow_dispatch")


def decide(event, sha, main_head=None, last_deployed=None):
    """(changed, why) for a run on `sha` started by `event`.

    main_head: main's head now, or None when it could not be read.
    last_deployed: the commit main's newest successful CDK deploy shipped,
    or None when unknown.
    """
    if event == "workflow_dispatch":
        return True, "run by hand: deploying"
    if event not in EVENTS:
        return False, f"started by {event}: deploy.yml deploys on a push to main, its schedule or by hand"
    if event == "push" and main_head and main_head != sha:
        return False, (f"main moved on to {main_head} since {sha} landed: "
                       "the push of that commit deploys it")
    if last_deployed and last_deployed == sha:
        return False, f"{sha} is already deployed: skipping"
    return True, f"main is at {sha}, last deployed {last_deployed or 'unknown'}: deploying"


def main_head(repo, get=main_ci.api):
    try:
        return (get(f"/repos/{repo}/git/ref/heads/main").get("object") or {}).get("sha")
    except Exception as e:
        print(f"could not read main's head: {e}", file=sys.stderr)
        return None


def last_deployed(repo, get=main_ci.api):
    """The commit of the newest run of deploy.yml on main whose CDK Deploy succeeded.

    A run's CDK Deploy can succeed while the run is still going (its
    self-host release follows in the same run), so runs in progress count.
    """
    try:
        runs = get(f"/repos/{repo}/actions/workflows/deploy.yml/runs?branch=main&per_page=30")
        for r in runs.get("workflow_runs") or []:
            if r.get("head_branch") != "main" or (r.get("head_repository") or {}).get("full_name") != repo:
                continue
            # workflow_run: deploys CI's run on main started, before deploys
            # followed the push.
            if r.get("event") not in EVENTS + ("workflow_run",):
                continue
            jobs = get(f"/repos/{repo}/actions/runs/{r['id']}/jobs?per_page=100").get("jobs") or []
            if any(j.get("name") == DEPLOY_JOB and j.get("conclusion") == "success" for j in jobs):
                return r.get("head_sha")
    except Exception as e:
        print(f"could not read the deploys: {e}", file=sys.stderr)
    return None


def main(env=os.environ, get=main_ci.api):
    repo, event, sha = env["GITHUB_REPOSITORY"], env["EVENT"], env["SHA"]
    head = last = None
    if event == "push":
        head = main_head(repo, get)
    if event != "workflow_dispatch":
        last = last_deployed(repo, get)
    changed, why = decide(event, sha, head, last)
    print(why)
    out = env.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a") as f:
            f.write(f"changed={'true' if changed else 'false'}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
