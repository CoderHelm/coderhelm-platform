"""Should this run of deploy.yml build and deploy main's head?

deploy.yml starts three ways, and each run deploys the commit it is on
(github.sha, main's head when it started), never any other:

- workflow_run  CI finished on a commit of main. Deploys when that run
                succeeded and its commit is still main's head. When main
                moved on, the newer commit's own CI run starts the deploy
                of that commit, so a burst of merges deploys once, the
                newest head, and never each commit on the way. A red run
                deploys nothing (a red main ships nothing; the next green
                merge ships).
- schedule      the fallback when GitHub drops a workflow_run: deploys main's
                head unless it is already deployed.
- workflow_dispatch  by hand: always deploys.

Whatever started it, a run skips when main's head is already deployed:
the newest run of deploy.yml on main whose "CDK Deploy" job succeeded is
for that commit. A run that skipped succeeded too, so its conclusion alone
never says what was deployed. Reading GitHub fails open (deploys) for that
check, so a hiccup never stops deploys. The deploy still ships only a
commit CI passed on: the gate runs main_ci.py on it after this says yes.

Writes changed=true or changed=false to $GITHUB_OUTPUT and says why.

    python3 .github/scripts/deploy_gate.py    # in deploy.yml's gate job
"""

import os
import sys

import main_ci

DEPLOY_JOB = "CDK Deploy"


def decide(event, sha, trigger=None, main_head=None, last_deployed=None):
    """(changed, why) for a run on `sha` started by `event`.

    trigger: the CI run that finished (workflow_run only), as GitHub's
    event payload names its fields. main_head: main's head now, or None
    when it could not be read. last_deployed: the commit main's newest
    successful CDK deploy shipped, or None when unknown.
    """
    if event == "workflow_dispatch":
        return True, "run by hand: deploying"
    if event == "workflow_run":
        t = trigger or {}
        if t.get("event") != "push" or t.get("head_branch") != "main":
            return False, "not CI's push run on main: nothing to deploy"
        if t.get("conclusion") != "success":
            return False, (f"CI on {t.get('head_sha')} ended {t.get('conclusion')}: not deployed "
                           "(the next merge to main that passes CI ships)")
        if t.get("head_sha") != sha:
            return False, (f"CI passed on {t.get('head_sha')}, but main is at {sha} now: "
                           "CI's run on that commit deploys it")
        if main_head and main_head != sha:
            return False, (f"main moved on to {main_head} since this run started: "
                           "CI's run on that commit deploys it")
    elif event != "schedule":
        return False, f"started by {event}: deploy.yml deploys on CI, its schedule or by hand"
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
    """The commit of the newest run of deploy.yml on main whose CDK Deploy succeeded."""
    try:
        runs = get(f"/repos/{repo}/actions/workflows/deploy.yml/runs?branch=main&status=success&per_page=30")
        for r in runs.get("workflow_runs") or []:
            if r.get("head_branch") != "main" or (r.get("head_repository") or {}).get("full_name") != repo:
                continue
            jobs = get(f"/repos/{repo}/actions/runs/{r['id']}/jobs?per_page=100").get("jobs") or []
            if any(j.get("name") == DEPLOY_JOB and j.get("conclusion") == "success" for j in jobs):
                return r.get("head_sha")
    except Exception as e:
        print(f"could not read the deploys: {e}", file=sys.stderr)
    return None


def trigger_from_env(env):
    return {
        "event": env.get("RUN_EVENT"),
        "head_branch": env.get("RUN_HEAD_BRANCH"),
        "head_sha": env.get("RUN_HEAD_SHA"),
        "conclusion": env.get("RUN_CONCLUSION"),
    }


def main(env=os.environ, get=main_ci.api):
    repo, event, sha = env["GITHUB_REPOSITORY"], env["EVENT"], env["SHA"]
    head = last = None
    trigger = trigger_from_env(env) if event == "workflow_run" else None
    if event == "workflow_run":
        head = main_head(repo, get)
    if event != "workflow_dispatch":
        last = last_deployed(repo, get)
    changed, why = decide(event, sha, trigger, head, last)
    print(why)
    out = env.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a") as f:
            f.write(f"changed={'true' if changed else 'false'}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
