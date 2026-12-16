#!/usr/bin/env python3
"""Was this push to main already tested, byte for byte, by its pull request?

A pull request's CI run (event pull_request) tests refs/pull/N/merge: the
pull request's head merged onto main as main was then. When the pull request
lands on that same main, the commit pushed to main has the very tree that
run tested, and CI's push run on main (ci.yml) would build and test the
same bytes again. This answers whether that is so; when it is, the push
run's build and test jobs report skipped (ci.yml, job "Changed files") and
the run still concludes success, so the deploy and the releases ship it as
before (main_ci.py).

All of these must hold, or the answer is false and everything runs:

- the push is that one commit: the push's "before" is its first parent;
- GitHub names exactly one pull request for the commit, merged into main,
  whose merge commit is this one;
- CI's newest pull_request run on that pull request's final head (the
  same workflow file, .github/workflows/ci.yml) finished with success, and
  every job of its latest attempt succeeded or was skipped;
- the commit that run checked out (the merge ref commit, read from its
  "Workflow security" job's checkout log, the first job of every run,
  then checked against GitHub's git data) has the
  parents (this push's parent, the pull request's head) and the same tree
  as the pushed commit, and the same ci.yml blob;
- CI's push run on the parent succeeded (main_ci.py). A pull request run
  skips the steps its change cannot affect (rust_affected.py and the
  others) and so leans on the base it merged onto; that base passing is
  what makes the reuse whole.

Any error reading GitHub, anything missing or more than one of anything
answers false: CI runs in full rather than passes without running.

Usage: tested_tree.py SHA PARENT BEFORE   (in Actions: GITHUB_REPOSITORY
and a token with contents, pull-requests and actions read)
Prints "true" or "false" and says why on stderr.
"""

import json
import os
import re
import sys
import urllib.request

WORKFLOW = ".github/workflows/ci.yml"
JOB = "Workflow security"
FETCH_RE = re.compile(r"\+([0-9a-f]{40}):refs/remotes/pull/(\d+)/merge\b")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
OK_JOB = {"success", "skipped"}


def _request(url, accept):
    base = os.environ.get("GITHUB_API_URL", "https://api.github.com")
    if url.startswith("/"):
        url = base + url
    req = urllib.request.Request(url)
    req.add_header("Accept", accept)
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if token:
        # Not sent on to where GitHub redirects a log download.
        req.add_unredirected_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read()


def api(path):
    """GET one GitHub API path as JSON; any failure raises."""
    return json.loads(_request(path, "application/vnd.github+json"))


def text(path):
    """GET one GitHub API path as text (a job's log); any failure raises."""
    return _request(path, "application/vnd.github+json").decode("utf-8", "replace")


def is_sha(s):
    return isinstance(s, str) and bool(SHA_RE.match(s))


def tested_commit(log, number):
    """The merge ref commit a pull_request job's checkout fetched, or None.

    actions/checkout logs `git fetch ... +<sha>:refs/remotes/pull/<n>/merge`
    before any other step of the job runs; the first such line is the one.
    What it names is then checked against GitHub's git data (decide).
    """
    m = FETCH_RE.search(log or "")
    if not m or int(m.group(2)) != number:
        return None
    return m.group(1)


def newest(runs, head):
    own = [
        r for r in runs
        if r.get("path") == WORKFLOW
        and r.get("event") == "pull_request"
        and r.get("head_sha") == head
    ]
    if not own:
        return None
    return max(own, key=lambda r: (r.get("run_number") or 0, r.get("id") or 0))


def decide(repo, sha, parent, before, get=api, get_text=text, parent_verdict=None):
    """(True, why) only when the pushed commit's tree was tested and passed."""
    if not (is_sha(sha) and is_sha(parent)):
        return False, "no full commit or parent"
    if before != parent:
        return False, f"the push is not the one commit (before {before or '-'}, parent {parent})"

    pulls = get(f"/repos/{repo}/commits/{sha}/pulls")
    if not isinstance(pulls, list) or len(pulls) != 1:
        return False, f"{len(pulls) if isinstance(pulls, list) else 'no'} pull requests for the commit, not one"
    pr = pulls[0]
    number = pr.get("number")
    head = (pr.get("head") or {}).get("sha")
    if not pr.get("merged_at") or pr.get("merge_commit_sha") != sha:
        return False, f"#{number} did not merge as this commit"
    if (pr.get("base") or {}).get("ref") != "main" or not is_sha(head) or not isinstance(number, int):
        return False, f"#{number} is not a pull request into main with a head"

    runs = get(f"/repos/{repo}/actions/workflows/ci.yml/runs?event=pull_request&head_sha={head}&per_page=20")
    run = newest((runs or {}).get("workflow_runs") or [], head)
    if run is None:
        return False, f"no CI pull_request run on #{number}'s head {head}"
    if run.get("status") != "completed" or run.get("conclusion") != "success":
        return False, f"CI run {run.get('id')} on #{number}: {run.get('status')} {run.get('conclusion')}"

    jobs = get(f"/repos/{repo}/actions/runs/{run['id']}/jobs?filter=latest&per_page=100") or {}
    listed = jobs.get("jobs") or []
    if not listed or jobs.get("total_count") != len(listed):
        return False, f"could not list every job of run {run['id']}"
    bad = [j.get("name") for j in listed if j.get("conclusion") not in OK_JOB]
    if bad:
        return False, f"run {run['id']} has jobs that did not pass: {', '.join(map(str, bad))}"
    changed = [j for j in listed if j.get("name") == JOB]
    if len(changed) != 1:
        return False, f"run {run['id']} has no single {JOB} job"

    merge = tested_commit(get_text(f"/repos/{repo}/actions/jobs/{changed[0]['id']}/logs"), number)
    if not is_sha(merge):
        return False, f"run {run['id']}'s checkout log names no merge commit of #{number}"

    tested = get(f"/repos/{repo}/git/commits/{merge}")
    pushed = get(f"/repos/{repo}/git/commits/{sha}")
    tested_parents = [p.get("sha") for p in tested.get("parents") or []]
    pushed_parents = [p.get("sha") for p in pushed.get("parents") or []]
    if not pushed_parents or pushed_parents[0] != parent:
        return False, f"GitHub's parent of {sha} is not {parent}"
    if tested_parents != [parent, head]:
        return False, f"run {run['id']} tested #{number} on {tested_parents[0] if tested_parents else '-'}, main moved to {parent}"
    tree = (tested.get("tree") or {}).get("sha")
    if not is_sha(tree) or tree != (pushed.get("tree") or {}).get("sha"):
        return False, f"tree {(pushed.get('tree') or {}).get('sha')} is not the tested {tree}"

    blob_tested = get(f"/repos/{repo}/contents/{WORKFLOW}?ref={merge}").get("sha")
    blob_pushed = get(f"/repos/{repo}/contents/{WORKFLOW}?ref={sha}").get("sha")
    if not is_sha(blob_tested) or blob_tested != blob_pushed:
        return False, f"{WORKFLOW} differs ({blob_tested} tested, {blob_pushed} pushed)"

    verdict = (parent_verdict or (lambda s: None))(parent)
    if verdict != "green":
        return False, f"CI's push run on the parent {parent}: {verdict or 'unknown'}"

    return True, f"run {run['id']} passed on {merge}, #{number} merged onto {parent}: the same tree {tree}"


def safe_decide(*args, **kwargs):
    try:
        return decide(*args, **kwargs)
    except Exception as e:
        return False, f"could not read GitHub: {e}"


def _main_ci_verdict(sha):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import main_ci

    return main_ci.run(os.environ["GITHUB_REPOSITORY"], sha, wait=0)


def main(argv):
    ok, why = False, "usage: tested_tree.py SHA PARENT BEFORE"
    if len(argv) == 4:
        try:
            repo = os.environ["GITHUB_REPOSITORY"]
            ok, why = safe_decide(repo, argv[1], argv[2], argv[3], parent_verdict=_main_ci_verdict)
        except Exception as e:
            ok, why = False, f"tested_tree: {e}"
    print(f"Already tested: {ok}: {why}", file=sys.stderr)
    print("true" if ok else "false")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
