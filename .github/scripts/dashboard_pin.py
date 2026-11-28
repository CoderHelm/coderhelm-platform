"""Keeps one pull request that pins the dashboard to its newest green commit.

selfhost/versions.json pins the dashboard a release ships (`dashboardRef`) to
a full commit SHA of CoderHelm/coderhelm. This moves that pin forward with no
person in the loop (.github/workflows/dashboard-pin.yml):

- the target is the newest commit of the dashboard's main whose own checks
  all finished green (every check run completed as success, neutral or
  skipped, at least one of them, and no failed commit status). Main's head
  still being checked means wait for it; a red commit is passed over for
  the newest green one before it. Only a commit ahead of the current pin
  (GitHub's compare says "ahead") is pinned, never a branch name;
- one pull request, from the fixed branch `dashboard-pin`, carries the
  change. When the dashboard moves again the branch is rebuilt on main's
  head with the new pin and the same pull request is updated; when the pin
  it carries is already the target nothing is pushed (a review and CI are
  not thrown away for nothing). When main already pins the target, an open
  pin pull request is closed;
- its one commit is created through GitHub's API with no author, committer
  or signature of our own, so GitHub signs it as the token's bot and marks
  it verified, which main's signed-commit rule requires. The commit is
  checked to be verified before the branch moves to it;
- the pull request carries the `ch-review` label, so CoderHelm reviews it
  and merges it once its review approves the head and CI is green.

    python3 .github/scripts/dashboard_pin.py [--dispatch-ci]   # in Actions

GH_TOKEN writes to this repository (GITHUB_REPOSITORY). --dispatch-ci also
starts CI on the branch after a push: needed when GH_TOKEN is the workflow's
own token, whose pushes and pull requests start no workflow by themselves.
"""

import base64
import json
import os
import sys
import urllib.error
import urllib.request

DASHBOARD = "CoderHelm/coderhelm"
BRANCH = "dashboard-pin"
LABEL = "ch-review"
VERSIONS = "selfhost/versions.json"
LOOKBACK = 50
GREEN = {"success", "neutral", "skipped"}


class ApiError(Exception):
    def __init__(self, status, body):
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body


def api(method, path, body=None, token=None):
    """One GitHub API call; returns parsed JSON (or None). Raises ApiError."""
    base = os.environ.get("GITHUB_API_URL", "https://api.github.com")
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method)
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read()
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        raise ApiError(e.code, e.read().decode(errors="replace")) from None


def checks_verdict(check_runs, status_state):
    """'green', 'red' or 'pending' for one commit's checks.

    check_runs: the commit's latest check runs; status_state: the combined
    commit status ('pending' with no statuses at all is how GitHub reports
    a commit that has none, so only failure or error count against it)."""
    if status_state in ("failure", "error"):
        return "red"
    if not check_runs:
        return "pending"
    if any(r.get("status") != "completed" for r in check_runs):
        return "pending"
    if all(r.get("conclusion") in GREEN for r in check_runs):
        return "green"
    return "red"


def choose(commits, pinned, verdict_of):
    """(target or None, why) along the dashboard's main, newest first.

    Stops at the current pin. Main's newest commits still being checked
    mean wait: pinning an older one now would only be replaced within the
    hour, with a second review and CI run."""
    for c in commits:
        if c == pinned:
            return pinned, f"main's newest green commit is the pin, {pinned}"
        v = verdict_of(c)
        if v == "green":
            return c, f"{c} is main's newest commit whose checks all passed"
        if v == "pending":
            return None, f"{c} is still being checked; waiting for it"
        print(f"{c}: its checks failed; looking further back", file=sys.stderr)
    return None, f"no green commit in main's newest {len(commits)} that comes after the pin"


def pinned_in(text):
    return json.loads(text).get("dashboardRef")


def with_pin(text, sha):
    """versions.json with dashboardRef set, written as scripts/bump-dashboard.sh writes it."""
    v = json.loads(text)
    v["dashboardRef"] = sha
    return json.dumps(v, indent=2, ensure_ascii=False) + "\n"


def title(sha):
    return f"Pin the dashboard to {sha[:12]}"


def body(old, new):
    return (
        "## Summary\n\n"
        f"Moves the dashboard a release ships (`dashboardRef` in `{VERSIONS}`) to `{new}`, "
        f"the newest commit of the dashboard's `main` whose own checks all passed.\n\n"
        "## Changes\n\n"
        f"- `dashboardRef`: `{old}` becomes `{new}`.\n"
        f"- What changed in the dashboard: https://github.com/{DASHBOARD}/compare/{old}...{new}\n\n"
        "## Verification\n\n"
        "- The commit is on the dashboard's `main`, ahead of the current pin, with every check green.\n"
        "- CI checks the pin is a full commit SHA (`scripts/check-dashboard-ref.mjs`).\n\n"
        "Opened and kept up to date by `.github/workflows/dashboard-pin.yml`; the branch is rebuilt when the dashboard moves again.\n"
    )


class Pinner:
    def __init__(self, repo, call):
        self.repo = repo
        self.call = call  # call(method, path, body=None)

    def r(self, path):
        return f"/repos/{self.repo}{path}"

    def file_at(self, ref):
        got = self.call("GET", self.r(f"/contents/{VERSIONS}?ref={ref}"))
        return base64.b64decode(got["content"]).decode()

    def open_pr(self):
        owner = self.repo.split("/")[0]
        prs = self.call("GET", self.r(f"/pulls?state=open&base=main&head={owner}:{BRANCH}&per_page=10")) or []
        return prs[0] if prs else None

    def branch_exists(self):
        try:
            self.call("GET", self.r(f"/git/ref/heads/{BRANCH}"))
            return True
        except ApiError as e:
            if e.status == 404:
                return False
            raise

    def commit(self, main, text, old, new):
        """A commit on `main` with the new versions.json, made and signed by GitHub."""
        base_tree = self.call("GET", self.r(f"/git/commits/{main}"))["tree"]["sha"]
        tree = self.call("POST", self.r("/git/trees"), {
            "base_tree": base_tree,
            "tree": [{"path": VERSIONS, "mode": "100644", "type": "blob", "content": text}],
        })["sha"]
        # No author, committer or signature: GitHub then signs the commit as
        # the token's bot and marks it verified.
        made = self.call("POST", self.r("/git/commits"), {
            "message": f"{title(new)}\n\ndashboardRef was {old}, now {new}: the newest commit of the\ndashboard's main whose own checks all passed.\n",
            "tree": tree,
            "parents": [main],
        })
        if not (made.get("verification") or {}).get("verified"):
            raise SystemExit(f"GitHub did not sign the pin commit {made.get('sha')} as verified "
                             f"({(made.get('verification') or {}).get('reason')}); main requires signed commits, so the branch is not moved")
        return made["sha"]

    def run(self, target, dispatch_ci=False):
        """Brings the one pin pull request in line with `target`; returns what it did."""
        main = self.call("GET", self.r("/git/ref/heads/main"))["object"]["sha"]
        text = self.file_at(main)
        old = pinned_in(text)
        pr = self.open_pr()
        if old == target:
            if pr:
                self.call("PATCH", self.r(f"/pulls/{pr['number']}"), {"state": "closed"})
                return f"main already pins {target}; closed the pin pull request #{pr['number']}"
            return f"main already pins {target}"
        if pr and pinned_in(self.file_at(pr["head"]["sha"])) == target:
            self.call("POST", self.r(f"/issues/{pr['number']}/labels"), {"labels": [LABEL]})
            return f"#{pr['number']} already pins {target}"
        sha = self.commit(main, with_pin(text, target), old, target)
        if self.branch_exists():
            self.call("PATCH", self.r(f"/git/refs/heads/{BRANCH}"), {"sha": sha, "force": True})
        else:
            self.call("POST", self.r("/git/refs"), {"ref": f"refs/heads/{BRANCH}", "sha": sha})
        if pr:
            n = pr["number"]
            self.call("PATCH", self.r(f"/pulls/{n}"), {"title": title(target), "body": body(old, target)})
            did = f"updated #{n} to pin {target} ({sha})"
        else:
            try:
                n = self.call("POST", self.r("/pulls"), {"title": title(target), "head": BRANCH, "base": "main", "body": body(old, target)})["number"]
            except ApiError as e:
                if e.status == 403:
                    raise SystemExit(
                        f"GitHub refused to open the pin pull request ({e.body}). With the workflow's own token this needs "
                        "the repository setting that lets GitHub Actions create pull requests; or set up the dashboard pin App "
                        "(docs/self-host/updates-security.md, \"The dashboard a release ships\"). The branch has the pin.") from None
                raise
            did = f"opened #{n} to pin {target} ({sha})"
        self.call("POST", self.r(f"/issues/{n}/labels"), {"labels": [LABEL]})
        if dispatch_ci:
            self.call("POST", self.r("/actions/workflows/ci.yml/dispatches"), {"ref": BRANCH})
            did += "; started CI on it"
        return did


def plan(call, pinned):
    """(target or None, why) for the dashboard, from GitHub."""
    commits = [c["sha"] for c in call("GET", f"/repos/{DASHBOARD}/commits?sha=main&per_page={LOOKBACK}")]

    def verdict_of(sha):
        runs = call("GET", f"/repos/{DASHBOARD}/commits/{sha}/check-runs?filter=latest&per_page=100")["check_runs"]
        state = call("GET", f"/repos/{DASHBOARD}/commits/{sha}/status")["state"]
        return checks_verdict(runs, state)

    target, why = choose(commits, pinned, verdict_of)
    if target and target != pinned:
        status = call("GET", f"/repos/{DASHBOARD}/compare/{pinned}...{target}")["status"]
        if status != "ahead":
            return None, f"{target} is not ahead of the pin {pinned} on the dashboard's main (compare says {status})"
    return target, why


def main(argv):
    repo = os.environ["GITHUB_REPOSITORY"]
    token = os.environ.get("GH_TOKEN")
    # The dashboard is public; it is read with the workflow's own token,
    # since an App's token is limited to this repository.
    read_token = os.environ.get("READ_TOKEN") or token

    def call(method, path, body=None):
        return api(method, path, body, token)

    def read(method, path, body=None):
        return api(method, path, body, read_token)

    pinned = pinned_in(Pinner(repo, call).file_at("main"))
    target, why = plan(read, pinned)
    print(why)
    if not target:
        return 0
    print(Pinner(repo, call).run(target, dispatch_ci="--dispatch-ci" in argv))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
