#!/usr/bin/env python3
"""Plans the automatic self-host releases (.github/workflows/auto-release.yml).

    python3 .github/scripts/auto_release.py plan --repo OWNER/NAME --mode MODE \\
        [--commit SHA] [--version vX.Y.Z] [--evidence FILE] [--min-gap-hours H] \\
        [--due-file FILE] --notes-dir DIR [--github-output "$GITHUB_OUTPUT"]
    python3 .github/scripts/auto_release.py follow-up --repo OWNER/NAME \\
        [--record FILE] [--wait-minutes M] [--since TIME] [--github-output "$GITHUB_OUTPUT"]

Run in a full clone of main (all tags fetched). Two update channels
(docs/self-host/updates.md, "Channels"):

  beta     a nightly prerelease vX.Y.Z-beta.YYYYMMDD of the deployed commit
           SHA on main. Its tag also carries a signed statement for the
           stable tag vX.Y.Z on the same commit, made in the same run, so the
           beta can be promoted later without signing anything then.
  stable   vX.Y.Z: a promoted beta (same commit, same version number without
           the suffix), or cut straight from the deployed commit SHA (an
           urgent fix: deploy.yml run by hand with "stable release").

Modes:

  beta      the beta for SHA, or a skip: SHA already has a release tag, a
            later commit already has one, or nothing that ships in a
            self-host release changed since the last release of either kind
            (SHIPPED: the paths the release bundle is built from). With
            --min-gap-hours (the beta deploy.yml starts after each deploy),
            also a skip while the newest published release is younger than
            that: a burst of deploys makes one beta. The skip records when
            the gap ends (--due-file, a minute past it), and the follow-up
            (below) starts the run that releases what waited, unless a
            newer deploy or the nightly released it first;
  stable    the stable release for SHA, or a skip (the same reasons, counted
            from the last stable release);
  promote   the newest beta that is ready (below), as a stable release; with
            --version (a beta tag, or the stable vX.Y.Z it would become),
            that one beta, and only when it is ready too.

A beta is ready to promote on evidence, never on age. Live installs whose
admin turned the release report on tell CoderHelm how each release did
there (services/gateway/src/routes/hybrid_release.rs): how the post-update
watch ended, and how many runs and Chat answers finished on it. --evidence
is those reports (a DynamoDB Query of the RELEASE_EVIDENCE partition, as the
workflow reads it). A beta is ready when:

  - one live install reports it installed with a healthy watch, at least
    one finished run on it, and at least one Chat answer on it when that
    install uses Chat;
  - no regression was found in it: no install rolled it back, and no open
    issue labelled RELEASE_BLOCKER names it (or the stable version it
    would become);
  - its stable version doesn't exist yet and sorts above every stable
    release, its GitHub release is published, and its tag carries the
    stable statement.

The newest ready beta is promoted: a newer beta that carries the fix for a
regression found in an older one is ready on its own evidence, and the
older one never is. Reports that can't be read promote nothing. The notes
of the stable release say what the evidence was.

The version (the stable number, X.Y.Z): the highest of the last stable
release and the last beta's X.Y.Z on SHA's history, bumped:
  minor  when a pull request merged since the last release of either kind is
         a feature: the "enhancement" or "feature" label, or a conventional
         "feat:" / "feat(scope):" title;
  patch  otherwise;
and never below installer/package.json's version at SHA, which is how a
maintainer asks for a minor or major release in a reviewed pull request (the
first self-host release, v0.7.0, comes from it). So every beta has its own
X.Y.Z: a beta that never becomes stable is skipped, and a promoted one always
sorts below every later beta, as its code is older.

Only tags on main count: a v* tag anywhere else is never a release (installs
refuse it), so it neither sets the base nor blocks the plan; the version
skips past its name instead. The tag it names never exists yet: a tag is
never re-cut or moved.

follow-up (.github/workflows/beta-follow-up.yml) reads a skip record and
says due=true once its time has come, while the commit it skipped is in no
release yet and no run of auto-release.yml is queued or running; that
workflow then starts auto-release.yml in mode beta-after-deploy, which plans
again with the gap, so a follow-up never cuts a second beta within it and a
commit released meanwhile is skipped. A record older than FOLLOW_UP_HOURS
past its time is left to the nightly. Two ways it runs:

  the waiter   the run that skipped starts beta-follow-up.yml with its own
               record (--record). GitHub holds that run for its environment's
               wait timer, on no machine, then it checks. While the answer
               may still change it writes again=true, and the workflow starts
               a new waiter with the same record. So the beta never waits on
               GitHub's schedule. A newer skip's waiter replaces it. A run
               GitHub didn't hold (no timer set) sleeps here instead, for what
               is left of --wait-minutes since --since, so waiters never
               follow each other without a pause;
  the backstop every 30 minutes (when GitHub runs the schedule), or by
               hand: one check of the newest record (the "beta-due" artifact
               of a run of auto-release.yml on main).

Outputs (GITHUB_OUTPUT): releases (a JSON list of {kind, channel, tag,
commit, previous, stable_tag, beta}), count, summary, and due (when the gap
ends) and due_record (the skip record, JSON) on a skip for the gap;
follow-up writes due (true or false), why, and again (true when a waiter
has no final answer yet). Notes for each release
go to DIR/<tag>.md. Only the standard library is used; git and gh must be on
PATH.
"""

import argparse
import io
import json
import os
import re
import subprocess
import sys
import time
import zipfile
from datetime import datetime, timedelta, timezone

STABLE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
BETA = re.compile(r"^v(\d+)\.(\d+)\.(\d+)-beta\.(\d{8})$")
FEATURE_TITLE = re.compile(r"^feat(\([^)]*\))?!?:", re.IGNORECASE)
FEATURE_LABELS = {"enhancement", "feature"}
RELEASE_BLOCKER = "release-blocker"
# The block in a beta's tag message holding the signed statement for its
# stable tag (the same format as the release attestation installs read).
STABLE_BEGIN = "-----BEGIN CODERHELM STABLE ATTESTATION-----"
STABLE_END = "-----END CODERHELM STABLE ATTESTATION-----"
# The skip record a beta skipped for the gap leaves (an artifact of its run),
# the margin past the gap's end it is due at, and how long past that time the
# follow-up still acts on it (after that the nightly has had its turn).
DUE_ARTIFACT = "beta-due"
DUE_MARGIN = timedelta(minutes=1)
FOLLOW_UP_HOURS = 24
# How often a waiter checks again while a run of auto-release.yml is queued or
# running.
POLL_SECONDS = 120

# What a self-host release is built from (.github/workflows/release.yml, build
# job): the Rust Lambdas (services/), the MCP proxy and the updater (lambda/),
# the CDK app and the CloudFormation templates (infra/), the installer
# (installer/), install.sh, the dashboard pin and
# migrations (selfhost/), the dashboard pin check, the Rust build and its
# inputs digest and reuse check (scripts/rust-build.sh, scripts/rust-inputs.mjs,
# .github/scripts/rust-build-reuse.sh), and the release workflow.
SHIPPED = (
    "services/",
    "lambda/",
    "infra/",
    "installer/",
    "selfhost/",
    "scripts/check-dashboard-ref.mjs",
    "scripts/rust-build.sh",
    "scripts/rust-inputs.mjs",
    ".github/scripts/rust-build-reuse.sh",
    ".github/workflows/release.yml",
)


def parse(tag):
    """(major, minor, patch) of a stable release tag, or None."""
    m = STABLE.match(tag or "")
    return tuple(int(x) for x in m.groups()) if m else None


def parse_beta(tag):
    """((major, minor, patch), "YYYYMMDD") of a beta tag, or None."""
    m = BETA.match(tag or "")
    return (tuple(int(x) for x in m.groups()[:3]), m.group(4)) if m else None


def target(tag):
    """The stable X.Y.Z a release tag stands for (a beta's, without its suffix), or None."""
    b = parse_beta(tag)
    return parse(tag) or (b[0] if b else None)


def order(tag):
    """Sort key of a release tag: by X.Y.Z, a beta before its stable release, betas by date."""
    b = parse_beta(tag)
    return (b[0], 0, b[1]) if b else (parse(tag), 1, "")


def is_release(tag):
    return bool(parse(tag) or parse_beta(tag))


def fmt(v):
    return "v%d.%d.%d" % v


def ships(paths):
    """The changed paths that are part of a self-host release."""
    return [p for p in paths if any(p == s or (s.endswith("/") and p.startswith(s)) for s in SHIPPED)]


def is_feature(pr):
    labels = {str(n).lower() for n in pr.get("labels") or []}
    return bool(labels & FEATURE_LABELS) or bool(FEATURE_TITLE.match(pr.get("title") or ""))


def next_version(last, prs, floor=None):
    """The version after `last` (a tuple, or None for no release yet) for these pull requests."""
    base = last or (0, 0, 0)
    if any(is_feature(p) for p in prs):
        bumped = (base[0], base[1] + 1, 0)
    else:
        bumped = (base[0], base[1], base[2] + 1)
    if floor and floor > bumped:
        return floor
    return bumped


MAX_LISTED = 100


def notes(repo, tag, previous, prs):
    """Markdown release notes: the merged pull requests, features first (the newest MAX_LISTED)."""
    lines = ["## What changed", ""]
    shown = sorted(prs, key=lambda p: p.get("number") or 0)[-MAX_LISTED:]
    feats = [p for p in shown if is_feature(p)]
    rest = [p for p in shown if not is_feature(p)]
    if not prs:
        lines.append("- Maintenance changes (no pull request found for the commits).")
    for group, title in ((feats, "Features"), (rest, "Fixes and changes")):
        if not group:
            continue
        if feats:
            lines += ["### " + title, ""]
        for p in group:
            # One line each; a title can't break the list or start a heading.
            t = " ".join(str(p.get("title") or "").split())
            lines.append("- %s (#%d)" % (t, p["number"]) if p.get("number") else "- %s" % t)
        lines.append("")
    if len(prs) > len(shown):
        lines += ["And %d earlier pull request(s)." % (len(prs) - len(shown)), ""]
    if previous:
        lines.append("**Full list of changes:** https://github.com/%s/compare/%s...%s" % (repo, previous, tag))
    return "\n".join(lines).rstrip() + "\n"


def plan(commit, tags, tags_at_commit, is_ancestor, changed_paths, merged_prs, floor=None, on_main=None,
         channel="stable", date=None):
    """The decision for `commit` on a channel: {skip, reason, tag, previous, prs, stable_tag}.

    tags            every tag name in the repository;
    tags_at_commit  the tag names pointing at `commit`;
    is_ancestor     f(tag) -> True when the tag's commit is in `commit`'s history;
    changed_paths   f(previous_tag_or_None) -> paths changed since it;
    merged_prs      f(previous_tag_or_None) -> pull requests merged since it;
    floor           installer/package.json's version as a tuple, or None;
    on_main         f(tag) -> True when the tag's commit is on main (default: is_ancestor);
    channel         "stable" (vX.Y.Z) or "beta" (vX.Y.Z-beta.<date>);
    date            the beta's date, YYYYMMDD (UTC).
    """
    on_main = on_main or is_ancestor
    beta = channel == "beta"
    released = [t for t in tags_at_commit if (is_release(t) if beta else parse(t))]
    if released:
        return {"skip": True, "reason": "%s is already released as %s" % (commit[:12], ", ".join(sorted(released)))}
    releases = sorted((t for t in tags if is_release(t) and on_main(t)), key=order)
    mine = [t for t in releases if is_ancestor(t)]
    if releases and (not mine or order(releases[-1]) > order(mine[-1])):
        return {"skip": True, "reason": "%s is newer than this commit's history: a later commit is already released" % releases[-1]}
    last_any = mine[-1] if mine else None
    stables = [t for t in mine if parse(t)]
    last_stable = stables[-1] if stables else None
    # A beta counts what changed since the last release of either kind; a
    # stable release since the last stable one (a beta of the same code
    # doesn't make it pointless).
    since = last_any if beta else last_stable
    shipped = ships(changed_paths(since))
    if not shipped:
        return {"skip": True, "reason": "nothing that ships in a self-host release changed since %s" % (since or "the start")}
    prs = merged_prs(since)
    bump = prs if since == last_any else merged_prs(last_any)
    bases = [target(t) for t in mine]
    version = next_version(max(bases) if bases else None, bump, floor)
    if beta and not re.fullmatch(r"\d{8}", str(date or "")):
        raise ValueError("a beta needs its date, YYYYMMDD")

    def name(v):
        return "%s-beta.%s" % (fmt(v), date) if beta else fmt(v)
    # A name taken by a tag that isn't a release (not on main) is skipped, never
    # reused; so is a stable number taken by any tag, as a beta's stable tag.
    while name(version) in tags or fmt(version) in tags:
        version = (version[0], version[1], version[2] + 1)
    return {"skip": False, "reason": "%d shipped file(s) changed since %s" % (len(shipped), since or "the start"),
            "tag": name(version), "previous": since, "prs": prs, "stable_tag": fmt(version)}


def proof(rows):
    """What the reports say about one beta: {healthy, ready, rolled_back, runs, answers}.

    rows  [{watch, runs, answers, chat}], one per install that reported it.
    ready counts the installs that show it working: a healthy watch, a
    finished run, and a Chat answer when that install uses Chat.
    """
    rows = rows or []
    n = lambda r, k: max(0, int(r.get(k) or 0))  # noqa: E731
    healthy = [r for r in rows if r.get("watch") == "healthy"]
    ready = [r for r in healthy if n(r, "runs") >= 1 and (n(r, "answers") >= 1 or not r.get("chat"))]
    return {"installs": len(rows), "healthy": len(healthy), "ready": len(ready),
            "rolled_back": sum(1 for r in rows if r.get("watch") == "rolled_back"),
            "runs": sum(n(r, "runs") for r in healthy), "answers": sum(n(r, "answers") for r in healthy),
            "chat": sum(1 for r in healthy if r.get("chat"))}


def unproven(p):
    """Why the evidence `p` (proof) doesn't make a beta ready, or None."""
    if p["rolled_back"]:
        return "a regression was found in it: %d install(s) rolled it back" % p["rolled_back"]
    if p["ready"]:
        return None
    if not p["installs"]:
        return "no live install has reported it installed"
    if not p["healthy"]:
        return "no install's post-update watch has ended healthy on it yet"
    if not p["runs"]:
        return "installed and healthy, but no run has finished on it yet"
    return "installed and healthy with runs, but no Chat answer has finished on it on an install that uses Chat"


def plan_promote(betas, tags, stables, blockers, evidence, version=None):
    """The beta to promote to stable: {skip, reason, tag, beta, commit, error, proof}.

    betas     [{tag, commit, published_at (datetime or None), draft, attested}],
              the beta tags on main;
    tags      every tag name in the repository;
    stables   the stable release tags on main;
    blockers  [{number, text}]: the open issues labelled RELEASE_BLOCKER, or
              None when they couldn't be read (then nothing is promoted);
    evidence  {beta tag: [{watch, runs, answers, chat}]}: the installs'
              reports, or None when they couldn't be read (then nothing is
              promoted);
    version   a beta tag, or the stable vX.Y.Z it would become: that beta,
              only when it is ready (an error when it can't be).
    """
    names = set(tags)
    top = max((parse(t) for t in stables if parse(t)), default=None)

    def blocked_by(b):
        words = {b["tag"], fmt(target(b["tag"]))}
        for i in blockers or []:
            found = set(re.findall(r"v\d+\.\d+\.\d+(?:-beta\.\d{8})?", i.get("text") or ""))
            if found & words:
                return i
        return None

    def why_not(b):
        t = target(b["tag"])
        if fmt(t) in names:
            return "%s exists already" % fmt(t)
        if top and t <= top:
            return "%s is out, newer than %s" % (fmt(top), fmt(t))
        if not b.get("attested"):
            return "its tag carries no signed statement for %s (cut before betas were promoted)" % fmt(t)
        if b.get("draft") or not b.get("published_at"):
            return "its GitHub release isn't published"
        if blockers is None:
            return "the open %s issues couldn't be read" % RELEASE_BLOCKER
        i = blocked_by(b)
        if i:
            return "a regression was found in it: issue #%s (%s)" % (i.get("number"), RELEASE_BLOCKER)
        if evidence is None:
            return "the installs' release reports couldn't be read"
        return unproven(proof(evidence.get(b["tag"])))

    ordered = sorted(betas, key=lambda b: order(b["tag"]), reverse=True)
    if version:
        pick = [b for b in ordered if version in (b["tag"], fmt(target(b["tag"])))]
        if not pick:
            return {"skip": True, "error": True, "reason": "%s is not a beta on main" % version}
        reason = why_not(pick[0])
        if reason:
            return {"skip": True, "error": True, "reason": "%s can't be promoted: %s" % (pick[0]["tag"], reason)}
        ordered = pick
    passed = []
    for b in ordered:
        reason = why_not(b)
        if not reason:
            return {"skip": False, "reason": "%s promoted%s" % (b["tag"], ("; " + "; ".join(passed)) if passed else ""),
                    "tag": fmt(target(b["tag"])), "beta": b["tag"], "commit": b["commit"],
                    "proof": proof(evidence.get(b["tag"]))}
        passed.append("%s: %s" % (b["tag"], reason))
        if fmt(target(b["tag"])) in names or (top and target(b["tag"]) <= top):
            break  # every older beta is behind the newest stable release too
    return {"skip": True, "reason": "no beta to promote" + ((": " + "; ".join(passed)) if passed else " (none on main)")}


def evidence_notes(beta, p):
    """The notes' paragraph on what made `beta` stable (counts only)."""
    chat = (" and %d Chat answer(s)" % p["answers"]) if p["chat"] else ""
    return ("## Why it is stable\n\n"
            "Promoted from %s on evidence from live installs, not on age: %d install(s) reported it installed "
            "with a healthy post-update watch, %d of them with real work finished on it (%d run(s)%s), and no "
            "install rolled it back.\n\n" % (beta, p["healthy"], p["ready"], p["runs"], chat))


def read_evidence(path):
    """{beta tag: [rows]} from a DynamoDB Query's JSON (aws dynamodb query), or None."""
    if not path:
        return None
    try:
        with open(path, encoding="utf-8") as f:
            items = json.load(f).get("Items")
    except (OSError, ValueError, AttributeError):
        return None
    if not isinstance(items, list):
        return None
    out = {}
    for i in items:
        v = lambda k, t: (i.get(k) or {}).get(t)  # noqa: E731
        tag = v("version", "S") or ""
        if not parse_beta(tag) and not parse(tag):
            continue
        try:
            row = {"watch": v("watch", "S") or "", "runs": int(v("runs", "N") or 0), "answers": int(v("answers", "N") or 0),
                   "chat": bool(v("chat", "BOOL"))}
        except ValueError:
            continue
        out.setdefault(tag, []).append(row)
    return out


# ---------------------------------------------------------------------------
# git and GitHub
# ---------------------------------------------------------------------------


def _run(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


def _merged_prs(repo, since):
    """Pull requests merged into main (on or after the date `since`, YYYY-MM-DD, when given), with their merge commits."""
    search = "merged:>=%s" % since if since else ""
    try:
        out = _run("gh", "pr", "list", "-R", repo, "--state", "merged", "--base", "main", "--limit", "1000",
                   "--search", search, "--json", "number,title,labels,mergeCommit")
    except subprocess.CalledProcessError:
        return []
    return [{"number": p["number"], "title": p.get("title") or "", "labels": [l.get("name") for l in p.get("labels") or []],
             "commit": (p.get("mergeCommit") or {}).get("oid")} for p in json.loads(out or "[]")]


def _main_ref(fallback):
    ok = subprocess.run(["git", "rev-parse", "-q", "--verify", "refs/remotes/origin/main"], capture_output=True).returncode == 0
    return "refs/remotes/origin/main" if ok else fallback


def _is_ancestor(tag, of):
    return subprocess.run(["git", "merge-base", "--is-ancestor", tag + "^{commit}", of], capture_output=True).returncode == 0


def _prs_between(repo, previous, commit):
    """The pull requests whose merge commit is in previous..commit of main."""
    rng = "%s..%s" % (previous, commit) if previous else commit
    shas = set(_run("git", "log", "--first-parent", "--format=%H", rng).split())
    since = _run("git", "log", "-1", "--format=%cs", previous + "^{commit}").strip() if previous else None
    found = [p for p in _merged_prs(repo, since) if p["commit"] in shas]
    return sorted(found, key=lambda p: p["number"])


def git_plan(repo, commit, channel="stable", date=None):
    tags = [t for t in _run("git", "tag", "-l", "v*").split() if t]
    at = [t for t in _run("git", "tag", "--points-at", commit, "-l", "v*").split() if t]
    main = _main_ref(commit)

    def changed(previous):
        if not previous:
            return _run("git", "ls-tree", "-r", "--name-only", commit).split("\n")
        return [p for p in _run("git", "diff", "--name-only", previous, commit).split("\n") if p]

    floor = None
    try:
        floor = parse("v" + json.loads(_run("git", "show", "%s:installer/package.json" % commit)).get("version", ""))
    except (subprocess.CalledProcessError, ValueError):
        pass
    return plan(commit, tags, at, lambda t: _is_ancestor(t, commit), changed, lambda p: _prs_between(repo, p, commit),
                floor, on_main=lambda t: _is_ancestor(t, main), channel=channel, date=date)


def _when(s):
    try:
        return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) if s else None
    except ValueError:
        return None


def _blockers(repo):
    try:
        out = _run("gh", "issue", "list", "-R", repo, "--label", RELEASE_BLOCKER, "--state", "open", "--limit", "200",
                   "--json", "number,title,body")
    except subprocess.CalledProcessError:
        return None
    return [{"number": i["number"], "text": "%s\n%s" % (i.get("title") or "", i.get("body") or "")} for i in json.loads(out or "[]")]


def too_soon(published, now, hours):
    """Why a beta waits: the newest of `published` (datetimes of published
    releases) is under `hours` old. None when it may be cut."""
    if not hours:
        return None
    seen = [p for p in published if p]
    if not seen:
        return None
    newest = max(seen)
    age = (now - newest).total_seconds() / 3600
    if age >= hours:
        return None
    return ("the newest release was published %.1f hour(s) ago, under the %g-hour gap between betas: "
            "the follow-up at %s releases this, unless the next deploy or the nightly does first"
            % (age, hours, _iso(due_at(published, hours))))


def _iso(t):
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def due_at(published, hours):
    """When a beta skipped for the gap may be cut: the newest of `published`
    plus `hours`, and a minute's margin. None when nothing was published."""
    seen = [p for p in published if p]
    return max(seen) + timedelta(hours=hours) + DUE_MARGIN if seen else None


def skip_record(commit, published, now, hours):
    """What a beta skipped for the gap leaves for the follow-up: {commit, skipped_at, due}."""
    return {"commit": commit, "skipped_at": _iso(now), "due": _iso(due_at(published, hours))}


def follow_up(record, now, released_in, busy=False):
    """Whether the follow-up starts the beta a skip left: {due, reason, wait}.

    record       the newest skip record ({commit, skipped_at, due}), or None;
    released_in  f(commit, skipped_at) -> the release tag that already holds
                 the commit (published since the skip), or None;
    busy         a run of auto-release.yml is queued or running (a bool, or
                 f() -> bool, asked only when it matters): it plans again
                 itself, and a new run would only replace a queued one.
    wait         seconds after which checking again may answer otherwise
                 (not due yet, or busy); None when the answer is final.
    """
    if not record:
        return {"due": False, "reason": "no beta was skipped for the gap", "wait": None}
    commit, due, skipped = record.get("commit"), _when(record.get("due")), _when(record.get("skipped_at"))
    if not (isinstance(commit, str) and re.fullmatch(r"[0-9a-f]{40}", commit)) or not due or not skipped:
        return {"due": False, "reason": "the skip record can't be read", "wait": None}
    if now < due:
        return {"due": False, "reason": "%s waits for the gap: due at %s" % (commit[:12], _iso(due)),
                "wait": max(1, int((due - now).total_seconds() + 0.999))}
    if now > due + timedelta(hours=FOLLOW_UP_HOURS):
        return {"due": False, "reason": "%s was due at %s, over %d hours ago: left to the nightly" % (commit[:12], _iso(due), FOLLOW_UP_HOURS),
                "wait": None}
    tag = released_in(commit, skipped)
    if tag:
        return {"due": False, "reason": "%s is already released in %s" % (commit[:12], tag), "wait": None}
    if busy() if callable(busy) else busy:
        return {"due": False, "reason": "%s is due, but a run of auto-release.yml is queued or running: checked again later" % commit[:12],
                "wait": POLL_SECONDS}
    return {"due": True, "reason": "%s was skipped for the gap and is due since %s" % (commit[:12], _iso(due)), "wait": None}


def wait_for_due(record, released_in, busy, clock, sleep, minutes):
    """follow_up, checked again as long as waiting may change its answer, for
    at most `minutes` (a waiter). {due, reason, again}: again is True when the
    minutes ran out before a final answer, so a new waiter carries on.

    clock  f() -> now (an aware datetime); sleep  f(seconds).
    """
    end = clock() + timedelta(minutes=minutes)
    while True:
        now = clock()
        r = follow_up(record, now, released_in, busy)
        if r["wait"] is None:
            return {"due": r["due"], "reason": r["reason"], "again": False}
        left = (end - now).total_seconds()
        if left <= 0:
            return {"due": False, "reason": r["reason"] + "; this waiter's time is up, a new one carries on", "again": True}
        sleep(min(r["wait"], left))


def _api_json(path):
    try:
        return json.loads(_run("gh", "api", path))
    except (subprocess.CalledProcessError, ValueError):
        return None


def _due_record(repo):
    """The newest skip record: the DUE_ARTIFACT of a run of auto-release.yml on
    this repository's main, or of deploy.yml there (which calls it after each
    deploy), for that run's own commit. None when there is none."""
    found = _api_json("repos/%s/actions/artifacts?name=%s&per_page=20" % (repo, DUE_ARTIFACT)) or {}
    arts = sorted((a for a in found.get("artifacts") or [] if not a.get("expired")),
                  key=lambda a: a.get("created_at") or "", reverse=True)
    for a in arts:
        run = (a.get("workflow_run") or {}).get("id")
        r = _api_json("repos/%s/actions/runs/%s" % (repo, run)) if run else None
        if not r or r.get("path") not in RELEASE_PATHS or r.get("head_branch") != "main" \
                or (r.get("head_repository") or {}).get("full_name") != repo:
            continue
        try:
            raw = subprocess.run(["gh", "api", "repos/%s/actions/artifacts/%s/zip" % (repo, a["id"])],
                                 check=True, capture_output=True).stdout
            with zipfile.ZipFile(io.BytesIO(raw)) as z:
                rec = json.loads(z.read(DUE_ARTIFACT + ".json"))
        except (subprocess.CalledProcessError, KeyError, ValueError, zipfile.BadZipFile):
            continue
        if isinstance(rec, dict) and rec.get("commit") == r.get("head_sha"):
            return rec
    return None


def _released_in(repo, commit, since):
    """A release (published at or after `since`) whose tag holds `commit`, or None."""
    for r in _api_json("repos/%s/releases?per_page=30" % repo) or []:
        t, when = r.get("tag_name"), _when(r.get("published_at"))
        if r.get("draft") or not is_release(t) or not when or when < since:
            continue
        c = _api_json("repos/%s/compare/%s...%s" % (repo, commit, t)) or {}
        if c.get("status") in ("ahead", "identical"):
            return t
    return None


# The workflows a release runs in: auto-release.yml itself, and deploy.yml,
# which calls it after each deploy of main.
RELEASE_PATHS = (".github/workflows/auto-release.yml", ".github/workflows/deploy.yml")


def _busy(repo):
    """A run of auto-release.yml, or of deploy.yml (which releases after its
    deploy), is queued or running (or can't be told)."""
    for wf in ("auto-release.yml", "deploy.yml"):
        found = _api_json("repos/%s/actions/workflows/%s/runs?branch=main&per_page=20" % (repo, wf))
        if found is None:
            return True
        if any(r.get("status") != "completed" for r in found.get("workflow_runs") or []):
            return True
    return False


def _published(repo):
    """When each published release (beta or stable) was published; [] when unreadable."""
    try:
        rows = json.loads(_run("gh", "api", "repos/%s/releases?per_page=30" % repo))
    except (subprocess.CalledProcessError, ValueError):
        return []
    return [_when(r.get("published_at")) for r in rows
            if not r.get("draft") and is_release(r.get("tag_name"))]


def _release(repo, tag):
    try:
        return json.loads(_run("gh", "api", "repos/%s/releases/tags/%s" % (repo, tag)))
    except (subprocess.CalledProcessError, ValueError):
        return None


def git_promote(repo, version=None, evidence=None):
    tags = [t for t in _run("git", "tag", "-l", "v*").split() if t]
    main = _main_ref("HEAD")
    betas = []
    for t in tags:
        if not parse_beta(t) or not _is_ancestor(t, main):
            continue
        commit = _run("git", "rev-parse", t + "^{commit}").strip()
        text = _run("git", "cat-file", "-p", "refs/tags/" + t) if _run("git", "cat-file", "-t", "refs/tags/" + t).strip() == "tag" else ""
        r = _release(repo, t) or {}
        betas.append({"tag": t, "commit": commit, "published_at": _when(r.get("published_at")), "draft": bool(r.get("draft", True)),
                      "attested": STABLE_BEGIN in text.split("\n") and STABLE_END in text.split("\n")})
    stable_on_main = [t for t in tags if parse(t) and _is_ancestor(t, main)]
    r = plan_promote(betas, tags, stable_on_main, _blockers(repo), evidence, version)
    if not r["skip"]:
        # The notes: everything since the stable release before it on that commit's history.
        prior = sorted((t for t in stable_on_main if _is_ancestor(t, r["commit"])), key=parse)
        r["previous"] = prior[-1] if prior else None
        r["prs"] = _prs_between(repo, r["previous"], r["commit"])
    return r


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("follow-up")
    f.add_argument("--repo", required=True)
    f.add_argument("--record", help="the skip record (JSON); default: the newest %s artifact" % DUE_ARTIFACT)
    f.add_argument("--wait-minutes", type=float, default=0,
                   help="a waiter: how long it waits before a new one carries on, counted from --since")
    f.add_argument("--since", type=_when, default=None,
                   help="when the waiter's run was started: the time GitHub held it already counts")
    f.add_argument("--github-output")
    p = sub.add_parser("plan")
    p.add_argument("--repo", required=True)
    p.add_argument("--mode", choices=("stable", "beta", "promote"), default="stable")
    p.add_argument("--commit", help="the deployed commit (stable, beta)")
    p.add_argument("--version", help="promote: a beta tag, or the stable version it would become")
    p.add_argument("--evidence", help="promote: the installs' release reports (a DynamoDB Query's JSON)")
    p.add_argument("--min-gap-hours", type=float, default=0,
                   help="beta: skip while the newest published release is younger than this")
    p.add_argument("--due-file", help="beta: where a skip for the gap writes its record, for the follow-up")
    p.add_argument("--notes-dir", required=True)
    p.add_argument("--github-output")
    a = ap.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9._-]+", a.repo):
        raise SystemExit("--repo must be OWNER/NAME")
    if a.cmd == "follow-up":
        return main_follow_up(a)
    if a.commit and not re.fullmatch(r"[0-9a-f]{40}", a.commit):
        raise SystemExit("--commit must be a full commit SHA")
    if a.mode in ("stable", "beta") and not a.commit:
        raise SystemExit("--commit is needed for %s" % a.mode)
    if a.version and not (parse(a.version) or parse_beta(a.version)):
        raise SystemExit("--version must be vX.Y.Z or vX.Y.Z-beta.YYYYMMDD")
    os.makedirs(a.notes_dir, exist_ok=True)
    now = datetime.now(timezone.utc)
    out, lines, failed, due = [], [], False, None

    def keep(kind, channel, r, tag, commit):
        with open(os.path.join(a.notes_dir, tag + ".md"), "w", encoding="utf-8") as f:
            if r.get("proof"):
                f.write(evidence_notes(r["beta"], r["proof"]))
            f.write(notes(a.repo, tag, r.get("previous"), r.get("prs") or []))
        out.append({"kind": kind, "channel": channel, "tag": tag, "commit": commit, "previous": r.get("previous") or "",
                    "stable_tag": r.get("stable_tag") if kind == "beta" else "", "beta": r.get("beta") or ""})

    if a.mode == "promote":
        r = git_promote(a.repo, a.version, read_evidence(a.evidence))
        lines.append("promote: " + r["reason"])
        failed = failed or bool(r.get("error"))
        if not r["skip"]:
            assert STABLE.match(r["tag"]) and BETA.match(r["beta"])
            keep("promote", "stable", r, r["tag"], r["commit"])
    else:
        channel = a.mode
        r = git_plan(a.repo, a.commit, channel, now.strftime("%Y%m%d"))
        if not r["skip"] and channel == "beta":
            published = _published(a.repo)
            wait = too_soon(published, now, a.min_gap_hours)
            if wait:
                r = {"skip": True, "reason": "%s would be cut, but %s" % (r["tag"], wait)}
                due = skip_record(a.commit, published, now, a.min_gap_hours)
                if a.due_file:
                    os.makedirs(os.path.dirname(os.path.abspath(a.due_file)), exist_ok=True)
                    with open(a.due_file, "w", encoding="utf-8") as f:
                        json.dump(due, f)
        lines.append("%s: %s" % (channel, r["reason"]))
        if not r["skip"]:
            assert (STABLE if channel == "stable" else BETA).match(r["tag"])
            keep(channel, channel, r, r["tag"], a.commit)
    summary = "; ".join(lines)
    print(json.dumps({"releases": out, "summary": summary}, indent=1))
    if a.github_output:
        with open(a.github_output, "a", encoding="utf-8") as f:
            f.write("releases=%s\n" % json.dumps(out, separators=(",", ":")))
            f.write("count=%d\n" % len(out))
            f.write("summary=%s\n" % " ".join(summary.split()))
            if due:
                f.write("due=%s\n" % due["due"])
                f.write("due_record=%s\n" % json.dumps(due, separators=(",", ":")))
    if failed:
        print("::error::" + summary, file=sys.stderr)
        return 1
    return 0


def main_follow_up(a):
    now = datetime.now(timezone.utc)
    if a.record:
        try:
            with open(a.record, encoding="utf-8") as f:
                record = json.load(f)
        except (OSError, ValueError):
            record = None
    else:
        record = _due_record(a.repo)
    released = lambda c, since: _released_in(a.repo, c, since)  # noqa: E731
    busy = lambda: _busy(a.repo)  # noqa: E731
    if a.wait_minutes > 0:
        held = (now - a.since).total_seconds() / 60 if a.since else 0

        def sleep(s):
            print("follow-up: checking again in %d second(s)" % s, flush=True)
            time.sleep(s)
        r = wait_for_due(record, released, busy, lambda: datetime.now(timezone.utc), sleep,
                         max(0, a.wait_minutes - max(0, held)))
    else:
        r = follow_up(record, now, released, busy)
    print("follow-up: " + r["reason"])
    if a.github_output:
        with open(a.github_output, "a", encoding="utf-8") as f:
            f.write("due=%s\n" % ("true" if r["due"] else "false"))
            f.write("again=%s\n" % ("true" if r.get("again") else "false"))
            f.write("reason=%s\n" % " ".join(r["reason"].split()))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
