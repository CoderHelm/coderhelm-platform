#!/usr/bin/env python3
"""Does this change touch nothing but the dashboard pin?

The dashboard pin pull request moves one value, dashboardRef in
selfhost/versions.json (scripts/bump-dashboard.sh). Nothing CI builds or
tests reads that file except "The dashboard is pinned by commit" step of
the Workflow security job (scripts/check-dashboard-ref.mjs), which runs on
every run. So when it is the only changed file, CI's build and test jobs
report skipped instead of waiting for runners (ci.yml, job "Changed files").

A pull request: its merge commit against the base it merged onto.

A push to main (--push): the pushed commit against its first parent, and
that parent's own CI push run on main succeeded (.github/scripts/main_ci.py,
the same verdict the deploy and the releases read). Everything CI builds
and tests is then the parent's, which already passed. The push must also be
that one commit (the push's "before" is the parent): a push of several
commits, or a parent whose CI failed, is still running, never ran or cannot
be read, runs everything.

Anything uncertain (no changed files, any other path, any error) answers
false, so CI runs in full rather than passes without running.

Usage:
    pin_only.py [FILE ...]               (no files: read names from stdin)
    pin_only.py --push PARENT BEFORE     (names from stdin; needs
                                          GITHUB_REPOSITORY and a token)
Prints "true" or "false".
"""

import os
import sys

PIN = "selfhost/versions.json"


def pin_only(paths):
    paths = [p.strip() for p in paths if p.strip()]
    return bool(paths) and all(p == PIN for p in paths)


def push_pin_only(paths, parent, before, ci_verdict):
    """A push to main that only moves the pin onto a commit CI passed.

    ci_verdict(sha) answers 'green', 'red' or 'pending' (main_ci.run); only
    'green' counts, and anything it raises answers false.
    """
    parent = (parent or "").strip()
    before = (before or "").strip()
    if len(parent) != 40 or before != parent:
        return False
    if not pin_only(paths):
        return False
    try:
        return ci_verdict(parent) == "green"
    except Exception as e:
        print(f"could not read CI on {parent}: {e}", file=sys.stderr)
        return False


def _main_ci_verdict(sha):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import main_ci

    return main_ci.run(os.environ["GITHUB_REPOSITORY"], sha, wait=0)


def main(argv):
    args = argv[1:]
    if args[:1] == ["--push"]:
        try:
            parent, before = args[1], args[2]
            paths = sys.stdin.read().splitlines()
            ok = push_pin_only(paths, parent, before, _main_ci_verdict)
        except Exception as e:
            print(f"pin_only --push: {e}", file=sys.stderr)
            ok = False
        print("true" if ok else "false")
        return 0
    paths = args or sys.stdin.read().splitlines()
    print("true" if pin_only(paths) else "false")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
