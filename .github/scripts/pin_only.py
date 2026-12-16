#!/usr/bin/env python3
"""Does this change touch nothing but the dashboard pin?

The dashboard pin pull request moves one value, dashboardRef in
selfhost/versions.json (scripts/bump-dashboard.sh). Nothing CI builds or
tests reads that file except "The dashboard is pinned by commit" step of
the Workflow security job (scripts/check-dashboard-ref.mjs), which runs on
every pull request. So when it is the only changed file, CI's build and
test jobs report skipped instead of waiting for runners (ci.yml, job
"Changed files").

Anything uncertain (no changed files, any other path) answers false, so CI
runs in full rather than passes without running.

Usage: pin_only.py [FILE ...]   (no files: read names from stdin)
Prints "true" or "false".
"""

import sys

PIN = "selfhost/versions.json"


def pin_only(paths):
    paths = [p.strip() for p in paths if p.strip()]
    return bool(paths) and all(p == PIN for p in paths)


def main(argv):
    paths = argv[1:] or sys.stdin.read().splitlines()
    print("true" if pin_only(paths) else "false")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
