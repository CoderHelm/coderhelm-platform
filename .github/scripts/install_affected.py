#!/usr/bin/env python3
"""Does this change touch what the runner install end-to-end test covers?

The test pastes the install command into a new terminal against a local
gateway. It covers the runner, the runner API types, the install script,
the gateway's local runs routes and the shared local runs code, built from
the lockfile. It runs in two places:

- linux  CI's "Runner install end to end (ubuntu-latest)" job (ci.yml).
         Linux machines are plentiful: the job starts on every pull
         request and skips its steps when the answer is no.
- macos  the "Runner install (macOS)" workflow (runner-install-mac.yml),
         outside CI. macOS machines are scarce (a job can wait 15 minutes
         or more for one), so that workflow is never part of CI's verdict
         or a required check: it starts its macOS job only when the answer
         is yes, and a red or missing run never holds a merge or a deploy.
         The runner release (runner-release.yml) runs the same test against
         the binaries it built before it publishes anything.

Each leg also runs when its own workflow file changes (--leg, default
linux). Anything uncertain (no changed files: the diff did not work)
answers true, so the test runs rather than passes without running.

Usage: install_affected.py [--leg linux|macos] [FILE ...]
       (no files: read names from stdin)
Prints "true" or "false".
"""

import sys

# Every file under these runs the install test.
DIRS = (
    "services/runner/",
    "services/runner-api/",
    "scripts/runner/",
    "services/gateway/src/routes/local_runs/",
    "services/common/src/local_runs/",
)

# The lockfile and this rule run both legs.
FILES = (
    "services/Cargo.lock",
    ".github/scripts/install_affected.py",
)

# The workflow that runs each leg.
WORKFLOWS = {
    "linux": ".github/workflows/ci.yml",
    "macos": ".github/workflows/runner-install-mac.yml",
}


def affects_install(path, leg="linux"):
    path = path.strip()
    return path.startswith(DIRS) or path in FILES or path == WORKFLOWS[leg]


def install_affected(paths, leg="linux"):
    paths = [p for p in paths if p.strip()]
    # No changed files means the diff did not work: run it.
    return not paths or any(affects_install(p, leg) for p in paths)


def main(argv):
    args = argv[1:]
    leg = "linux"
    if args[:1] == ["--leg"]:
        if len(args) < 2 or args[1] not in WORKFLOWS:
            print("usage: install_affected.py [--leg linux|macos] [FILE ...]", file=sys.stderr)
            return 2
        leg, args = args[1], args[2:]
    paths = args or sys.stdin.read().splitlines()
    print("true" if install_affected(paths, leg) else "false")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
