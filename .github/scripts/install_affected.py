#!/usr/bin/env python3
"""Does this change touch what the runner install end-to-end test covers?

CI's "Runner install end to end" job pastes the install command into a new
terminal against a local gateway, on Linux and on macOS (ci.yml). It covers
the runner, the runner API types, the install script, the gateway's local
runs routes and the shared local runs code, built from the lockfile. Linux
runners are plentiful, so the Linux leg starts on every pull request and
skips its steps when the answer is no. The macOS leg waits for one of the
few macOS runners the organization gets, often 15 to 30 minutes, so it is
only started when the answer is yes.

Anything uncertain (no changed files: the diff did not work, or a push to
main) answers true, so the test runs rather than passes without running.

Usage: install_affected.py [FILE ...]   (no files: read names from stdin)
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

# The lockfile, and the files that decide how CI runs the test.
FILES = (
    "services/Cargo.lock",
    ".github/workflows/ci.yml",
    ".github/scripts/install_affected.py",
)


def affects_install(path):
    path = path.strip()
    return path.startswith(DIRS) or path in FILES


def install_affected(paths):
    paths = [p for p in paths if p.strip()]
    # No changed files means the diff did not work: run it.
    return not paths or any(affects_install(p) for p in paths)


def main(argv):
    paths = argv[1:] or sys.stdin.read().splitlines()
    print("true" if install_affected(paths) else "false")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
