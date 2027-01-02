#!/usr/bin/env python3
"""Does this change touch what the UI proof's browser test covers?

CI's "UI proof in a real browser" job runs the whole proof on a made-up shop
(services/common/src/ui_proof/browser.rs). It starts on every pull request
and in the merge queue, and skips its steps when the answer is no. Anything
uncertain (no changed files: the diff did not work) answers true, so the test
runs rather than passes without running.

Usage: ui_proof_affected.py [FILE ...]   (no files: read names from stdin)
Prints "true" or "false".
"""

import sys

DIRS = (
    "services/common/src/ui_proof/",
    "services/worker/ui_proof/",
)

FILES = (
    # What makes a proof and what follows from it.
    "services/worker/src/passes/ui_proof.rs",
    "services/worker/src/passes/ui_proof_expo.rs",
    "services/worker/src/passes/pr_watch.rs",
    # What it runs with: the browser's version and install, the criteria, the
    # sandbox's network.
    "services/common/src/preview.rs",
    "services/common/src/e2e_proof.rs",
    "services/common/src/e2e/test_package.rs",
    "services/common/src/agent_policy/egress_proxy.py",
    "services/Cargo.lock",
    ".github/workflows/ci.yml",
    ".github/scripts/ui_proof_affected.py",
)


def affected(paths):
    paths = [p.strip() for p in paths if p.strip()]
    return not paths or any(p.startswith(DIRS) or p in FILES for p in paths)


if __name__ == "__main__":
    print("true" if affected(sys.argv[1:] or sys.stdin.read().splitlines()) else "false")
