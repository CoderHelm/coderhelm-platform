"""Secret-looking literals guard: no tracked file holds a value a secret
scanner reads as a live webhook signing secret.

A webhook signing secret is `whsec_` and base64 (Stripe's and Standard
Webhooks' format, and CoderHelm's). Written whole in a test, a fixture or a
docs example it trips GitHub's secret scanning as a leaked secret, though it
was made up. Fails (exit 1) on `whsec_` followed by 16 or more base64
characters in any tracked file. Write examples as `whsec_example_...` (the
underscores keep any run short), or build a test key at run time from its
parts (`format!("{SECRET_PREFIX}{KEY}")`).

It prints the file and line, never the value.

    python3 .github/scripts/secret_literals.py [FILE ...]   # default: git ls-files
"""

import re
import subprocess
import sys

SECRET = re.compile(r"whsec_[A-Za-z0-9+/]{16,}")


def hits(text):
    """Line numbers holding a realistic-looking signing secret."""
    return [i for i, line in enumerate(text.split("\n"), 1) if SECRET.search(line)]


def main(argv):
    files = argv[1:] or subprocess.run(
        ["git", "ls-files", "-z"], capture_output=True, text=True, check=True
    ).stdout.split("\0")
    bad = 0
    for f in files:
        if not f:
            continue
        try:
            with open(f, encoding="utf-8") as fh:
                text = fh.read()
        except (UnicodeDecodeError, IsADirectoryError, FileNotFoundError):
            continue
        for line in hits(text):
            print(f"{f}:{line}: a whsec_ value that reads as a live signing secret; "
                  "write it as whsec_example_... or build it at test time")
            bad += 1
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
