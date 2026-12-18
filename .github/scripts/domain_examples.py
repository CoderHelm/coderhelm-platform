"""Domain examples guard: examples come from a made-up world.

Test fixtures, incident cases, eval, replay and review cases, goldens, docs
examples and OpenAPI examples are written about a made-up shop (orders,
carts, catalog, invoices). A few generic business words (DOMAIN_WORDS) have
no place in that world; an example that needs one was taken from somewhere
real and is rewritten from scratch, not renamed.

What is read (scope()):

- docs/**/*.md and docs/api/openapi.json;
- every file in a tests, test, fixtures, testdata, golden, cases,
  incidents or *_cases directory, eval and case JSON, *.test.* and test_*.py files;
- every non-Rust file under services/*/src and services/worker/floorplan;
- in Rust source, the `#[cfg(test)] mod` (to the end of the file, as
  clippy's items_after_test_module keeps it) and OpenAPI `example` lines.

A word that is a real identifier or a plain English use in one place goes in
ALLOW with the path it belongs to; nothing else is allowed.

It prints the path, the line and the word, and fails (exit 1) on a hit in
an enforced path. Paths in WARN_ONLY print as warnings and do not fail.

    python3 .github/scripts/domain_examples.py            # the tracked tree
    python3 .github/scripts/domain_examples.py FILE...    # these files only
"""

import fnmatch
import re
import subprocess
import sys

# Generic domain words only: never a name of anyone.
DOMAIN_WORDS = [
    "membership",
    "member gift",
    "summer camp",
    "rink",
    "skating",
    "waiver",
    "drop-in",
    "coach",
    "venue",
    "class schedule",
    "half day",
    "full day",
    "image resizer",
    "crawler rule",
]

# Warning only until the incident case rewrites land; then empty this list
# to enforce there too.
WARN_ONLY = ["docs/incidents/*", "services/worker/src/passes/incidents/*"]

# (path glob, word): a real identifier or plain English use, with its reason.
ALLOW = [
    # A word-frequency list and the IANA TLD list, not examples.
    ("services/common/src/customer_guard/common_words.txt", "*"),
    ("services/common/src/mail/tlds.txt", "*"),
    # AWS's service authorization reference as published (action names such
    # as ListGroupMemberships), rewritten by scripts/aws_read_actions.py.
    ("services/common/src/aws_read_actions.json", "*"),
    # The public list of disposable email domains refused at sign-up.
    ("services/gateway/src/disposable_domains.txt", "*"),
    # Public advisory pages and AWS guidance, kept as published.
    ("services/common/src/runtime_vuln/testdata/*", "*"),
    ("services/common/src/infra_vuln/guidance/*", "drop-in"),
    # A team's membership of CoderHelm or a GitHub organization.
    ("services/common/src/customer_guard/*", "membership"),
    ("services/gateway/src/routes/auth.rs", "membership"),
    ("services/gateway/src/routes/oidc_signin.rs", "membership"),
    ("services/gateway/src/routes/open_signup.rs", "membership"),
    # Membership of a label in a list; a field name the redaction test hides.
    ("services/common/src/e2e/workflow_gate.rs", "membership"),
    ("services/common/src/live/redact.rs", "membership"),
    # The sign-up flow detector's pattern ("request membership").
    ("services/worker/floorplan/coderhelm/flows.mjs", "membership"),
    # "a drop-in upgrade": the phrase the behaviour check reads.
    ("services/common/src/upgrade_quality/*", "drop-in"),
]

TEST_DIRS = {"tests", "test", "fixtures", "testdata", "golden", "goldens", "cases", "incidents"}
SKIP_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".ico", ".woff", ".woff2", ".zip", ".gz", ".wasm", ".lock")


def _pattern(word):
    """A word with its plural, any of space, hyphen, underscore or nothing
    between its parts, any case, and a camelCase start counted as a start."""
    parts = [re.escape(p) for p in re.split(r"[\s-]+", word)]
    body = r"[\s_-]?".join(parts)
    start = r"(?:(?<![A-Za-z])|(?<=[a-z])(?=[A-Z]))"
    return re.compile(start + "(?i:" + body + r"(?:e?s|ing|ed)?)" + r"(?![a-z])")


PATTERNS = [(w, _pattern(w)) for w in DOMAIN_WORDS]


def _match(path, glob):
    return fnmatch.fnmatchcase(path, glob)


def scope(path):
    """'rust-tests', 'rust-examples', 'all' or None: which lines of path are read."""
    if path.endswith(SKIP_SUFFIXES) or path.startswith(".github/scripts/"):
        return None
    parts = path.split("/")
    name = parts[-1]
    if path.endswith(".rs"):
        if any(p in TEST_DIRS for p in parts[:-1]) or name in ("tests.rs", "test.rs") or name.endswith("_tests.rs"):
            return "all"
        if path.startswith("services/"):
            return "rust-tests"
        return None
    if path.startswith("docs/") and (path.endswith(".md") or path == "docs/api/openapi.json"):
        return "all"
    if any(p in TEST_DIRS or p.endswith("_cases") or p.endswith("_goldens") for p in parts[:-1]):
        return "all"
    if re.search(r"(eval|cases?)[^/]*\.json$", name) or ".test." in name or re.match(r"test_.*\.py$", name):
        return "all"
    if path.startswith("services/") and ("/src/" in path or path.startswith("services/worker/floorplan/")):
        return "all"
    return None


RE_TEST_MOD = re.compile(r"^\s*(pub(\([^)]*\))?\s+)?mod\s+\w+\s*[{;]")
RE_EXAMPLE = re.compile(r"\bexamples?\s*[=(]")


def lines_in_scope(path, text, how):
    """[(line number, text)] of the lines the guard reads."""
    lines = text.splitlines()
    if how == "all":
        return list(enumerate(lines, 1))
    out = []
    start = None
    for i, line in enumerate(lines):
        if line.strip() == "#[cfg(test)]":
            j = i + 1
            while j < len(lines) and lines[j].strip().startswith("#["):
                j += 1
            if j < len(lines) and RE_TEST_MOD.match(lines[j]):
                start = i
                break
    for i, line in enumerate(lines):
        if (start is not None and i >= start) or RE_EXAMPLE.search(line):
            out.append((i + 1, line))
    return out


def allowed(path, word):
    return any(_match(path, g) and w in ("*", word) for g, w in ALLOW)


def scan(path, numbered):
    """[(line number, word)] for every domain word on the given lines."""
    hits = []
    for n, line in numbered:
        for word, rx in PATTERNS:
            if rx.search(line) and not allowed(path, word):
                hits.append((n, word))
    return hits


def warn_only(path):
    return any(_match(path, g) for g in WARN_ONLY)


def check(paths, read):
    """(errors, warnings): the annotation lines for every hit."""
    errors, warnings = [], []
    for path in paths:
        how = scope(path)
        if how is None:
            continue
        text = read(path)
        if text is None:
            continue
        for n, word in scan(path, lines_in_scope(path, text, how)):
            if warn_only(path):
                warnings.append(f"::warning file={path},line={n},title=Domain examples::{path}:{n}: '{word}'")
            else:
                errors.append(f"::error file={path},line={n},title=Domain examples::{path}:{n}: '{word}'")
    return errors, warnings


def _read(path):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except (UnicodeDecodeError, FileNotFoundError, IsADirectoryError):
        return None


def main(argv):
    paths = argv[1:] or subprocess.run(
        ["git", "ls-files"], check=True, capture_output=True, text=True
    ).stdout.split()
    errors, warnings = check(paths, _read)
    for line in warnings + errors:
        print(line)
    if errors:
        print(
            f"{len(errors)} example line(s) use a domain word: rewrite the example in the made-up shop "
            "(orders, carts, catalog, invoices), or add a real identifier to ALLOW with its reason"
        )
        return 1
    print(f"No domain words in examples ({len(warnings)} warning(s) in warn-only paths)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
