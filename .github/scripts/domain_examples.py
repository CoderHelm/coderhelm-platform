"""Domain examples guard: examples come from a made-up world.

Test fixtures, incident cases, eval, replay and review cases, goldens, docs
examples and OpenAPI examples are written about a made-up shop (orders,
carts, catalog, invoices). A few generic business words have no place in
that world; an example that needs one was taken from somewhere real and is
rewritten from scratch, not renamed.

The words are kept only as salted SHA-256 hashes (WORD_HASHES, SALT), so the
list itself says nothing. A word's key is its letters, lowercased, with no
spaces, hyphens or underscores. The check splits each line into words
(camelCase parts count as words), joins one to MAX_PARTS neighbouring words
that are separated by at most one space, hyphen or underscore, drops a
plural or -ing/-ed ending, and compares the hash of each key with the list.

What is read (scope()):

- docs/**/*.md and docs/api/openapi.json;
- every file in a tests, test, fixtures, testdata, golden, cases,
  incidents or *_cases directory, eval and case JSON, *.test.* and test_*.py files;
- every non-Rust file under services/*/src and services/worker/floorplan;
- in Rust source, the `#[cfg(test)] mod` (to the end of the file, as
  clippy's items_after_test_module keeps it) and OpenAPI `example` lines.

A word that is a real identifier or a plain English use in one place goes in
ALLOW with the path it belongs to and the word's hash; nothing else is
allowed.

It prints the path, the line and the key it found, and fails (exit 1) on a
hit in an enforced path. Paths in WARN_ONLY print as warnings and do not fail.

    python3 .github/scripts/domain_examples.py            # the tracked tree
    python3 .github/scripts/domain_examples.py FILE...    # these files only
    python3 .github/scripts/domain_examples.py --hash WORD  # the hash to add for a new word
    python3 .github/scripts/domain_examples.py --words LIST FILE...  # plain words from LIST instead
"""

import fnmatch
import hashlib
import re
import subprocess
import sys

SALT = "1212c86edc6cc449db14a1203bd8c35d"

# Generic domain words only, never a name of anyone: sha256(SALT + key).
WORD_HASHES = frozenset({
    "0c851a7573b6e00c290b55e97920c5445534453acbfd6459359226d28d9ac127",
    "1bb548e3a86d56bdcc39d47474f1123e158904a95f88f0de13f6e4b22f8cfd83",
    "22b96859e895002d0f9a137095894ef93261df1c2b822066d4a05adc491f9401",
    "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988",
    "42f6a4843a82c4f7682fd1fbbdfcf58edb2979c477eede7b4128c09d899fe4a3",
    "55049da0c5b7bacd03bba0e86e6292281c9388b60799b4035abf7eaaf9ee521b",
    "9d0382bdc6d751e6fb92c3a5cd0fbdc4dd74184e8848911c1f57d1843b9d840d",
    "a39d0977d29df186a6050e916af02cc523582028ea8b73b0806be0660960cfd2",
    "b4e728dc27bee16c5182682b8949f7c3cc7038fb49ea0c89f45a3ec7cfa30bf5",
    "c44c76b4f02b1ac52cbf301af091251b0e3b68d975849c372f0ad69bd797b65a",
    "c9ff2dd2b6ba0bed226a3cc652d90f2f87929e99be4a37908b11dd459fecd579",
    "cab403894647601d96100a1ec316bd90cfb218d10626568136dc9bf5e42906d5",
    "ee2681a7f446c2a7a91c0696cfcd33c37b685a060243af9888cd1465e18a5781",
    "ee4f52196f096757b181bef475a2a17fc9b418c5a676146bf11e5d5706000907",
})

# The most words one listed key spans.
MAX_PARTS = 3

# Warning only until the incident case rewrites land; then empty this list
# to enforce there too.
WARN_ONLY = ["docs/incidents/*", "services/worker/src/passes/incidents/*"]

# (path glob, word hash or "*"): a real identifier or plain English use, with its reason.
ALLOW = [
    # A word-frequency list and the IANA TLD list, not examples.
    ("services/common/src/customer_guard/common_words.txt", "*"),
    ("services/common/src/mail/tlds.txt", "*"),
    # AWS's service authorization reference as published (its action names),
    # rewritten by scripts/aws_read_actions.py.
    ("services/common/src/aws_read_actions.json", "*"),
    # The public list of disposable email domains refused at sign-up.
    ("services/gateway/src/disposable_domains.txt", "*"),
    # Public advisory pages and AWS guidance, kept as published.
    ("services/common/src/runtime_vuln/testdata/*", "*"),
    ("services/common/src/infra_vuln/guidance/*", "22b96859e895002d0f9a137095894ef93261df1c2b822066d4a05adc491f9401"),
    # A team's place in CoderHelm or in a GitHub organization.
    ("services/common/src/customer_guard/*", "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988"),
    ("services/gateway/src/routes/auth.rs", "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988"),
    ("services/gateway/src/routes/oidc_signin.rs", "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988"),
    ("services/gateway/src/routes/open_signup.rs", "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988"),
    # A label's place in a list; a field name the redaction test hides.
    ("services/common/src/e2e/workflow_gate.rs", "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988"),
    ("services/common/src/live/redact.rs", "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988"),
    # The sign-up flow detector's pattern.
    ("services/worker/floorplan/coderhelm/flows.mjs", "411e108c20c27135050c155236d23620d5f56df22e3b0e29ac230280a5f1f988"),
    # An upgrade phrase the behaviour check reads.
    ("services/common/src/upgrade_quality/*", "22b96859e895002d0f9a137095894ef93261df1c2b822066d4a05adc491f9401"),
]

TEST_DIRS = {"tests", "test", "fixtures", "testdata", "golden", "goldens", "cases", "incidents"}
SKIP_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".ico", ".woff", ".woff2", ".zip", ".gz", ".wasm", ".lock")


def key(word):
    """A word's key: its letters, lowercased, with no separators."""
    return re.sub(r"[\s_-]", "", word.lower())


def digest(word, salt=None):
    return hashlib.sha256(((SALT if salt is None else salt) + key(word)).encode()).hexdigest()


# Words: an uppercase run not followed by lowercase, or an optional capital
# and lowercase letters (so camelCase parts are words).
RE_WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")
ENDINGS = ("", "s", "es", "ing", "ed")


def keys(line):
    """Every key the line could spell: one to MAX_PARTS neighbouring words
    (nothing or one space, hyphen or underscore between them), with and
    without a plural or -ing/-ed ending."""
    words = [(m.start(), m.end(), m.group().lower()) for m in RE_WORD.finditer(line)]
    out = []
    for i in range(len(words)):
        joined = ""
        for j in range(i, min(i + MAX_PARTS, len(words))):
            if j > i:
                gap = line[words[j - 1][1]:words[j][0]]
                if len(gap) > 1 or (gap and gap not in " _-\t"):
                    break
            joined += words[j][2]
            for end in ENDINGS:
                if joined.endswith(end) and len(joined) > len(end):
                    out.append(joined[: len(joined) - len(end)] if end else joined)
    return out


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


def allowed(path, word, salt=None):
    h = digest(word, salt)
    return any(_match(path, g) and w in ("*", h) for g, w in ALLOW)


def scan(path, numbered, hashes=None, salt=None):
    """[(line number, key)] for every listed word on the given lines."""
    hashes = WORD_HASHES if hashes is None else hashes
    hits = []
    for n, line in numbered:
        seen = set()
        for k in keys(line):
            if k not in seen and digest(k, salt) in hashes and not allowed(path, k, salt):
                seen.add(k)
                hits.append((n, k))
    return hits


def warn_only(path):
    return any(_match(path, g) for g in WARN_ONLY)


def check(paths, read, hashes=None, salt=None):
    """(errors, warnings): the annotation lines for every hit."""
    errors, warnings = [], []
    for path in paths:
        how = scope(path)
        if how is None:
            continue
        text = read(path)
        if text is None:
            continue
        for n, word in scan(path, lines_in_scope(path, text, how), hashes, salt):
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
    args = argv[1:]
    if args[:1] == ["--hash"]:
        for w in args[1:]:
            print(digest(w))
        return 0
    hashes = None
    if args[:1] == ["--words"]:
        with open(args[1], encoding="utf-8") as f:
            hashes = {digest(w) for w in f.read().splitlines() if w.strip()}
        args = args[2:]
    paths = args or subprocess.run(
        ["git", "ls-files"], check=True, capture_output=True, text=True
    ).stdout.split()
    errors, warnings = check(paths, _read, hashes)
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
