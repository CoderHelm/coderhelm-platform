"""Secret and billing leak check: no tracked file holds a Stripe key, a
webhook signing secret, a Stripe object id, or the name of a real customer.

Both CoderHelm repositories are public. Fails (exit 1) on:

- a webhook signing secret: `whsec_` and 16 or more base64 characters (it
  trips GitHub's secret scanning as a leaked secret, though it was made up);
- a Stripe key: `sk_`, `rk_` or `pk_`, then `live_` or `test_`, then 10 or
  more letters and digits;
- a client secret: `_secret_` and 10 or more letters and digits (a payment
  or setup intent's `..._secret_...`);
- a connected account id: `acct_` and 16 letters and digits;
- a Stripe object id (`cus_`, `sub_`, `in_`, `price_`, `pm_`, `evt_`,
  `clock_` and the rest of ID_PREFIXES) with 14 or more letters and digits
  after it, but only when that tail holds a digit, an upper-case and a
  lower-case letter (Stripe's ids do; `sub_command_handler` does not);
- a word run (1 to 4 words, lower-cased) whose SHA-256 is in the
  `BILLING_DENYLIST_SHA256` environment variable (an Actions secret: real
  team, customer and company names, as hashes, one per line). The list is
  never in the repository, hashed or not: a well-known name can be found
  from its hash by trying candidates. Without the variable this rule is
  skipped; the Customer details guard still checks names from CoderHelm's
  own records.

A match holding `_TEST_` is a placeholder and passes (`cus_TEST_ACME`,
`whsec_TEST_ONLY_NOT_A_SECRET`). Write examples that way, as
`whsec_example_...`, or build a test value at run time from its parts.

It prints the file, the line and the kind, never the value.

    python3 .github/scripts/secret_literals.py [FILE ...]   # default: git ls-files
    python3 .github/scripts/secret_literals.py --diff BASE  # lines added since BASE
    python3 .github/scripts/secret_literals.py --hash < names.txt  # a hash per name, for the secret
"""

import hashlib
import os
import re
import subprocess
import sys

ID_PREFIXES = (
    "prod|price|cus|sub|in|pm|ch|pi|seti|evt|clock|dp|du|cn|txr|card|src|bpc|ipi|rk"
)

RULES = [
    ("webhook signing secret", re.compile(r"whsec_[A-Za-z0-9+/=]{16,}")),
    ("Stripe key", re.compile(r"\b(?:sk|rk|pk)_(?:live|test)_[A-Za-z0-9]{10,}")),
    ("client secret", re.compile(r"_secret_[A-Za-z0-9]{10,}")),
    ("Stripe account id", re.compile(r"\bacct_[A-Za-z0-9]{16}(?![A-Za-z0-9])")),
]

STRIPE_ID = re.compile(r"\b(?:" + ID_PREFIXES + r")_([A-Za-z0-9]{14,})\b")

DENYLIST_ENV = "BILLING_DENYLIST_SHA256"
WORD = re.compile(r"[a-z0-9]+")
MAX_WORDS = 4


def _placeholder(line, start, end):
    """The match, widened to its whole token, is a `_TEST_` placeholder."""
    while start > 0 and (line[start - 1].isalnum() or line[start - 1] == "_"):
        start -= 1
    while end < len(line) and (line[end].isalnum() or line[end] in "_+/="):
        end += 1
    return "_TEST_" in line[start:end]


def _stripe_shaped(tail):
    return (
        any(c.isdigit() for c in tail)
        and any(c.isupper() for c in tail)
        and any(c.islower() for c in tail)
    )


def line_hits(line):
    """The kinds of leak on one line (empty: clean)."""
    kinds = []
    for kind, rx in RULES:
        if any(not _placeholder(line, m.start(), m.end()) for m in rx.finditer(line)):
            kinds.append(kind)
    for m in STRIPE_ID.finditer(line):
        if _stripe_shaped(m.group(1)) and not _placeholder(line, m.start(), m.end()):
            kinds.append("Stripe object id")
            break
    return kinds


def hits(text):
    """Line numbers holding a leak (the regex rules only)."""
    return [i for i, line in enumerate(text.split("\n"), 1) if line_hits(line)]


def name_hash(name):
    """The denylist's hash of a name: its words lower-cased, one space apart."""
    return hashlib.sha256(" ".join(WORD.findall(name.lower())).encode()).hexdigest()


def load_denylist(raw):
    """The hashes in `raw` (one per line or comma; `#` lines are comments)."""
    out = set()
    for part in re.split(r"[\n,]", raw or ""):
        h = part.strip().lower()
        if not h or h.startswith("#"):
            continue
        if not re.fullmatch(r"[0-9a-f]{64}", h):
            # Never echo the value: it may be a name pasted by mistake.
            raise ValueError(f"{DENYLIST_ENV}: an entry that is not a SHA-256 hash")
        out.add(h)
    return out


def denied(line, denylist):
    """Whether any run of 1 to MAX_WORDS words on the line is denylisted."""
    if not denylist:
        return False
    words = WORD.findall(line.lower())
    for i in range(len(words)):
        for n in range(1, MAX_WORDS + 1):
            if i + n > len(words):
                break
            h = hashlib.sha256(" ".join(words[i : i + n]).encode()).hexdigest()
            if h in denylist:
                return True
    return False


def scan_lines(path, numbered_lines, denylist, out):
    """Appends `path:line: kind` for each leak; returns the count."""
    bad = 0
    for n, line in numbered_lines:
        kinds = line_hits(line)
        if denied(line, denylist):
            kinds.append("a name on the billing denylist")
        for kind in kinds:
            out.append(f"{path}:{n}: {kind}; write a _TEST_ placeholder or invented name")
            bad += 1
    return bad


def _read(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return fh.read()
    except (UnicodeDecodeError, IsADirectoryError, FileNotFoundError):
        return None


def added_lines(base):
    """{path: [(line number, text)]} of lines added since `base`."""
    diff = subprocess.run(
        ["git", "diff", "--unified=0", "--no-color", "--no-ext-diff", f"{base}...HEAD"],
        capture_output=True,
        text=True,
        check=True,
        errors="replace",
    ).stdout
    files = {}
    path = None
    n = 0
    for line in diff.split("\n"):
        if line.startswith("+++ "):
            path = line[6:] if line.startswith("+++ b/") else None
        elif line.startswith("@@"):
            m = re.search(r"\+(\d+)", line)
            n = int(m.group(1)) if m else 0
        elif path and line.startswith("+"):
            files.setdefault(path, []).append((n, line[1:]))
            n += 1
    return files


def main(argv):
    args = argv[1:]
    if args[:1] == ["--hash"]:
        for name in sys.stdin.read().split("\n"):
            if name.strip():
                print(name_hash(name))
        return 0
    denylist = load_denylist(os.environ.get(DENYLIST_ENV, ""))
    out = []
    bad = 0
    if args[:1] == ["--diff"]:
        if len(args) != 2:
            print("usage: secret_literals.py --diff BASE", file=sys.stderr)
            return 2
        for path, lines in sorted(added_lines(args[1]).items()):
            bad += scan_lines(path, lines, denylist, out)
    else:
        files = args or subprocess.run(
            ["git", "ls-files", "-z"], capture_output=True, text=True, check=True
        ).stdout.split("\0")
        for f in files:
            if not f:
                continue
            text = _read(f)
            if text is None:
                continue
            bad += scan_lines(f, enumerate(text.split("\n"), 1), denylist, out)
    for o in out:
        print(o)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
