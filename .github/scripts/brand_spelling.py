"""Brand spelling check: the product is written "CoderHelm" wherever people or a model read it.

Fails (exit 1) on "Coderhelm" or "Coder Helm" as a word in:

- Rust string literals and comments (code itself is skipped: a type, an
  enum variant or a module keeps its name);
- Python string literals and comments (read with the tokenize module);
- every other text file in full (docs, templates, CloudFormation, the
  infra and launcher code, config).

What stays as it is, because something matches on it or it names a thing
rather than the product:

- identifiers, which the word boundary already skips (CoderhelmConfig,
  CoderhelmReadOnly, Custom::CoderhelmReport) and type paths in comments
  (Transport::Coderhelm);
- ALLOW below: the role tag key other code reads, User-Agent values the
  services on the other side may filter on, GitHub's bot login, and the
  Jira app's name as Atlassian lists it;
- a line marked with PRAGMA: a value already stored or written where a
  reader matches it (an audit actor, a step name in a team's workflow),
  or a test input such as a look-alike name the mail check refuses;
- SKIP_PATHS below: vendored code, and the Jira app itself.

    python3 .github/scripts/brand_spelling.py            # the whole repository
    python3 .github/scripts/brand_spelling.py FILE...    # just these files
"""

import io
import re
import subprocess
import sys
import tokenize

# A word: not inside an identifier, though it may follow an escape such as
# \n in a string literal.
WRONG = re.compile(r"(?:(?<![A-Za-z0-9_])|(?<=\\[ntr]))(Coderhelm|Coder Helm)(?![A-Za-z0-9_])")

# A hit is allowed when one of these matches over it.
ALLOW = [
    # The IAM tag key roles carry; policies and checks match it.
    re.compile(r"Coderhelm:Role"),
    # User-Agent values: the services on the other side may filter on them.
    re.compile(r"(?i)user[-_ ]?agent[^\n]{0,40}?[\"']Coderhelm[^\"'\n]*[\"']"),
    # GitHub's login for the app's bot, as GitHub sends it.
    re.compile(r"Coderhelm\[bot\]"),
    # The Jira app's name as Atlassian lists it: the admin's click path and
    # the author name Jira sends. It changes only with a Forge release.
    re.compile(r"(?:Connected|Manage) apps(?:\*\*)?, (?:\*\*)?Coderhelm"),
    re.compile(r"\"displayName\": \"Coderhelm"),
    # A type path (Transport::Coderhelm, BilledTo::Coderhelm) in a comment.
    re.compile(r"[A-Z][A-Za-z0-9_]*::Coderhelm"),
]

# A line that ends with this comment, or follows a comment line holding it,
# keeps its spelling: a value already
# stored or written somewhere a reader matches it, or a test input. The
# comment says why.
PRAGMA = "brand-spelling: allow"

# Vendored code, and the Jira app (its name is the one its Atlassian
# listing shows, and changes only with a Forge release).
SKIP_PATHS = re.compile(r"^(vendor/|coderhelm-jira/|.*/node_modules/|.*package-lock\.json$)")

# This check names the spellings it looks for.
SKIP_FILES = {".github/scripts/brand_spelling.py"}

TEXT_EXT = re.compile(
    r"\.(rs|py|ts|tsx|js|mjs|cjs|jsx|md|ya?ml|json|html|sh|txt|toml|css|hbs|tmpl)$"
)


def rust_spans(src):
    """[(start, end)] of every string literal and comment in Rust source."""
    spans, i, n = [], 0, len(src)
    while i < n:
        c = src[i]
        if src.startswith("//", i):
            j = src.find("\n", i)
            j = n if j < 0 else j
            spans.append((i, j))
            i = j
        elif src.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if src.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif src.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            spans.append((i, j))
            i = j
        elif (m := re.compile(r'b?r(#*)"').match(src, i)) and (i == 0 or not (src[i - 1].isalnum() or src[i - 1] == "_")):
            close = '"' + m.group(1)
            j = src.find(close, m.end())
            j = n if j < 0 else j + len(close)
            spans.append((i, j))
            i = j
        elif c == '"':
            j = i + 1
            while j < n and src[j] != '"':
                j += 2 if src[j] == "\\" else 1
            spans.append((i, j + 1))
            i = j + 1
        elif c == "'":
            # A char literal ('a', '\n', '\u{1F600}'); otherwise a lifetime.
            if i + 1 < n and src[i + 1] == "\\":
                j = src.find("'", i + 2)
                i = n if j < 0 else j + 1
            elif i + 2 < n and src[i + 2] == "'":
                i += 3
            else:
                i += 1
        else:
            i += 1
    return spans


def python_spans(src):
    """[(start, end)] of every string literal and comment in Python source."""
    starts = [0]
    for line in src.splitlines(keepends=True):
        starts.append(starts[-1] + len(line))
    spans = []
    try:
        for tok in tokenize.generate_tokens(io.StringIO(src).readline):
            if tok.type in (tokenize.STRING, tokenize.COMMENT) or tok.type == getattr(tokenize, "FSTRING_MIDDLE", -1):
                (sr, sc), (er, ec) = tok.start, tok.end
                spans.append((starts[sr - 1] + sc, starts[er - 1] + ec))
    except (tokenize.TokenError, SyntaxError):
        return [(0, len(src))]
    return spans


def spans_for(path, src):
    if path.endswith(".rs"):
        return rust_spans(src)
    if path.endswith(".py"):
        return python_spans(src)
    return [(0, len(src))]


def allowed(src, start, end):
    line_start = src.rfind("\n", 0, start) + 1
    line_end = src.find("\n", end)
    above = src.rfind("\n", 0, max(0, line_start - 1)) + 1
    if PRAGMA in src[line_start:len(src) if line_end < 0 else line_end]:
        return True
    # Or a comment line of its own just above it.
    if line_start and src[above:line_start].lstrip().startswith(("//", "#")) and PRAGMA in src[above:line_start]:
        return True
    lo, hi = max(0, start - 100), min(len(src), end + 100)
    for rx in ALLOW:
        for m in rx.finditer(src, lo, hi):
            if m.start() <= start and end <= m.end():
                return True
    return False


def hits(path, src):
    """[(line, column, the wrong spelling)] in the text people or a model read."""
    out = []
    for s, e in spans_for(path, src):
        for m in WRONG.finditer(src, s, e):
            if allowed(src, m.start(), m.end()):
                continue
            line = src.count("\n", 0, m.start()) + 1
            col = m.start() - (src.rfind("\n", 0, m.start()) + 1) + 1
            out.append((line, col, m.group(1)))
    return out


def checked(path):
    return bool(TEXT_EXT.search(path)) and not SKIP_PATHS.match(path) and path not in SKIP_FILES


def tracked():
    out = subprocess.run(["git", "ls-files", "-z"], check=True, capture_output=True, text=True).stdout
    return [p for p in out.split("\0") if p]


def main(argv):
    paths = argv[1:] or tracked()
    failures = 0
    scanned = 0
    for path in paths:
        if not checked(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                src = f.read()
        except (OSError, UnicodeDecodeError):
            continue
        scanned += 1
        for line, col, word in hits(path, src):
            failures += 1
            print(f"::error file={path},line={line},col={col},title=Brand spelling::{path}:{line}:{col}: \"{word}\" is written CoderHelm")
    if failures:
        print(f"{failures} place(s) spell the product another way; it is CoderHelm (identifiers and the allowlist in this script are exempt)")
        return 1
    print(f"{scanned} files: the product is spelled CoderHelm everywhere it is read")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
