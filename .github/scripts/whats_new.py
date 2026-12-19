"""whats-new.json for a self-host release: the product's release notes.

    python3 .github/scripts/whats_new.py <dashboard checkout> > dist/whats-new.json

The release build runs this on the dashboard commit the release ships
(selfhost/versions.json, dashboardRef). It reads every note in
docs/content/release-notes.d (one file per note, front matter then the note;
see the README there) and writes, newest first:

    {"schema": 1, "dashboardCommit": "<sha or empty>",
     "notes": [{"id", "date", "title", "short", "area", "summary", "link"}]}

An install's "What's new" email is written from it
(services/common/src/mail/whats_new.rs): `short` names a change in the
subject, `area` groups it, `summary` is its one sentence, `link` the app
page (`/voyages/`) or docs page it points to. A note without `summary` gets
the first sentence of its text; `email: no` leaves a note out (a docs
picture or a fix nobody acts on). Exits 3 with nothing written when the
commit has no notes folder: the release then has no notes, and installs
skip it rather than print anything else.
"""

import json
import os
import re
import subprocess
import sys

NOTES_DIR = os.path.join("docs", "content", "release-notes.d")
# The newest this many notes: months of releases, a small file.
KEEP = 300
FIELDS = ("date", "title", "short", "area", "summary", "link", "email")
ID_RE = re.compile(r"^\d{4}-\d{2}-\d{2}-[a-z0-9-]+$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DOCS = "https://docs.coderhelm.com/"
LINK_RE = re.compile(r"^[A-Za-z0-9/_.#?=-]*$")


def front_matter(text):
    """(fields, body) of one note file; fields only the ones known."""
    if not text.startswith("---\n"):
        return {}, text
    end = text.find("\n---", 4)
    if end < 0:
        return {}, text
    fields = {}
    for line in text[4:end].splitlines():
        key, sep, value = line.partition(":")
        key = key.strip()
        if sep and key in FIELDS:
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            fields[key] = value
    return fields, text[end + 4:].lstrip("\n")


def plain(md):
    """Markdown as plain words: no links, code marks or emphasis."""
    s = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", md)
    s = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", s)
    s = s.replace("`", "").replace("**", "").replace("__", "")
    s = re.sub(r"(?<!\w)\*(\S[^*]*)\*", r"\1", s)
    return " ".join(s.split())


def cut(text, limit):
    """At most `limit` characters, on a whole word."""
    text = text.strip()
    if len(text) <= limit:
        return text
    head = text[: limit - 1].rsplit(" ", 1)[0].rstrip(",;:")
    return head + "…"


def first_sentence(body):
    """The first sentence of a note's text, past a bold lead-in
    ("**Faster reviews.** Reviews now ...") when one is there."""
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        line = re.sub(r"^[-*+]\s+", "", line)
        # A lead-in is bold words ending a sentence: "**Faster reviews.**".
        lead = re.match(r"^\*\*[^*]+?[.!?:]\*\*\s*(.*)$", line)
        if lead and lead.group(1).strip():
            line = lead.group(1)
        text = plain(line)
        m = re.match(r"^(.+?[.!?])(\s+[A-Z(]|$)", text)
        return cut(m.group(1) if m else text, 240)
    return ""


def link_of(raw):
    """An app page (`/voyages/`) or a docs page; anything else, none."""
    raw = (raw or "").strip()
    if raw.startswith("/") and not raw.startswith("//") and LINK_RE.match(raw):
        return raw
    if raw.startswith(DOCS) and LINK_RE.match(raw[len(DOCS):]):
        return raw
    return ""


def read_note(name, text):
    """One note as the email reads it, or None (no title or date, or
    `email: no`)."""
    fields, body = front_matter(text)
    note_id = name[:-3]
    if not ID_RE.match(note_id) or not DATE_RE.match(fields.get("date", "")):
        return None
    if fields.get("email", "").lower() in ("no", "false", "off"):
        return None
    title = plain(fields.get("title", ""))
    if not title:
        return None
    return {
        "id": note_id,
        "date": fields["date"],
        "title": cut(title, 200),
        "short": cut(plain(fields.get("short", "")), 60),
        "area": cut(plain(fields.get("area", "")), 40),
        "summary": cut(plain(fields.get("summary", "")), 240) or first_sentence(body),
        "link": link_of(fields.get("link")),
    }


def notes_in(root):
    folder = os.path.join(root, NOTES_DIR)
    if not os.path.isdir(folder):
        return None
    out = []
    for name in sorted(os.listdir(folder)):
        if not name.endswith(".md") or name.lower() == "readme.md":
            continue
        with open(os.path.join(folder, name), encoding="utf-8") as f:
            n = read_note(name, f.read())
        if n:
            out.append(n)
    out.sort(key=lambda n: (n["date"], n["id"]), reverse=True)
    return out[:KEEP]


def commit_of(root):
    try:
        return subprocess.run(["git", "-C", root, "rev-parse", "HEAD"], capture_output=True, text=True,
                              check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def main(argv):
    if len(argv) != 2:
        print(__doc__.strip().splitlines()[2].strip(), file=sys.stderr)
        return 2
    notes = notes_in(argv[1])
    if notes is None:
        print(f"no {NOTES_DIR} in {argv[1]}: this release ships no notes", file=sys.stderr)
        return 3
    json.dump({"schema": 1, "dashboardCommit": commit_of(argv[1]), "notes": notes}, sys.stdout,
              ensure_ascii=False, indent=1)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
