"""Keeps only the newest rustc incremental session of each crate.

The macOS runner install end-to-end job (ci.yml, install-e2e) caches
`services/target/debug/incremental` between runs. rustc starts every
compilation in a new session directory next to the one it restored and
removes the old one only at its next compilation, so a directory saved right
after a build holds every crate twice. This drops all but the newest finished
session of each crate before the cache is saved; the dropped ones are never
read again. With --since <file>, a crate whose newest session is older than
that file is dropped too: the build did not use it (a crate's directory
name changes with its dependencies, so old ones would pile up).

Layout (rustc's, one directory per crate):

    incremental/<crate>-<hash>/s-<time>-<id>-<svh>/   a finished session
    incremental/<crate>-<hash>/s-<time>-<id>-working/ one still being written
    incremental/<crate>-<hash>/s-<time>-<id>.lock     its lock file

Usage: incremental_sessions.py [--since <file>] <incremental dir>
Prints what it kept. A directory that does not exist is fine (nothing built).
"""

import pathlib
import shutil
import sys


def _lock_stem(session):
    # s-<time>-<id>-<svh or "working"> -> s-<time>-<id>
    return session.name.rsplit("-", 1)[0]


def prune(incremental, since=None):
    """Removes older sessions in place; returns the kept session paths.

    since: a time (seconds); crates with no finished session at or after it
    are removed whole."""
    root = pathlib.Path(incremental)
    if not root.is_dir():
        return []
    kept = []
    for crate in sorted(p for p in root.iterdir() if p.is_dir()):
        sessions = [p for p in crate.iterdir() if p.is_dir() and p.name.startswith("s-")]
        finished = [p for p in sessions if not p.name.endswith("-working")]
        newest = max(finished, key=lambda p: (p.stat().st_mtime, p.name), default=None)
        if newest is not None and since is not None and newest.stat().st_mtime < since:
            newest = None
        for p in sessions:
            if p != newest:
                shutil.rmtree(p)
        keep_lock = _lock_stem(newest) + ".lock" if newest else None
        for p in crate.iterdir():
            if p.is_file() and p.name.endswith(".lock") and p.name != keep_lock:
                p.unlink()
        if newest is None:
            shutil.rmtree(crate)
        else:
            kept.append(newest)
    return kept


def _size(path):
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def main(argv):
    args = argv[1:]
    since = None
    if args[:1] == ["--since"]:
        if len(args) != 3:
            args = []
        else:
            since = pathlib.Path(args[1]).stat().st_mtime
            args = args[2:]
    if len(args) != 1:
        print("usage: incremental_sessions.py [--since <file>] <incremental dir>", file=sys.stderr)
        return 2
    kept = prune(args[0], since)
    for p in kept:
        print(f"kept {p.parent.name}/{p.name} ({_size(p) // (1 << 20)} MB)")
    print(f"{len(kept)} crates, {sum(_size(p) for p in kept) // (1 << 20)} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
