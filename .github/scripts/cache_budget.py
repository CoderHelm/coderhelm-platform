"""Keeps this repository's GitHub Actions caches inside their budget.

GitHub gives a repository 10 GB of caches and evicts the least recently used
entries past that, which is how a needed Rust cache used to disappear between
two runs. This:

- deletes superseded saves on main: entries of the same family (the key
  without its last hashes or run ids) where a newer one exists. A family
  keeps its newest entry; nothing else on main is touched;
- deletes retired caches on main: the keys jobs saved before they shared
  one (RETIRED); no job reads them any more;
- prints every entry by size and the total;
- warns, and fails the run, when the total is past the limit (9 GB by
  default), so the next eviction is seen before it happens.

Families (anything else is never deleted):

    v0-rust-<key>-<os>-<arch>-<env hash>-<lockfile hash>    rust-cache
    install-e2e-incremental-<os>-<arch>-<commit>            ci incremental state
    setup-zig-cache-v2-<...>--<run id>-<attempt>            setup-zig
    codeql-overlay-base-database-<...>-<commit>-<run>-<n>   CodeQL

Usage: cache_budget.py [--dry-run] [--limit-gb N]
Needs gh with a token that has actions: write (actions: read with --dry-run).
"""

import json
import os
import re
import subprocess
import sys

FAMILIES = [
    re.compile(r"^(v0-rust-.+)-[0-9a-f]{8}-[0-9a-f]{8}$"),
    re.compile(r"^(install-e2e-incremental-.+)-[0-9a-f]{40}$"),
    re.compile(r"^(setup-zig-cache-v2-.+)--\d+-\d+$"),
    re.compile(r"^(codeql-overlay-base-database-.+)-[0-9a-f]{40}-\d+-\d+$"),
]
# Keys no job saves or restores since the Rust jobs share rust-gateway and
# rust-worker (caches.yml, ci.yml) and clippy and the Lambdas have their own
# shared keys; deleted from main when found.
RETIRED = (
    "v0-rust-plan-",
    "v0-rust-replay-",
    "v0-rust-live-",
    "v0-rust-common-rust-test-",
    "v0-rust-common-integration-rust-test-",
    "v0-rust-gateway-rust-test-",
    "v0-rust-worker-rust-test-",
    "v0-rust-install-e2e-install-e2e-",
    "v0-rust-install-e2e-Linux-",
    "v0-rust-test-",
    "v0-rust-build-",
    "v0-rust-rust-lint-",
    "v0-rust-billing-stripe-",
)
MAIN = "refs/heads/main"
GB = 1000**3


def family(key):
    for rx in FAMILIES:
        m = rx.match(key)
        if m:
            return m.group(1)
    return None


def superseded(caches):
    """Entries on main with a newer entry of the same family on main."""
    newest = {}
    for c in caches:
        f = family(c["key"])
        if c["ref"] != MAIN or f is None:
            continue
        if f not in newest or c["createdAt"] > newest[f]["createdAt"]:
            newest[f] = c
    return [
        c
        for c in caches
        if c["ref"] == MAIN and family(c["key"]) is not None and newest[family(c["key"])] is not c
    ]


def retired(caches):
    return [c for c in caches if c["ref"] == MAIN and c["key"].startswith(RETIRED)]


def total(caches):
    return sum(c["sizeInBytes"] for c in caches)


def _gh(*args):
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout


def list_caches(repo):
    out = _gh(
        "api", "--paginate", f"repos/{repo}/actions/caches?per_page=100",
        "--jq", ".actions_caches[] | {id, key, ref, size_in_bytes, created_at}",
    )
    caches = []
    for line in out.splitlines():
        c = json.loads(line)
        caches.append({"id": c["id"], "key": c["key"], "ref": c["ref"],
                       "sizeInBytes": c["size_in_bytes"], "createdAt": c["created_at"]})
    return caches


def main(argv):
    args = argv[1:]
    dry = "--dry-run" in args
    limit = 9.0
    if "--limit-gb" in args:
        limit = float(args[args.index("--limit-gb") + 1])
    repo = os.environ["GITHUB_REPOSITORY"]
    caches = list_caches(repo)
    before = total(caches)
    old = superseded(caches) + [c for c in retired(caches) if c not in superseded(caches)]
    for c in old:
        print(f"{'would delete' if dry else 'deleting'} {c['key']} ({c['sizeInBytes'] // 10**6} MB)")
        if not dry:
            subprocess.run(["gh", "api", "-X", "DELETE", f"repos/{repo}/actions/caches/{c['id']}"], check=False)
    gone = {c["id"] for c in old}
    kept = [c for c in caches if c["id"] not in gone]
    for c in sorted(kept, key=lambda c: -c["sizeInBytes"]):
        print(f"{c['sizeInBytes'] // 10**6:6} MB  {c['ref']:32}  {c['key']}")
    after = total(kept)
    line = f"Caches: {after / GB:.2f} GB in {len(kept)} entries (was {before / GB:.2f} GB); limit {limit:g} GB of GitHub's 10"
    print(line)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as f:
            f.write(line + "\n")
    if after > limit * GB:
        print(f"::warning title=Cache budget::{line}. GitHub evicts past 10 GB; see the entries above.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
