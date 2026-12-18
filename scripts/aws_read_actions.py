#!/usr/bin/env python3
"""Writes the catalog of AWS read actions CoderHelm offers in "Add access".

Source: AWS's service authorization reference in machine-readable form
(https://servicereference.us-east-1.amazonaws.com/), the same data the
"Actions, resources, and condition keys" pages are built from. For every
service it keeps the actions AWS marks as neither a write, nor permissions
management, nor tagging only: the list and read actions. A data-plane read
(an object's contents, a table's rows, a queue's messages) is kept with a
flag, so CoderHelm can name it and say why it is refused unless a person
names the exact resource.

Usage:
    python3 scripts/aws_read_actions.py            # rewrite the catalog
    python3 scripts/aws_read_actions.py --check    # fail if it is stale

The output is services/common/src/aws_read_actions.json:
    {"source": ..., "services": [{"p": prefix, "n": name,
      "a": [[action, kind], ...]}]}
with kind "l" (list), "r" (read), "d" (data-plane read) or "w": an
action whose name starts like a read (Get, List, Describe, ...) that AWS
marks as a change, kept so a wildcard such as `ssm:Get*` can be checked
against everything it would match.
"""

from __future__ import annotations

import concurrent.futures
import json
import pathlib
import sys
import time
import urllib.request

INDEX = "https://servicereference.us-east-1.amazonaws.com/"
OUT = pathlib.Path(__file__).resolve().parent.parent / "services/common/src/aws_read_actions.json"


def fetch(url: str) -> object:
    req = urllib.request.Request(url, headers={"User-Agent": "coderhelm-catalog"})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except OSError:
            if attempt == 3:
                raise
            time.sleep(2 * (attempt + 1))
    raise AssertionError("unreachable")


READ_VERBS = ("List", "Get", "Describe", "BatchGet", "BatchDescribe", "Search", "Lookup", "View", "GET")


def kind(name: str, props: dict) -> str | None:
    """The action's kind, or None when it changes something and its name
    could never match a read wildcard."""
    if props.get("IsWrite") or props.get("IsPermissionManagement") or props.get("IsTaggingOnly"):
        return "w" if name.startswith(READ_VERBS) else None
    if props.get("IsDataPlane"):
        return "d"
    return "l" if props.get("IsList") else "r"


def service(entry: dict) -> dict | None:
    doc = fetch(entry["url"])
    actions = []
    for a in doc.get("Actions", []):
        props = (a.get("Annotations") or {}).get("Properties") or {}
        k = kind(a["Name"], props)
        if k is not None:
            actions.append([a["Name"], k])
    if not actions:
        return None
    actions.sort(key=lambda x: x[0].lower())
    return {"p": entry["service"], "n": entry.get("serviceName") or entry["service"], "a": actions}


def build() -> dict:
    index = fetch(INDEX)
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        services = [s for s in pool.map(service, index) if s]
    services.sort(key=lambda s: s["p"])
    return {"source": INDEX, "services": services}


def render(catalog: dict) -> str:
    # One service per line: small diffs when AWS adds an action.
    lines = [f'{{"source": {json.dumps(catalog["source"])}, "services": [']
    for i, s in enumerate(catalog["services"]):
        sep = "," if i + 1 < len(catalog["services"]) else ""
        lines.append(json.dumps(s, separators=(",", ":")) + sep)
    lines.append("]}")
    return "\n".join(lines) + "\n"


def main() -> int:
    text = render(build())
    if "--check" in sys.argv:
        if OUT.read_text() != text:
            print(f"{OUT} is out of date: run scripts/aws_read_actions.py", file=sys.stderr)
            return 1
        return 0
    OUT.write_text(text)
    n = sum(1 for s in json.loads(text)["services"] for a in s["a"] if a[1] != "w")
    print(f"Wrote {OUT}: {n} read actions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
