"""Dependency audit: fails (exit 1) on a known advisory in what we depend on.

    python3 .github/scripts/dep_audit.py npm DIR [DIR ...]
    python3 .github/scripts/dep_audit.py cargo DIR
    python3 .github/scripts/dep_audit.py pip REQUIREMENTS [REQUIREMENTS ...]

- npm: `npm audit` in each directory; a high or critical advisory fails.
  A directory with a package.json and no lockfile (a made-up app a test
  reads as text and never installs) is
  resolved into a lockfile in a temporary copy, and only the packages it
  names are held to the bar: what they would pull in depends on the day's
  registry, not on anything written here (Dependabot reads them the same way).
- cargo: `cargo audit` in the directory; any vulnerability fails (RustSec
  rarely gives a severity). Unmaintained-crate warnings are printed only.
- pip: `pip-audit -r` on each requirements file; any vulnerability fails
  (pip-audit gives no severity).

An advisory that does not apply here goes in .github/audit-ignore.json with
the reason it does not apply and the date it stops being ignored:

    {"ignore": [{"id": "RUSTSEC-2023-0071", "reason": "...", "expires": "2027-03-01"}]}

An entry without a reason or an expiry, or past its expiry, fails the audit,
so an ignore is looked at again rather than kept forever.
"""

import datetime
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
IGNORE_FILE = ROOT / ".github" / "audit-ignore.json"
FAILING_NPM = {"high", "critical"}
GHSA = re.compile(r"GHSA(-[0-9a-z]{4}){3}")
MAX_IGNORE_DAYS = 366


def load_ignores(text, today):
    """The ignored advisory ids, and the problems with the file itself."""
    problems, ids = [], set()
    entries = (json.loads(text) if text.strip() else {}).get("ignore", [])
    for i, e in enumerate(entries):
        where = f"audit-ignore.json entry {i + 1} ({e.get('id', 'no id')})"
        if not e.get("id"):
            problems.append(f"{where}: no id")
            continue
        if not str(e.get("reason", "")).strip():
            problems.append(f"{where}: no reason")
        try:
            expires = datetime.date.fromisoformat(str(e.get("expires", "")))
        except ValueError:
            problems.append(f"{where}: expires must be a YYYY-MM-DD date")
            continue
        if expires < today:
            problems.append(f"{where}: expired on {expires}; fix it or review the reason and move the date")
        elif (expires - today).days > MAX_IGNORE_DAYS:
            problems.append(f"{where}: expires more than a year out; review it sooner")
        else:
            ids.add(e["id"])
    return ids, problems


def npm_findings(report, only=None):
    """(id, severity, package, title) for each advisory in `npm audit --json`,
    in the packages named in `only` when it is given."""
    seen = {}
    for name, vuln in (report.get("vulnerabilities") or {}).items():
        for via in vuln.get("via") or []:
            if not isinstance(via, dict):
                continue  # names another package; its own entry has the advisory
            if only is not None and via.get("name", name) not in only:
                continue
            m = GHSA.search(str(via.get("url", "")))
            adv = m.group(0) if m else f"npm-{via.get('source')}"
            seen[adv] = (adv, via.get("severity", "unknown"), via.get("name", name), via.get("title", ""))
    return sorted(seen.values())


def cargo_findings(report):
    out = []
    for v in (report.get("vulnerabilities") or {}).get("list") or []:
        a = v["advisory"]
        out.append((a["id"], "vulnerability", f"{v['package']['name']} {v['package']['version']}", a.get("title", "")))
    return out


def cargo_warnings(report):
    out = []
    for kind, ws in (report.get("warnings") or {}).items():
        for w in ws:
            a = w.get("advisory") or {}
            out.append((a.get("id", "-"), kind, f"{w['package']['name']} {w['package']['version']}", a.get("title", "")))
    return out


def pip_findings(report):
    out = []
    deps = report.get("dependencies", report) if isinstance(report, dict) else report
    for d in deps or []:
        for v in d.get("vulns") or []:
            out.append((v["id"], "vulnerability", f"{d['name']} {d.get('version', '')}", ", ".join(v.get("aliases") or [])))
    return out


def failing(findings, ignored, levels=None):
    """The findings that fail: not ignored, and at a failing level when levels are given."""
    return [f for f in findings if f[0] not in ignored and (levels is None or f[1] in levels)]


def _json(cmd, cwd):
    p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    try:
        return json.loads(p.stdout)
    except json.JSONDecodeError:
        sys.stderr.write(p.stdout + p.stderr)
        raise SystemExit(f"{' '.join(cmd)} in {cwd} printed no report (exit {p.returncode})")


def npm_report(report, where):
    """`report`, or exit when npm printed an error instead of an audit (the
    registry unreachable, say): an audit that didn't run never passes."""
    if "error" in report or not ("vulnerabilities" in report or "metadata" in report):
        raise SystemExit(f"npm audit in {where} did not run: {json.dumps(report.get('error', report))[:500]}")
    return report


def audit_npm(directory):
    d = ROOT / directory
    if (d / "package-lock.json").exists():
        return npm_findings(npm_report(_json(["npm", "audit", "--json"], d), directory))
    with tempfile.TemporaryDirectory() as tmp:
        shutil.copy(d / "package.json", tmp)
        manifest = json.loads((d / "package.json").read_text())
        named = set(manifest.get("dependencies") or {}) | set(manifest.get("devDependencies") or {})
        # Such a manifest is read, never installed: a peer range it doesn't
        # meet (a made-up app's React beside its framework) is no reason to
        # skip auditing what it names.
        p = subprocess.run(
            ["npm", "install", "--package-lock-only", "--ignore-scripts", "--no-audit", "--no-fund",
             "--legacy-peer-deps"],
            cwd=tmp, capture_output=True, text=True,
        )
        if p.returncode:
            sys.stderr.write(p.stdout + p.stderr)
            raise SystemExit(f"could not resolve {directory}/package.json into a lockfile")
        return npm_findings(npm_report(_json(["npm", "audit", "--json"], tmp), directory), named)


def main(argv):
    if len(argv) < 3 or argv[1] not in {"npm", "cargo", "pip"}:
        raise SystemExit(__doc__)
    kind, targets = argv[1], argv[2:]
    text = IGNORE_FILE.read_text() if IGNORE_FILE.exists() else ""
    ignored, problems = load_ignores(text, datetime.date.today())
    bad = []
    for t in targets:
        if kind == "npm":
            found = audit_npm(t)
            fails = failing(found, ignored, FAILING_NPM)
        elif kind == "cargo":
            # From the root, so no rust-toolchain.toml beside the lockfile installs a toolchain.
            report = _json(["cargo", "audit", "--json", "--file", str(ROOT / t / "Cargo.lock")], ROOT)
            found = cargo_findings(report)
            fails = failing(found, ignored)
            for w in cargo_warnings(report):
                print(f"{t}: warning {w[1]}: {w[2]} ({w[0]}) {w[3]}")
        else:
            found = pip_findings(_json(["pip-audit", "-r", str(ROOT / t), "--format", "json", "--progress-spinner", "off"], ROOT))
            fails = failing(found, ignored)
        for f in found:
            mark = "FAIL" if f in fails else ("ignored" if f[0] in ignored else "below the bar")
            print(f"{t}: {mark}: {f[0]} {f[1]} in {f[2]}: {f[3]}")
        print(f"{t}: {len(found)} advisories, {len(fails)} failing")
        bad += [(t, f) for f in fails]
    for p in problems:
        print(p)
    if bad or problems:
        print(f"\n{len(bad)} failing advisories; fix them, or add one that does not apply to "
              ".github/audit-ignore.json with a reason and an expiry.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
