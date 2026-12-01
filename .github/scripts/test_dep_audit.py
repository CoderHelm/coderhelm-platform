import datetime
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

import dep_audit as a  # noqa: E402

TODAY = datetime.date(2026, 11, 30)


def ignores(*entries):
    return json.dumps({"ignore": list(entries)})


class IgnoreFileTest(unittest.TestCase):
    def test_a_valid_entry_is_ignored(self):
        ids, problems = a.load_ignores(ignores({"id": "RUSTSEC-2000-0001", "reason": "test only", "expires": "2027-01-01"}), TODAY)
        self.assertEqual((ids, problems), ({"RUSTSEC-2000-0001"}, []))

    def test_no_reason_or_no_expiry_fails(self):
        _, problems = a.load_ignores(ignores({"id": "X-1", "expires": "2027-01-01"}, {"id": "X-2", "reason": "r"}), TODAY)
        self.assertEqual(len(problems), 2)

    def test_an_expired_entry_fails_and_is_not_ignored(self):
        ids, problems = a.load_ignores(ignores({"id": "X-1", "reason": "r", "expires": "2026-11-29"}), TODAY)
        self.assertEqual(ids, set())
        self.assertIn("expired", problems[0])

    def test_an_expiry_past_a_year_fails(self):
        _, problems = a.load_ignores(ignores({"id": "X-1", "reason": "r", "expires": "2028-06-01"}), TODAY)
        self.assertIn("more than a year", problems[0])

    def test_an_empty_file_is_fine(self):
        self.assertEqual(a.load_ignores("", TODAY), (set(), []))


class NpmTest(unittest.TestCase):
    REPORT = {
        "vulnerabilities": {
            "next": {"via": [
                {"source": 1, "name": "next", "severity": "critical", "title": "t1",
                 "url": "https://github.com/advisories/GHSA-aaaa-bbbb-cccc"},
                {"source": 2, "name": "next", "severity": "moderate", "title": "t2",
                 "url": "https://github.com/advisories/GHSA-2222-3333-4444"},
            ]},
            "parent": {"via": ["next"]},
        }
    }

    def test_only_high_and_critical_fail(self):
        found = a.npm_findings(self.REPORT)
        self.assertEqual(len(found), 2)
        fails = a.failing(found, set(), a.FAILING_NPM)
        self.assertEqual([f[0] for f in fails], ["GHSA-aaaa-bbbb-cccc"])

    def test_a_manifest_without_a_lockfile_is_held_to_what_it_names(self):
        report = {"vulnerabilities": {"postcss": {"via": [
            {"source": 3, "name": "postcss", "severity": "high", "title": "t3",
             "url": "https://github.com/advisories/GHSA-5555-6666-7777"}]}}}
        report["vulnerabilities"].update(self.REPORT["vulnerabilities"])
        self.assertEqual(len(a.npm_findings(report)), 3)
        self.assertEqual({f[2] for f in a.npm_findings(report, {"next", "react"})}, {"next"})

    def test_an_audit_that_did_not_run_fails(self):
        with self.assertRaises(SystemExit):
            a.npm_report({"error": {"code": "ENOAUDIT", "summary": "unreachable"}}, "x")
        with self.assertRaises(SystemExit):
            a.npm_report({}, "x")
        self.assertEqual(a.npm_report({"metadata": {}}, "x"), {"metadata": {}})

    def test_an_ignored_advisory_passes(self):
        found = a.npm_findings(self.REPORT)
        self.assertEqual(a.failing(found, {"GHSA-aaaa-bbbb-cccc"}, a.FAILING_NPM), [])


class CargoAndPipTest(unittest.TestCase):
    def test_every_cargo_vulnerability_fails_and_warnings_do_not(self):
        report = {
            "vulnerabilities": {"list": [{"advisory": {"id": "RUSTSEC-2000-0001", "title": "t"},
                                          "package": {"name": "c", "version": "1.0.0"}}]},
            "warnings": {"unmaintained": [{"advisory": {"id": "RUSTSEC-2000-0002", "title": "u"},
                                           "package": {"name": "d", "version": "1.0.0"}}]},
        }
        self.assertEqual([f[0] for f in a.failing(a.cargo_findings(report), set())], ["RUSTSEC-2000-0001"])
        self.assertEqual([w[0] for w in a.cargo_warnings(report)], ["RUSTSEC-2000-0002"])

    def test_pip_vulnerabilities_fail(self):
        report = {"dependencies": [{"name": "p", "version": "1", "vulns": [{"id": "PYSEC-2000-1", "aliases": ["GHSA-x"]}]},
                                   {"name": "q", "version": "2", "vulns": []}]}
        self.assertEqual([f[0] for f in a.failing(a.pip_findings(report), set())], ["PYSEC-2000-1"])


if __name__ == "__main__":
    unittest.main()
