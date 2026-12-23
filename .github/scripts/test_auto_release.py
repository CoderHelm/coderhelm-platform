"""Tests for auto_release.py. Run: python3 -m unittest discover -s .github/scripts"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import auto_release as ar  # noqa: E402

SHA = "a" * 40


def pr(n, title="Fix a thing", labels=()):
    return {"number": n, "title": title, "labels": list(labels)}


def plan(tags=("v0.6.0",), at=(), ancestors=None, changed=("services/gateway/src/main.rs",), prs=(), floor=None, on_main=None,
         channel="stable", date="20261105", since=None):
    anc = set(tags if ancestors is None else ancestors)
    asked = since if since is not None else []
    return ar.plan(SHA, list(tags), list(at), lambda t: t in anc, lambda prev: asked.append(prev) or list(changed),
                   lambda prev: list(prs), floor, on_main=on_main, channel=channel, date=date)


class Version(unittest.TestCase):
    def test_patch_by_default_minor_for_features(self):
        self.assertEqual(ar.next_version((0, 7, 0), [pr(1)]), (0, 7, 1))
        self.assertEqual(ar.next_version((0, 7, 3), [pr(1), pr(2, labels=["enhancement"])]), (0, 8, 0))
        self.assertEqual(ar.next_version((0, 7, 3), [pr(2, labels=["Feature"])]), (0, 8, 0))
        self.assertEqual(ar.next_version((0, 7, 3), [pr(2, "feat(installer): pick a region")]), (0, 8, 0))
        self.assertEqual(ar.next_version((0, 7, 3), [pr(2, "feat: x")]), (0, 8, 0))
        self.assertEqual(ar.next_version((0, 7, 3), [pr(2, "Features of the run page")]), (0, 7, 4), "not a conventional prefix")

    def test_installer_version_is_a_floor(self):
        # The first self-host release: v0.6.0 is the last pre-self-host tag, installer/package.json says 0.7.0.
        self.assertEqual(ar.next_version((0, 6, 0), [pr(1)], floor=(0, 7, 0)), (0, 7, 0))
        self.assertEqual(ar.next_version((0, 7, 0), [pr(1)], floor=(0, 7, 0)), (0, 7, 1))
        self.assertEqual(ar.next_version((0, 9, 2), [pr(1)], floor=(1, 0, 0)), (1, 0, 0), "a maintainer asks for a major")

    def test_only_stable_tags_count(self):
        self.assertEqual(ar.parse("v1.2.3"), (1, 2, 3))
        for t in ("v1.2.3-rc.1", "1.2.3", "v1.2", "release-1", "", None):
            self.assertIsNone(ar.parse(t), t)


class Shipped(unittest.TestCase):
    def test_paths_the_release_is_built_from(self):
        for p in ("services/worker/src/lib.rs", "lambda/mcp-proxy/src/index.ts", "lambda/updater/handler.py", "infra/lib/native/parent.ts", "lambda/native-helper/handler.py",
                  "installer/lib/release.mjs", "selfhost/versions.json", "selfhost/install.sh", "scripts/check-dashboard-ref.mjs", "scripts/rust-build.sh", "scripts/rust-inputs.mjs",
                  ".github/scripts/rust-build-reuse.sh", ".github/workflows/release.yml"):
            self.assertEqual(ar.ships([p]), [p], p)
        for p in ("docs/self-host/updates.md", "README.md", ".github/workflows/ci.yml", "coderhelm-jira/src/index.js", "plugins/x.md",
                  "scripts/bump-dashboard.sh", "servicesX/readme", "infra"):
            self.assertEqual(ar.ships([p]), [], p)


class Plan(unittest.TestCase):
    def test_first_self_host_release(self):
        r = plan(tags=("v0.5.0", "v0.6.0"), prs=[pr(3), pr(4)], floor=(0, 7, 0))
        self.assertFalse(r["skip"])
        self.assertEqual((r["tag"], r["previous"]), ("v0.7.0", "v0.6.0"))

    def test_skips(self):
        self.assertIn("already released as v0.7.0", plan(tags=("v0.6.0", "v0.7.0"), at=("v0.7.0",))["reason"])
        r = plan(changed=("docs/self-host/faq.md", ".github/workflows/ci.yml"))
        self.assertTrue(r["skip"])
        self.assertIn("nothing that ships", r["reason"])
        # A later commit of main was already released (v0.7.1 is on main, not in this commit's history).
        r = plan(tags=("v0.7.0", "v0.7.1"), ancestors=("v0.7.0",), on_main=lambda t: True)
        self.assertTrue(r["skip"])
        self.assertIn("v0.7.1 is newer", r["reason"])

    def test_deployed_commit_behind_main_is_released(self):
        # main moved on during the deploy (its new commits are untagged): the deployed commit is still released.
        r = plan(tags=("v0.7.0",), ancestors=("v0.7.0",), on_main=lambda t: True)
        self.assertEqual((r["skip"], r["tag"], r["previous"]), (False, "v0.7.1", "v0.7.0"))

    def test_an_older_deploy_never_releases_after_a_newer_one(self):
        # A later commit's release exists: the older commit is never released, so latest never goes back.
        for newer in ("v0.7.1", "v0.8.0", "v1.0.0"):
            r = plan(tags=("v0.7.0", newer), ancestors=("v0.7.0",), on_main=lambda t: True)
            self.assertTrue(r["skip"], newer)
            self.assertNotIn("tag", r)

    def test_pre_releases_are_ignored_for_the_base(self):
        r = plan(tags=("v0.7.0", "v0.8.0-rc.1"), ancestors=("v0.7.0", "v0.8.0-rc.1"))
        self.assertEqual(r["tag"], "v0.7.1")

    def test_tags_off_main_are_not_releases(self):
        # Someone pushed v0.7.1 on a branch: it is not the base, does not block, and its name is skipped, never reused.
        tags = ("v0.7.0", "v0.7.1")
        r = ar.plan(SHA, list(tags), [], lambda t: t == "v0.7.0", lambda p: ["services/a.rs"], lambda p: [], None, on_main=lambda t: t == "v0.7.0")
        self.assertEqual((r["skip"], r["tag"], r["previous"]), (False, "v0.7.2", "v0.7.0"))
        # A v9.9.9 off main changes nothing either.
        r = ar.plan(SHA, ["v0.7.0", "v9.9.9"], [], lambda t: t == "v0.7.0", lambda p: ["services/a.rs"], lambda p: [], None, on_main=lambda t: t == "v0.7.0")
        self.assertEqual(r["tag"], "v0.7.1")

    def test_no_release_yet(self):
        r = plan(tags=(), prs=[pr(1)], floor=(0, 7, 0))
        self.assertEqual((r["tag"], r["previous"]), ("v0.7.0", None))


class Beta(unittest.TestCase):
    def test_tags(self):
        self.assertEqual(ar.parse_beta("v0.8.38-beta.20261105"), ((0, 8, 38), "20261105"))
        for t in ("v0.8.38", "v0.8.38-beta.2026110", "v0.8.38-rc.1", "v0.8.38-beta.20261105.1", None):
            self.assertIsNone(ar.parse_beta(t), t)
        self.assertEqual(ar.target("v0.8.38-beta.20261105"), (0, 8, 38))
        ordered = sorted(["v0.8.39", "v0.8.38", "v0.8.39-beta.20261106", "v0.8.39-beta.20261105", "v0.8.40-beta.20261101"], key=ar.order)
        self.assertEqual(ordered, ["v0.8.38", "v0.8.39-beta.20261105", "v0.8.39-beta.20261106", "v0.8.39", "v0.8.40-beta.20261101"])

    def test_nightly_beta(self):
        r = plan(tags=("v0.8.37",), channel="beta")
        self.assertEqual((r["skip"], r["tag"], r["stable_tag"], r["previous"]), (False, "v0.8.38-beta.20261105", "v0.8.38", "v0.8.37"))
        # Every beta gets its own number: tomorrow's comes after yesterday's, promoted or not.
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105"), channel="beta", date="20261106")
        self.assertEqual((r["tag"], r["previous"]), ("v0.8.39-beta.20261106", "v0.8.38-beta.20261105"))
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105"), channel="beta", date="20261106", prs=[pr(1, "feat: x")])
        self.assertEqual(r["tag"], "v0.9.0-beta.20261106")

    def test_a_beta_after_a_deploy_waits_out_the_gap(self):
        now = datetime(2000, 1, 2, 12, 0, tzinfo=timezone.utc)
        recent = [now - timedelta(hours=1), now - timedelta(hours=30), None]
        why = ar.too_soon(recent, now, 4)
        self.assertIn("under the 4-hour gap", why)
        self.assertIn("the nightly", why)
        self.assertIsNone(ar.too_soon([now - timedelta(hours=4)], now, 4))
        # No gap (the nightly, a beta by hand), or no release read yet: cut it.
        self.assertIsNone(ar.too_soon(recent, now, 0))
        self.assertIsNone(ar.too_soon([], now, 4))

    def test_beta_skips(self):
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105"), at=("v0.8.38-beta.20261105",), channel="beta")
        self.assertIn("already released as v0.8.38-beta.20261105", r["reason"])
        self.assertTrue(plan(tags=("v0.8.37",), at=("v0.8.37",), channel="beta")["skip"])
        # Main didn't change anything that ships since the last beta.
        since = []
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105"), channel="beta", changed=("docs/x.md",), since=since)
        self.assertTrue(r["skip"])
        self.assertEqual(since, ["v0.8.38-beta.20261105"])
        # A later commit already has a beta.
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105"), ancestors=("v0.8.37",), on_main=lambda t: True, channel="beta")
        self.assertIn("v0.8.38-beta.20261105 is newer", r["reason"])
        with self.assertRaises(ValueError):
            plan(channel="beta", date=None)

    def test_an_urgent_stable_release_sorts_above_every_beta(self):
        # Betas v0.8.38 and v0.8.39 are out, neither promoted: the urgent release is v0.8.40.
        since = []
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105", "v0.8.39-beta.20261106"), since=since)
        self.assertEqual((r["tag"], r["previous"]), ("v0.8.40", "v0.8.37"))
        self.assertEqual(since, ["v0.8.37"], "a stable release counts changes since the last stable one")
        # Right after tonight's beta of the same commit: still released, the beta doesn't count as stable.
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105"), at=("v0.8.38-beta.20261105",))
        self.assertEqual(r["tag"], "v0.8.39")
        # And a promoted beta's number is never reused.
        r = plan(tags=("v0.8.37", "v0.8.38-beta.20261105", "v0.8.38"))
        self.assertEqual(r["tag"], "v0.8.39")

    def test_a_stable_number_taken_off_main_is_skipped(self):
        r = ar.plan(SHA, ["v0.8.37", "v0.8.38"], [], lambda t: t == "v0.8.37", lambda p: ["services/a.rs"], lambda p: [], None,
                    on_main=lambda t: t == "v0.8.37", channel="beta", date="20261105")
        self.assertEqual((r["tag"], r["stable_tag"]), ("v0.8.39-beta.20261105", "v0.8.39"))


NOW = datetime(2026, 11, 6, 6, 20, tzinfo=timezone.utc)


def beta(tag, hours=30, attested=True, draft=False, commit=None):
    return {"tag": tag, "commit": commit or ("b" * 40), "published_at": NOW - timedelta(hours=hours) if hours is not None else None,
            "draft": draft, "attested": attested}


def report(watch="healthy", runs=2, answers=1, chat=True):
    return {"watch": watch, "runs": runs, "answers": answers, "chat": chat}


def proven(*tags):
    """Evidence: one live install that ran and answered on each of these betas."""
    return {t: [report()] for t in tags}


def promote(betas, tags=None, stables=("v0.8.37",), blockers=(), version=None, evidence=None):
    names = list(tags if tags is not None else list(stables) + [b["tag"] for b in betas])
    if evidence is None:
        evidence = proven(*[b["tag"] for b in betas])
    return ar.plan_promote(betas, names, list(stables), None if blockers is None else list(blockers),
                           None if evidence == "unreadable" else evidence, version)


B38, B39, B40 = "v0.8.38-beta.20261104", "v0.8.39-beta.20261105", "v0.8.40-beta.20261106"


class Promote(unittest.TestCase):
    def test_a_beta_proven_on_a_live_install_becomes_stable_whatever_its_age(self):
        for hours in (1, 30):
            r = promote([beta(B38, hours=hours)])
            self.assertEqual((r["skip"], r["tag"], r["beta"]), (False, "v0.8.38", B38))
            self.assertEqual((r["proof"]["ready"], r["proof"]["runs"], r["proof"]["answers"]), (1, 2, 1))

    def test_age_alone_never_promotes(self):
        # The old rule: out for a day, no issue filed. A beta no install ever ran stays a beta.
        r = promote([beta(B38, hours=500)], evidence={})
        self.assertTrue(r["skip"])
        self.assertIn("no live install has reported it installed", r["reason"])

    def test_each_blocking_condition(self):
        cases = [
            ({B38: [report(watch="rolled_back", runs=0, answers=0)]}, "1 install(s) rolled it back"),
            ({B38: [report(), report(watch="rolled_back")]}, "a regression was found in it"),
            ({B38: [report(watch="watching")]}, "no install's post-update watch has ended healthy"),
            ({B38: [report(runs=0)]}, "no run has finished on it yet"),
            ({B38: [report(answers=0)]}, "no Chat answer has finished on it"),
            ("unreadable", "release reports couldn't be read"),
        ]
        for ev, why in cases:
            r = promote([beta(B38)], evidence=ev)
            self.assertTrue(r["skip"], why)
            self.assertIn(why, r["reason"])
        # Chat is asked of an install only when that install uses Chat.
        r = promote([beta(B38)], evidence={B38: [report(answers=0, chat=False)]})
        self.assertFalse(r["skip"])
        # One install has to show all of it: one healthy with no run and another that ran but rolled back is not proof.
        r = promote([beta(B38)], evidence={B38: [report(runs=0, answers=0, chat=False), report(watch="watching", runs=5)]})
        self.assertTrue(r["skip"])

    def test_the_newest_proven_beta_wins_and_an_unproven_newer_one_stays_beta(self):
        b = [beta(B38), beta(B39), beta(B40, hours=1)]
        r = promote(b, evidence=proven(B38, B39))
        self.assertEqual((r["tag"], r["beta"]), ("v0.8.39", B39))
        self.assertIn(B40 + ": no live install has reported it installed", r["reason"])
        # Once the newest is proven, it goes, young as it is.
        self.assertEqual(promote(b)["tag"], "v0.8.40")

    def test_a_regression_found_in_a_beta_promotes_the_newer_beta_that_fixes_it_never_the_broken_one(self):
        # An older beta looked fine for a day (its watch was healthy, runs finished) but Chat broke on it:
        # the install that uses Chat never answered on it. The newer beta carries the fix and answered.
        ev = {B38: [report(answers=0)], B39: [report()]}
        r = promote([beta(B38, hours=40), beta(B39, hours=2)], evidence=ev)
        self.assertEqual(r["beta"], B39)
        # Before the fix is proven, the broken one is not promoted in its place.
        r = promote([beta(B38, hours=40), beta(B39, hours=2)], evidence={B38: [report(answers=0)]})
        self.assertTrue(r["skip"])
        self.assertIn(B38 + ": installed and healthy with runs, but no Chat answer", r["reason"])
        # A rolled back or reported beta is never promoted, even with proof from another install.
        ev = {B38: [report(), report(watch="rolled_back")], B39: [report(runs=0)]}
        self.assertTrue(promote([beta(B38), beta(B39)], evidence=ev)["skip"])

    def test_a_reported_problem_holds_it(self):
        b = [beta(B38, hours=50), beta(B39, hours=25)]
        for text in ("Update to v0.8.39-beta.20261105 rolled back", "v0.8.39 fails to apply"):
            r = promote(b, blockers=[{"number": 12, "text": text}])
            self.assertEqual(r["tag"], "v0.8.38", "the older clean beta instead")
            self.assertIn("a regression was found in it: issue #12", r["reason"])
        r = promote(b, blockers=[{"number": 12, "text": "v0.8.390 is unrelated, and v0.8.3"}])
        self.assertEqual(r["tag"], "v0.8.39")
        r = promote(b, blockers=None)
        self.assertTrue(r["skip"])
        self.assertIn("couldn't be read", r["reason"])

    def test_never_behind_a_stable_release(self):
        # An urgent v0.8.40 went out: the older betas can't become stable any more.
        r = promote([beta(B38, hours=50), beta(B39, hours=25)], stables=("v0.8.37", "v0.8.40"))
        self.assertTrue(r["skip"])
        self.assertIn("v0.8.40 is out", r["reason"])
        r = promote([beta("v0.8.38-beta.20261105")], stables=("v0.8.37", "v0.8.38"))
        self.assertIn("v0.8.38 exists already", r["reason"])
        # A stable name taken off main also stops it.
        r = promote([beta("v0.8.38-beta.20261105")], tags=["v0.8.37", "v0.8.38", "v0.8.38-beta.20261105"])
        self.assertIn("v0.8.38 exists already", r["reason"])

    def test_needs_the_signed_statement_and_a_published_release(self):
        self.assertIn("no signed statement", promote([beta("v0.8.38-beta.20261105", attested=False)])["reason"])
        self.assertIn("isn't published", promote([beta("v0.8.38-beta.20261105", draft=True)])["reason"])
        self.assertIn("isn't published", promote([beta("v0.8.38-beta.20261105", hours=None)])["reason"])
        self.assertIn("none on main", promote([])["reason"])

    def test_by_hand_needs_the_same_evidence(self):
        b = [beta(B38, hours=50), beta(B39, hours=1)]
        for v in (B39, "v0.8.39"):
            r = promote(b, version=v)
            self.assertEqual((r["skip"], r["tag"]), (False, "v0.8.39"))
        self.assertEqual(promote(b, version="v0.8.38")["tag"], "v0.8.38")
        r = promote(b, version="v0.8.41")
        self.assertTrue(r["skip"] and r["error"])
        r = promote(b, version="v0.8.39", blockers=[{"number": 3, "text": "v0.8.39"}])
        self.assertTrue(r["error"])
        self.assertIn("issue #3", r["reason"])
        r = promote(b, version="v0.8.39", evidence=proven(B38))
        self.assertTrue(r["error"])
        self.assertIn("no live install has reported it installed", r["reason"])

    def test_the_evidence_as_the_workflow_reads_it(self):
        d = tempfile.mkdtemp()
        path = os.path.join(d, "evidence.json")
        item = lambda v, w, runs, answers, chat: {"pk": {"S": "RELEASE_EVIDENCE"}, "sk": {"S": v + "#i"}, "version": {"S": v},  # noqa: E731
                                                  "watch": {"S": w}, "runs": {"N": str(runs)}, "answers": {"N": str(answers)},
                                                  "chat": {"BOOL": chat}}
        with open(path, "w") as f:
            json.dump({"Items": [item(B38, "healthy", 3, 0, False), item(B38, "rolled_back", 0, 0, True), item("junk", "healthy", 1, 1, True)]}, f)
        ev = ar.read_evidence(path)
        self.assertEqual(ev, {B38: [report(runs=3, answers=0, chat=False), report(watch="rolled_back", runs=0, answers=0, chat=True)]})
        self.assertIsNone(ar.read_evidence(os.path.join(d, "missing.json")), "no file: nothing is promoted")
        with open(path, "w") as f:
            f.write("not json")
        self.assertIsNone(ar.read_evidence(path))
        self.assertIsNone(ar.read_evidence(""))

    def test_the_notes_carry_the_evidence(self):
        p = ar.proof([report(runs=4, answers=2), report(runs=0, answers=0, chat=False)])
        n = ar.evidence_notes(B39, p)
        self.assertIn("Promoted from %s on evidence from live installs" % B39, n)
        self.assertIn("2 install(s) reported it installed with a healthy post-update watch, 1 of them", n)
        self.assertIn("(4 run(s) and 2 Chat answer(s))", n)


class Notes(unittest.TestCase):
    def test_lists_pull_requests_and_compare_link(self):
        n = ar.notes("CoderHelm/coderhelm-platform", "v0.8.0", "v0.7.2", [pr(5, "Fix\nthe   gateway"), pr(7, "x", ["enhancement"])])
        self.assertIn("### Features\n\n- x (#7)", n)
        self.assertIn("### Fixes and changes\n\n- Fix the gateway (#5)", n)
        self.assertIn("https://github.com/CoderHelm/coderhelm-platform/compare/v0.7.2...v0.8.0", n)
        self.assertNotIn("\n#", n.replace("\n## ", "").replace("\n### ", ""), "a title can't start a heading")
        self.assertIn("Maintenance changes", ar.notes("o/r", "v1.0.1", "v1.0.0", []))
        many = ar.notes("o/r", "v1.0.1", "v1.0.0", [pr(n) for n in range(1, 151)])
        self.assertIn("- Fix a thing (#150)", many)
        self.assertNotIn("(#50)", many)
        self.assertIn("And 50 earlier pull request(s).", many)


class Wiring(unittest.TestCase):
    """deploy.yml releases its own commit, in its own run, and auto-release.yml refuses any other."""

    @staticmethod
    def load(name):
        import yaml
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "workflows", name)) as f:
            text = f.read()
        return text, yaml.safe_load(text)

    def test_deploy_releases_its_own_commit_only_when_asked(self):
        _, deploy = self.load("deploy.yml")
        job = deploy["jobs"]["release"]
        self.assertEqual(job["uses"], "./.github/workflows/auto-release.yml")
        self.assertEqual(job["with"]["commit"], "${{ github.sha }}")
        self.assertIn("deploy", job["needs"])
        self.assertEqual(job["permissions"]["id-token"], "write")
        # Every deploy that shipped something releases it: a beta, or stable
        # when run by hand with "stable release".
        self.assertEqual(job["with"]["mode"],
                         "${{ (github.event_name == 'workflow_dispatch' && inputs.stable_release) && 'stable' || 'beta-after-deploy' }}")
        on = deploy.get("on", deploy.get(True))
        self.assertEqual(on["workflow_dispatch"]["inputs"]["stable_release"]["default"], False)
        # A called workflow's jobs get no more than the calling job grants.
        _, auto = self.load("auto-release.yml")
        for name, j in auto["jobs"].items():
            for perm, level in (j.get("permissions") or {}).items():
                self.assertIn(perm, job["permissions"], "%s.%s" % (name, perm))
                if level == "write":
                    self.assertEqual(job["permissions"][perm], "write", "%s.%s" % (name, perm))

    def test_auto_release_runs_only_on_the_released_commit(self):
        text, doc = self.load("auto-release.yml")
        on = doc.get("on", doc.get(True))
        self.assertEqual(set(on), {"workflow_call", "workflow_dispatch", "schedule"})
        guard = next(s for s in doc["jobs"]["plan"]["steps"] if s.get("id") == "guard")["run"]
        tag = doc["jobs"]["tag"]["steps"][0]["run"]
        for run in (guard, tag):
            self.assertIn('"$GITHUB_SHA" != "$COMMIT"', run)
            self.assertIn("refs/heads/main", run)
            self.assertIn("deploy.yml@refs/heads/main", run)
        # The run's commit differing from the asked commit is an error, never a quiet release of another commit.
        self.assertIn("exit 1", guard.split('"$GITHUB_SHA" != "$COMMIT"')[1].split("fi")[0])
        self.assertIn("exit 1", tag.split('"$GITHUB_SHA" != "$COMMIT"')[1].split("fi")[0])
        self.assertIn("--certificate-github-workflow-sha \"$COMMIT\"", text)
        # A promotion signs nothing: it checks the beta's statement for the stable tag; only new releases sign.
        sign = next(s for s in doc["jobs"]["tag"]["steps"] if s.get("name") == "Sign the statements")
        self.assertEqual(sign["if"], "matrix.kind != 'promote'")
        self.assertIn("CODERHELM STABLE ATTESTATION", tag)
        self.assertIn("compare/$COMMIT...main", tag)
        # The nightly beta, and the promotion's backstop.
        crons = [s["cron"] for s in on["schedule"]]
        self.assertEqual(crons, ["17 6 * * *", "17 10 * * *"])
        self.assertIn('[ "$SCHEDULE" = "17 10 * * *" ]; then mode=promote', guard)

    def test_a_deploy_starts_a_beta_past_the_gap(self):
        _, doc = self.load("auto-release.yml")
        on = doc.get("on", doc.get(True))
        self.assertIn("beta-after-deploy", on["workflow_dispatch"]["inputs"]["mode"]["options"])
        self.assertGreaterEqual(float(doc["env"]["BETA_GAP_HOURS"]), 2)
        steps = {s.get("id"): s for s in doc["jobs"]["plan"]["steps"]}
        guard, ci, plan = steps["guard"]["run"], steps["ci"]["run"], steps["plan"]["run"]
        self.assertIn("nightly | beta-after-deploy)", guard)
        # Main moved on, or CI is red: no beta now, never a failure.
        self.assertIn('[ "$mode" = nightly ] || [ "$mode" = beta-after-deploy ]', guard)
        self.assertIn('[ "$MODE" = nightly ] || [ "$MODE" = beta-after-deploy ]', ci)
        self.assertIn('[ "$MODE" = beta-after-deploy ] && gap="$BETA_GAP_HOURS"', plan)
        self.assertIn('--min-gap-hours "$gap"', plan)
        # The nightly stays, with no gap.
        self.assertIn("17 6 * * *", [s["cron"] for s in on["schedule"]])
        # deploy.yml calls this with mode beta-after-deploy; a re-run there
        # (a person asking) cuts the beta with no gap; nothing else may be asked.
        self.assertIn('beta-after-deploy) mode=beta-after-deploy; [ "${GITHUB_RUN_ATTEMPT:-1}" -gt 1 ] && mode=beta ;;', guard)
        self.assertEqual(on["workflow_call"]["inputs"]["mode"]["default"], "stable")
        _, deploy = self.load("deploy.yml")
        self.assertNotIn("beta", deploy["jobs"])

    def test_a_person_s_beta_is_never_held_by_the_gap(self):
        _, doc = self.load("auto-release.yml")
        plan = next(s for s in doc["jobs"]["plan"]["steps"] if s.get("id") == "plan")["run"]
        # Only beta-after-deploy gets the gap; mode beta by hand plans with 0.
        self.assertIn("gap=0", plan)
        self.assertEqual(plan.count('gap="$BETA_GAP_HOURS"'), 1)
        self.assertIn('[ "$MODE" = beta-after-deploy ] && gap="$BETA_GAP_HOURS"', plan)

    def test_a_beta_of_an_older_deployed_commit_is_cut_in_its_own_deploy_run(self):
        _, doc = self.load("auto-release.yml")
        on = doc.get("on", doc.get(True))
        self.assertIn("commit", on["workflow_dispatch"]["inputs"])
        guard = next(s for s in doc["jobs"]["plan"]["steps"] if s.get("id") == "guard")["run"]
        other = guard.split('if [ "$GITHUB_SHA" != "$COMMIT" ]; then')[1].split("# The nightly run waits")[0]
        # Only a person's beta by hand, of a commit main's deploy shipped, on main,
        # in a finished deploy run whose own release job ran.
        self.assertIn('[ "$EVENT" != workflow_dispatch ] || [ "$mode" != beta ]', other)
        self.assertIn("run=$(deployed)", other)
        self.assertIn("compare/$COMMIT...main", other)
        self.assertIn('Self-host release / Plan the releases', other)
        self.assertIn("rerun_run=$run", other)
        # This run signs nothing for it: no commit output, so no plan, no tag.
        self.assertNotIn("commit=", other)
        plan = next(s for s in doc["jobs"]["plan"]["steps"] if s.get("id") == "plan")
        self.assertEqual(plan["if"], "steps.guard.outputs.rerun_run == ''")
        handoff = doc["jobs"]["handoff"]
        self.assertEqual(handoff["permissions"], {"actions": "write"})
        self.assertNotIn("environment", handoff)
        self.assertFalse(any("checkout" in (s.get("uses") or "") for s in handoff["steps"]))
        self.assertIn('gh run rerun "$RUN" --job "$JOB"', handoff["steps"][0]["run"])

    def test_promotion_never_waits_on_the_schedule(self):
        _, doc = self.load("auto-release.yml")
        steps = doc["jobs"]["publish"]["steps"]
        last = steps[-1]
        # Every published beta starts the promotion right away; the 10:17 schedule is only a backstop.
        self.assertEqual(last["if"], "matrix.kind == 'beta'")
        self.assertIn("gh workflow run auto-release.yml", last["run"])
        self.assertIn("-f mode=promote", last["run"])
        self.assertIn("--ref main", last["run"])
        self.assertEqual(doc["jobs"]["publish"]["permissions"]["actions"], "write")
        # Twice is harmless: one at a time, and an existing stable tag is never re-cut.
        self.assertEqual(doc["concurrency"]["cancel-in-progress"], False)
        tag = doc["jobs"]["tag"]["steps"][0]["run"]
        self.assertIn('a release tag is never re-cut or moved', tag)

    def test_a_promotion_reads_the_installs_reports(self):
        _, doc = self.load("auto-release.yml")
        ev = doc["jobs"]["evidence"]
        self.assertEqual(ev["environment"], "release-auto")
        self.assertEqual(ev["permissions"], {"id-token": "write"})
        self.assertIn("inputs.mode == 'promote'", ev["if"])
        self.assertIn("github.event.schedule == '17 10 * * *'", ev["if"])
        run = ev["steps"][-1]["run"]
        self.assertIn('"RELEASE_EVIDENCE"', run)
        self.assertNotIn("sk", run.split("--projection-expression")[1].split("\n")[0], "never the install ids")
        self.assertTrue(any("release-evidence" in str(st.get("with", {}).get("role-to-assume", "")) for st in ev["steps"]))
        plan = doc["jobs"]["plan"]
        self.assertEqual(plan["needs"], "evidence")
        self.assertEqual(plan["if"], "${{ !cancelled() }}")
        step = next(st for st in plan["steps"] if st.get("id") == "plan")
        self.assertEqual(step["env"]["REPORTS"], "${{ needs.evidence.outputs.reports }}")
        self.assertIn("--evidence", step["run"])

    def test_the_stable_tag_is_created_with_a_token_that_may_and_a_refusal_says_why(self):
        _, doc = self.load("auto-release.yml")
        steps = doc["jobs"]["tag"]["steps"]
        app = next(st for st in steps if st.get("id") == "app")
        self.assertTrue(app["uses"].startswith("actions/create-github-app-token@"))
        self.assertEqual(app["with"]["permission-workflows"], "write")
        self.assertEqual(app["with"]["permission-contents"], "write")
        create = next(st for st in steps if st.get("name") == "Create the tag")
        self.assertEqual(create["env"]["REF_TOKEN"], "${{ steps.app.outputs.token || github.token }}")
        self.assertIn('GH_TOKEN="$REF_TOKEN" call "Creating refs/tags/$TAG"', create["run"])
        self.assertIn("gh api -i", create["run"], "the refusal's headers (the permissions GitHub wanted) are printed")
        # A tag the App created starts release.yml by its push: the publish waits for a run of either event.
        start = next(st for st in steps if st.get("name") == "Start the release")
        self.assertIn("Release started by the tag's push", start["run"])
        wait = doc["jobs"]["publish"]["steps"][0]["run"]
        self.assertNotIn("--event workflow_dispatch", wait)

    def test_the_stable_block_never_reads_as_the_release_attestation(self):
        # Installs find the release attestation by exact lines; a beta's second block must not match them.
        self.assertNotEqual(ar.STABLE_BEGIN, "-----BEGIN CODERHELM RELEASE ATTESTATION-----")
        text, _ = self.load("auto-release.yml")
        self.assertIn(ar.STABLE_BEGIN, text)
        self.assertIn(ar.STABLE_END, text)


class FollowUp(unittest.TestCase):
    """A beta skipped for the gap is released once the gap ends (beta-follow-up.yml)."""

    now = datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc)

    def record(self, due_in_minutes=-5):
        return {"commit": SHA, "skipped_at": "2026-12-04T11:18:00Z",
                "due": ar._iso(self.now + timedelta(minutes=due_in_minutes))}

    def run_plan(self, published):
        d = tempfile.mkdtemp()
        out, due = os.path.join(d, "out"), os.path.join(d, "due", "beta-due.json")
        real_plan, real_published = ar.git_plan, ar._published
        ar.git_plan = lambda repo, commit, channel, date: {"skip": False, "reason": "1 shipped file(s) changed", "tag": "v0.9.1-beta.%s" % date,
                                                           "previous": "v0.9.0-beta.20261204", "prs": [], "stable_tag": "v0.9.1"}
        ar._published = lambda repo: published
        try:
            rc = ar.main(["plan", "--repo", "o/r", "--mode", "beta", "--commit", SHA, "--min-gap-hours", "4", "--due-file", due,
                          "--notes-dir", os.path.join(d, "notes"), "--github-output", out])
        finally:
            ar.git_plan, ar._published = real_plan, real_published
        with open(out) as f:
            outputs = dict(line.split("=", 1) for line in f.read().splitlines())
        record = None
        if os.path.exists(due):
            with open(due) as f:
                record = json.load(f)
        return rc, outputs, record

    def test_a_skip_for_the_gap_records_when_it_is_due(self):
        last = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=1)
        rc, outputs, record = self.run_plan([last, None])
        self.assertEqual((rc, outputs["count"], outputs["releases"]), (0, "0", "[]"))
        # Due a minute after the gap ends, for the commit it skipped.
        want = ar._iso(last + timedelta(hours=4, minutes=1))
        self.assertEqual((record["commit"], record["due"], outputs["due"]), (SHA, want, want))
        self.assertIn("the follow-up at %s releases this" % want, outputs["summary"])
        # The same record, for the waiter the run starts.
        self.assertEqual(json.loads(outputs["due_record"]), record)

    def test_a_beta_past_the_gap_records_nothing(self):
        rc, outputs, record = self.run_plan([datetime.now(timezone.utc) - timedelta(hours=5)])
        self.assertEqual((rc, outputs["count"]), (0, "1"))
        self.assertIsNone(record)
        self.assertNotIn("due", outputs)
        self.assertNotIn("due_record", outputs)

    def test_the_record_is_due_a_minute_past_the_gap(self):
        last = self.now - timedelta(hours=3, minutes=42)
        rec = ar.skip_record(SHA, [last, None], self.now, 4)
        self.assertEqual(rec, {"commit": SHA, "skipped_at": "2026-12-04T15:00:00Z", "due": "2026-12-04T15:19:00Z"})
        self.assertIsNone(ar.due_at([None], 4))

    def test_a_due_skip_releases(self):
        asked = []
        r = ar.follow_up(self.record(), self.now, lambda c, since: asked.append((c, since)) or None)
        self.assertTrue(r["due"], r["reason"])
        self.assertEqual(asked, [(SHA, datetime(2026, 12, 4, 11, 18, tzinfo=timezone.utc))])

    def test_an_already_released_skip_does_nothing(self):
        r = ar.follow_up(self.record(), self.now, lambda c, since: "v0.9.1-beta.20261204")
        self.assertFalse(r["due"])
        self.assertIn("already released in v0.9.1-beta.20261204", r["reason"])

    def test_what_is_not_due_waits(self):
        never = lambda c, since: self.fail("not asked before the record is due")  # noqa: E731
        r = ar.follow_up(self.record(due_in_minutes=10), self.now, never)
        self.assertFalse(r["due"])
        self.assertIn("waits for the gap", r["reason"])
        self.assertFalse(ar.follow_up(None, self.now, never)["due"])
        self.assertFalse(ar.follow_up({"commit": "x", "due": "soon"}, self.now, never)["due"])
        # Long past its time: the nightly had its turn.
        self.assertIn("left to the nightly", ar.follow_up(self.record(due_in_minutes=-25 * 60), self.now, never)["reason"])
        # A run already queued or running plans again itself; a second would replace a queued one.
        r = ar.follow_up(self.record(), self.now, lambda c, since: None, busy=True)
        self.assertFalse(r["due"])
        self.assertIn("queued or running", r["reason"])

    def test_busy_is_asked_only_when_it_matters(self):
        never = lambda: self.fail("busy asked")  # noqa: E731
        self.assertFalse(ar.follow_up(self.record(due_in_minutes=10), self.now, lambda c, s: None, never)["due"])
        self.assertFalse(ar.follow_up(self.record(), self.now, lambda c, s: "v0.9.1-beta.20261204", never)["due"])
        self.assertTrue(ar.follow_up(self.record(), self.now, lambda c, s: None, lambda: False)["due"])
        r = ar.follow_up(self.record(), self.now, lambda c, s: None, lambda: True)
        self.assertEqual((r["due"], r["wait"]), (False, ar.POLL_SECONDS))

    def test_how_long_waiting_may_change_the_answer(self):
        rel = lambda c, s: None  # noqa: E731
        self.assertEqual(ar.follow_up(self.record(due_in_minutes=10), self.now, rel)["wait"], 600)
        # Final answers: due, released, unreadable, none, too old.
        self.assertIsNone(ar.follow_up(self.record(), self.now, rel)["wait"])
        self.assertIsNone(ar.follow_up(self.record(), self.now, lambda c, s: "v0.9.1-beta.20261204")["wait"])
        self.assertIsNone(ar.follow_up({"commit": "x"}, self.now, rel)["wait"])
        self.assertIsNone(ar.follow_up(None, self.now, rel)["wait"])
        self.assertIsNone(ar.follow_up(self.record(due_in_minutes=-25 * 60), self.now, rel)["wait"])

    class Clock:
        """A fake clock that sleeping moves forward."""

        def __init__(self, now):
            self.now, self.slept = now, []

        def __call__(self):
            return self.now

        def sleep(self, s):
            self.slept.append(s)
            self.now += timedelta(seconds=s)

    def test_the_waiter_sleeps_until_due_then_releases(self):
        clock = self.Clock(self.now)
        asked = []
        r = ar.wait_for_due(self.record(due_in_minutes=230), lambda c, s: asked.append(clock()) or None,
                            lambda: False, clock, clock.sleep, 330)
        self.assertEqual((r["due"], r["again"]), (True, False), r["reason"])
        # One sleep, to the minute it is due: never a schedule's half hour.
        self.assertEqual(clock.slept, [230 * 60])
        self.assertEqual(asked, [self.now + timedelta(minutes=230)])

    def test_the_waiter_waits_out_a_busy_release_run(self):
        clock = self.Clock(self.now)
        busy = iter([True, True, False])
        r = ar.wait_for_due(self.record(due_in_minutes=1), lambda c, s: None, lambda: next(busy), clock, clock.sleep, 330)
        self.assertTrue(r["due"], r["reason"])
        self.assertEqual(clock.slept, [60, ar.POLL_SECONDS, ar.POLL_SECONDS])

    def test_the_waiter_stops_once_the_commit_is_released(self):
        clock = self.Clock(self.now)
        answers = iter([None, "v0.9.1-beta.20261204"])
        r = ar.wait_for_due(self.record(), lambda c, s: next(answers), lambda: True, clock, clock.sleep, 330)
        self.assertEqual((r["due"], r["again"]), (False, False))
        self.assertIn("already released", r["reason"])
        self.assertEqual(clock.slept, [ar.POLL_SECONDS])

    def test_a_waiter_out_of_minutes_hands_over(self):
        clock = self.Clock(self.now)
        r = ar.wait_for_due(self.record(), lambda c, s: None, lambda: True, clock, clock.sleep, 5)
        self.assertEqual((r["due"], r["again"]), (False, True))
        # Never sleeps past its minutes.
        self.assertEqual(sum(clock.slept), 300)
        clock = self.Clock(self.now)
        r = ar.wait_for_due(self.record(due_in_minutes=400), lambda c, s: None, lambda: False, clock, clock.sleep, 330)
        self.assertEqual((r["due"], r["again"], clock.slept), (False, True, [330 * 60]))

    def test_the_waiter_command(self):
        d = tempfile.mkdtemp()
        rec, out = os.path.join(d, "rec.json"), os.path.join(d, "out")
        now = datetime.now(timezone.utc)
        with open(rec, "w") as f:
            json.dump({"commit": SHA, "skipped_at": ar._iso(now - timedelta(hours=4)), "due": ar._iso(now - timedelta(minutes=1))}, f)
        real = ar._released_in, ar._busy, ar.time.sleep
        ar._released_in, ar._busy = lambda repo, c, since: None, lambda repo: False
        ar.time.sleep = lambda s: self.fail("a due record never sleeps")
        try:
            self.assertEqual(ar.main(["follow-up", "--repo", "o/r", "--record", rec, "--wait-minutes", "330", "--github-output", out]), 0)
        finally:
            ar._released_in, ar._busy, ar.time.sleep = real
        with open(out) as f:
            lines = f.read().splitlines()
        self.assertIn("due=true", lines)
        self.assertIn("again=false", lines)

    def test_a_waiter_github_held_takes_no_time_of_its_own(self):
        d = tempfile.mkdtemp()
        rec, out = os.path.join(d, "rec.json"), os.path.join(d, "out")
        now = datetime.now(timezone.utc)
        with open(rec, "w") as f:
            json.dump({"commit": SHA, "skipped_at": ar._iso(now), "due": ar._iso(now + timedelta(hours=3))}, f)
        real, clock = (ar._busy, ar.time.sleep, ar.wait_for_due), self.Clock(now)
        ar._busy, ar.time.sleep = lambda repo: False, clock.sleep
        ar.wait_for_due = lambda r, rel, busy, _, sleep, minutes: real[2](r, rel, busy, clock, sleep, minutes)
        try:
            # (minutes since the run was started, seconds it sleeps here)
            for held, sleeps in ((16, 0), (None, 900), (5, 600)):
                clock.now, clock.slept = now, []
                since = [] if held is None else ["--since", ar._iso(now - timedelta(minutes=held))]
                open(out, "w").close()
                self.assertEqual(ar.main(["follow-up", "--repo", "o/r", "--record", rec, "--wait-minutes", "15",
                                          "--github-output", out] + since), 0)
                self.assertAlmostEqual(sum(clock.slept), sleeps, delta=5, msg=str(held))
                with open(out) as f:
                    self.assertIn("again=true", f.read().splitlines())
        finally:
            ar._busy, ar.time.sleep, ar.wait_for_due = real

    def test_follow_up_writes_its_answer(self):
        d = tempfile.mkdtemp()
        rec, out = os.path.join(d, "rec.json"), os.path.join(d, "out")
        with open(rec, "w") as f:
            json.dump({"commit": SHA, "skipped_at": ar._iso(datetime.now(timezone.utc)),
                       "due": ar._iso(datetime.now(timezone.utc) + timedelta(hours=1))}, f)
        self.assertEqual(ar.main(["follow-up", "--repo", "o/r", "--record", rec, "--github-output", out]), 0)
        with open(out) as f:
            self.assertIn("due=false", f.read().splitlines())

    def test_the_workflows(self):
        text, doc = Wiring.load("beta-follow-up.yml")
        on = doc.get("on", doc.get(True))
        self.assertEqual([s["cron"] for s in on["schedule"]], ["7,37 * * * *"])
        self.assertEqual(doc["permissions"], {})
        # A waiter (started with a record) and the backstop never cancel each other;
        # a newer waiter replaces an older one.
        self.assertEqual(doc["concurrency"]["group"],
                         "${{ inputs.record != '' && 'beta-follow-up-wait' || 'beta-follow-up' }}")
        self.assertTrue(doc["concurrency"]["cancel-in-progress"])
        self.assertEqual(on["workflow_dispatch"]["inputs"]["record"]["default"], "")
        due, start, again = doc["jobs"]["due"], doc["jobs"]["start"], doc["jobs"]["again"]
        self.assertEqual(due["permissions"], {"contents": "read", "actions": "read"})
        step = due["steps"][-1]
        self.assertIn("auto_release.py follow-up", step["run"])
        self.assertIn('--record "$RUNNER_TEMP/record.json" --wait-minutes "$WAIT"', step["run"])
        self.assertEqual(step["env"]["RECORD"], "${{ inputs.record }}")
        # GitHub holds a waiter, on no machine, for its environment's timer; the backstop checks at once.
        self.assertEqual(due["environment"], "${{ inputs.record != '' && 'beta-gap' || '' }}")
        self.assertIn('--since "$since"', step["run"])
        _, auto = Wiring.load("auto-release.yml")
        # Without the timer it sleeps itself, for a short while.
        wait = float(step["env"]["WAIT"])
        self.assertLessEqual(wait, 15)
        self.assertGreater(due["timeout-minutes"], wait)
        self.assertLessEqual(due["timeout-minutes"], 30)
        # No answer yet: a new waiter with the same record.
        self.assertEqual(again["if"], "success() && needs.due.outputs.again == 'true'")
        self.assertEqual(again["permissions"], {"actions": "write"})
        self.assertEqual(again["steps"][-1]["env"]["RECORD"], "${{ inputs.record }}")
        self.assertEqual(again["steps"][-1]["run"],
                         'gh workflow run beta-follow-up.yml -R "$GITHUB_REPOSITORY" --ref main -f record="$RECORD"')
        self.assertEqual(start["permissions"], {"actions": "write"})
        self.assertEqual(start["if"], "success() && needs.due.outputs.due == 'true'")
        # The same run a deploy starts, so the gap holds: never two betas within it.
        self.assertEqual(start["steps"][-1]["run"],
                         'gh workflow run auto-release.yml -R "$GITHUB_REPOSITORY" --ref main -f mode=beta-after-deploy')
        steps = auto["jobs"]["plan"]["steps"]
        plan = next(s for s in steps if s.get("id") == "plan")["run"]
        self.assertIn('[ "$gap" != 0 ] && args+=(--due-file "$RUNNER_TEMP/beta-due/beta-due.json")', plan)
        up = next(s for s in steps if (s.get("with") or {}).get("name") == ar.DUE_ARTIFACT)
        self.assertEqual(up["if"], "steps.plan.outputs.due != ''")
        self.assertEqual(up["with"]["path"], "${{ runner.temp }}/beta-due/beta-due.json")
        # The run that skipped starts the waiter itself, without sleeping in the "auto-release" group.
        self.assertEqual(auto["jobs"]["plan"]["outputs"]["due_record"], "${{ steps.plan.outputs.due_record }}")
        w = auto["jobs"]["wait"]
        self.assertEqual(w["needs"], "plan")
        self.assertEqual(w["if"], "${{ !cancelled() && needs.plan.result == 'success' && needs.plan.outputs.due_record != '' }}")
        self.assertEqual(w["permissions"], {"actions": "write"})
        self.assertLessEqual(w["timeout-minutes"], 5)
        self.assertEqual(w["steps"][-1]["env"]["RECORD"], "${{ needs.plan.outputs.due_record }}")
        self.assertEqual(w["steps"][-1]["run"],
                         'gh workflow run beta-follow-up.yml -R "$GITHUB_REPOSITORY" --ref main -f record="$RECORD"')


class WithGit(unittest.TestCase):
    """The plan against a real repository (no GitHub: the PR lookup finds none)."""

    def test_real_history(self):
        d = tempfile.mkdtemp()
        env = dict(os.environ, GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1", GIT_AUTHOR_NAME="M", GIT_AUTHOR_EMAIL="m@e",
                   GIT_COMMITTER_NAME="M", GIT_COMMITTER_EMAIL="m@e")

        def git(*a):
            return subprocess.run(["git", *a], cwd=d, env=env, check=True, capture_output=True, text=True).stdout.strip()

        def write(p, s):
            os.makedirs(os.path.dirname(os.path.join(d, p)), exist_ok=True)
            with open(os.path.join(d, p), "w") as f:
                f.write(s)

        git("init", "-q", "-b", "main")
        write("installer/package.json", '{"version": "0.7.0"}')
        git("add", "-A")
        git("commit", "-q", "-m", "start")
        git("tag", "-a", "v0.6.0", "-m", "v0.6.0")
        write("docs/a.md", "x")
        git("add", "-A")
        git("commit", "-q", "-m", "docs only")
        head = git("rev-parse", "HEAD")
        old, pulls = os.getcwd(), ar._merged_prs
        os.chdir(d)
        try:
            ar._merged_prs = lambda repo, since: []
            self.assertTrue(ar.git_plan("o/r", head)["skip"])
            write("services/x.rs", "fn main() {}")
            git("add", "-A")
            git("commit", "-q", "-m", "code")
            r = ar.git_plan("o/r", git("rev-parse", "HEAD"))
            self.assertEqual((r["skip"], r["tag"], r["previous"]), (False, "v0.7.0", "v0.6.0"))
            # Tonight's beta of that commit, with its stable statement in the tag message.
            code = git("rev-parse", "HEAD")
            r = ar.git_plan("o/r", code, "beta", "20261105")
            self.assertEqual((r["tag"], r["stable_tag"]), ("v0.7.0-beta.20261105", "v0.7.0"))
            git("tag", "-a", "v0.7.0-beta.20261105", "-m", "v0.7.0-beta.20261105\n\n%s\nAAAA\n%s" % (ar.STABLE_BEGIN, ar.STABLE_END))
            git("tag", "-a", "v0.6.1-beta.20261101", "-m", "from before promotion", "HEAD~1")
            self.assertTrue(ar.git_plan("o/r", code, "beta", "20261106")["skip"], "main didn't change since tonight's beta")
            real_release, real_blockers = ar._release, ar._blockers
            published = {"v0.7.0-beta.20261105": "2026-11-05T06:40:00Z", "v0.6.1-beta.20261101": "2026-11-01T06:40:00Z"}
            ar._release = lambda repo, tag: {"draft": False, "published_at": published[tag]}
            ar._blockers = lambda repo: []
            try:
                ev = {"v0.7.0-beta.20261105": [report()]}
                r = ar.git_promote("o/r", None, ev)
                self.assertEqual((r["skip"], r["tag"], r["beta"], r["commit"], r["previous"]), (False, "v0.7.0", "v0.7.0-beta.20261105", code, "v0.6.0"))
                r = ar.git_promote("o/r", None, {})
                self.assertTrue(r["skip"])
                self.assertIn("v0.7.0-beta.20261105: no live install has reported it installed", r["reason"])
                self.assertIn("v0.6.1-beta.20261101: its tag carries no signed statement", r["reason"])
            finally:
                ar._release, ar._blockers = real_release, real_blockers
        finally:
            os.chdir(old)
            ar._merged_prs = pulls


if __name__ == "__main__":
    unittest.main()
