"""Tests for check_workflows.py, and the repository's own workflows against it.

Run: python3 -m unittest discover -s .github/scripts
"""

import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import check_workflows as cw  # noqa: E402

SHA = "11d5960a326750d5838078e36cf38b85af677262"


def wf(steps, on="push:\n  branches: [main]", top_permissions=True):
    perms = "permissions:\n  contents: read\n" if top_permissions else ""
    body = "\n".join(f"      {s}" for s in steps)
    return f"name: t\non:\n  {on.replace(chr(10), chr(10) + '  ')}\n{perms}jobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n{body}\n"


class Pins(unittest.TestCase):
    def test_sha_with_version_comment_passes(self):
        self.assertEqual(cw.check_text("w", wf([f"- uses: actions/checkout@{SHA} # v4.4.0"])), [])

    def test_tags_branches_and_short_shas_fail(self):
        for ref in ("actions/checkout@v4", "dtolnay/rust-toolchain@stable", "actions/checkout@11d5960", "actions/checkout@main"):
            p = cw.check_text("w", wf([f"- uses: {ref}"]))
            self.assertTrue(any("full commit SHA" in x for x in p), ref)

    def test_a_sha_needs_its_version_in_a_comment(self):
        p = cw.check_text("w", wf([f"- uses: actions/checkout@{SHA}"]))
        self.assertTrue(any("version it stands for" in x for x in p))

    def test_local_and_digest_pinned_docker_pass(self):
        self.assertEqual(cw.check_text("w", wf(["- uses: ./.github/actions/x", "- uses: docker://alpine@sha256:" + "a" * 64])), [])
        self.assertTrue(cw.check_text("w", wf(["- uses: docker://alpine:3"])))


GUARD = ("github.event.workflow_run.event == 'push' && "
         "github.event.workflow_run.head_repository.full_name == github.repository")


def wr(guard=GUARD, branches="[main]", checkout_with=None):
    w = f"\n        with:\n          ref: {checkout_with}" if checkout_with else ""
    return (
        "name: t\non:\n  workflow_run:\n    workflows: [CI]\n    types: [completed]\n"
        + (f"    branches: {branches}\n" if branches else "")
        + "permissions:\n  contents: read\njobs:\n  a:\n"
        + (f"    if: {guard}\n" if guard else "")
        + f"    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/checkout@{SHA} # v4.4.0{w}\n"
        + "  b:\n    needs: a\n    if: success()\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo b\n"
    )


class Triggers(unittest.TestCase):
    def test_pull_request_target_fails(self):
        p = cw.check_text("w", wf([f"- uses: actions/checkout@{SHA} # v4.4.0"], on="pull_request_target:\n  branches: [main]"))
        self.assertTrue(any("hands this repository's secrets" in x for x in p))

    def test_workflow_run_held_to_this_repositorys_main_passes(self):
        self.assertEqual(cw.check_text("w", wr()), [])

    def test_workflow_run_on_any_branch_fails(self):
        for branches in (None, "[main, release]", "['*']"):
            p = cw.check_text("w", wr(branches=branches))
            self.assertTrue(any("branches: [main]" in x for x in p), branches)

    def test_workflow_run_without_the_push_and_repository_guard_fails(self):
        # A fork's pull request from its own branch named main matches
        # branches: [main]; only the guard tells it apart.
        for guard in (None, "github.event.workflow_run.conclusion == 'success'",
                      "github.event.workflow_run.event == 'push'",
                      "github.event.workflow_run.head_repository.full_name == github.repository"):
            p = cw.check_text("w", wr(guard=guard))
            self.assertTrue(any("without an if: requiring" in x for x in p), guard)

    def test_workflow_run_never_checks_out_the_triggering_commit(self):
        for ref in ("${{ github.event.workflow_run.head_sha }}", "${{ github.event.workflow_run.head_branch }}"):
            p = cw.check_text("w", wr(checkout_with=ref))
            self.assertTrue(any("never the triggering run's commit" in x for x in p), ref)


class MergeQueue(unittest.TestCase):
    STEP = f"- uses: actions/checkout@{SHA} # v4.4.0"

    def test_a_pull_request_check_without_merge_group_fails(self):
        for on in ("pull_request:\n  branches: [main]", "pull_request:\n  types: [opened, synchronize]"):
            p = cw.check_text("w", wf([self.STEP], on=on))
            self.assertTrue(any("not on merge_group" in x for x in p), on)

    def test_merge_group_beside_it_passes(self):
        on = "pull_request:\n  branches: [main]\nmerge_group:\n  types: [checks_requested]"
        self.assertEqual(cw.check_text("w", wf([self.STEP], on=on)), [])

    def test_a_check_on_edits_only_needs_no_merge_group(self):
        on = "pull_request:\n  branches: [main]\n  types: [edited]"
        self.assertEqual(cw.check_text("w", wf([self.STEP], on=on)), [])
        self.assertEqual(cw.check_text("w", wf([self.STEP])), [])


class Scripts(unittest.TestCase):
    def test_untrusted_values_in_run_fail(self):
        for expr in ("${{ github.event.pull_request.title }}", "${{ github.head_ref }}", "${{ inputs.tag }}", "${{ github.event.inputs.tag || github.ref_name }}"):
            p = cw.check_text("w", wf([f'- run: echo "{expr}"']))
            self.assertTrue(any("pass it through env" in x for x in p), expr)

    def test_env_is_fine(self):
        steps = ["- env:", "    T: ${{ github.event.pull_request.title }}", '  run: echo "$T"']
        self.assertEqual(cw.check_text("w", wf(steps)), [])

    def test_permissions_are_required(self):
        p = cw.check_text("w", wf([f"- uses: actions/checkout@{SHA} # v4.4.0"], top_permissions=False))
        self.assertTrue(any("has no permissions" in x for x in p))


class ThisRepository(unittest.TestCase):
    def test_every_workflow_here_passes(self):
        root = pathlib.Path(__file__).resolve().parents[1] / "workflows"
        files, problems = cw.check_dir(root)
        self.assertGreater(len(files), 0)
        self.assertEqual(problems, [])


if __name__ == "__main__":
    unittest.main()


def jobs_wf(jobs):
    return "name: t\non: push\npermissions:\n  contents: read\njobs:\n" + jobs


class SkippedAncestor(unittest.TestCase):
    CHAIN = (
        "  evidence:\n    if: github.event_name == 'schedule'\n    runs-on: ubuntu-latest\n    steps: [{run: 'true'}]\n"
        "  plan:\n    needs: evidence\n    if: ${{ !cancelled() }}\n    runs-on: ubuntu-latest\n    steps: [{run: 'true'}]\n"
    )

    def test_a_bare_if_below_a_conditional_ancestor_fails(self):
        p = cw.check_text("w", jobs_wf(self.CHAIN + "  tag:\n    needs: plan\n    if: needs.plan.outputs.count != '0'\n    runs-on: ubuntu-latest\n    steps: [{run: 'true'}]\n"))
        self.assertTrue(any("job tag" in x and "evidence" in x for x in p), p)

    def test_not_cancelled_with_the_result_passes(self):
        cond = "${{ !cancelled() && needs.plan.result == 'success' && needs.plan.outputs.count != '0' }}"
        self.assertEqual(cw.check_text("w", jobs_wf(self.CHAIN + f"  tag:\n    needs: plan\n    if: {cond}\n    runs-on: ubuntu-latest\n    steps: [{{run: 'true'}}]\n")), [])

    def test_an_explicit_success_means_the_skip_and_passes(self):
        self.assertEqual(cw.check_text("w", jobs_wf(self.CHAIN + "  tag:\n    needs: plan\n    if: success() && needs.plan.outputs.count != '0'\n    runs-on: ubuntu-latest\n    steps: [{run: 'true'}]\n")), [])

    def test_no_conditional_ancestor_needs_no_status_function(self):
        jobs = (
            "  a:\n    runs-on: ubuntu-latest\n    steps: [{run: 'true'}]\n"
            "  b:\n    needs: a\n    if: github.ref == 'refs/heads/main'\n    runs-on: ubuntu-latest\n    steps: [{run: 'true'}]\n"
        )
        self.assertEqual(cw.check_text("w", jobs_wf(jobs)), [])
