//! wo. The hosted deploy ran only on a 10-minute schedule, and GitHub
//! dropped most of those runs: merges sat on main undeployed for hours
//! until someone started the deploy by hand. Then a self-host release's
//! build lost its runner partway through (the step never finished and left
//! no logs), the Release run failed after a long wait, and nothing ran it
//! again, so the release stopped until someone did. And a deploy never
//! published a beta: betas came only from a nightly schedule GitHub could
//! drop, so deployed work waited up to a day, or longer, for installs.
//!
//! Guarantees: the deploy starts on the push to main, and deploys only a
//! commit this repository's merge queue tested (CI's merge-queue run of
//! exactly that commit passed; a commit that went around the queue has no
//! such run and never ships) that is still main's head, so a burst of
//! merges deploys once, the newest head; the schedule stays as a fallback
//! and the run by hand stays; deploys are still serialized and never
//! cancelled. The
//! release's Build job fails a hang within the hour, and a Release run
//! that GitHub's infrastructure ended is run again once, while a build step
//! that failed is never retried. Each deploy that shipped something cuts a
//! beta of the commit it deployed, in its own run, at most one per gap
//! since the newest release, so a burst of deploys makes one beta; the
//! nightly stays as the fallback and promotion is unchanged.

const DEPLOY: &str = include_str!("../../../../../.github/workflows/deploy.yml");
const GATE: &str = include_str!("../../../../../.github/scripts/deploy_gate.py");
const AUTO: &str = include_str!("../../../../../.github/workflows/auto-release.yml");
const RELEASE: &str = include_str!("../../../../../.github/workflows/release.yml");
const WAIT: &str = include_str!("../../../../../.github/scripts/release_wait.py");
const CHECK: &str = include_str!("../../../../../.github/scripts/check_workflows.py");
const REUSE: &str = include_str!("../../../../../.github/scripts/rust-build-reuse.sh");
const MAIN_CI: &str = include_str!("../../../../../.github/scripts/main_ci.py");
const PLAN: &str = include_str!("../../../../../.github/scripts/auto_release.py");

/// The lines from `  name:` (a job, two spaces in) to the next job.
fn job(text: &'static str, name: &str) -> &'static str {
    let head = format!("\n  {name}:\n");
    let start = text.find(&head).unwrap_or_else(|| panic!("job {name}")) + 1;
    let rest = &text[start..];
    let end = rest
        .match_indices('\n')
        .map(|(i, _)| i + 1)
        .find(|&i| {
            let line = &rest[i..];
            line.starts_with("  ") && !line.starts_with("   ")
        })
        .unwrap_or(rest.len());
    &rest[..end]
}

#[test]
fn the_deploy_follows_the_push_to_main_with_the_schedule_as_fallback() {
    assert!(
        DEPLOY.contains("on:\n  push:\n    branches: [main]\n"),
        "the deploy starts when a commit lands on main"
    );
    assert!(DEPLOY.contains("  schedule:\n    - cron: \"*/10 * * * *\"\n"));
    assert!(DEPLOY.contains("  workflow_dispatch:\n"));
    assert!(
        DEPLOY.contains("concurrency:\n  group: deploy\n  cancel-in-progress: false\n"),
        "serialized, never cancelling a live deploy"
    );
}

#[test]
fn only_this_repositorys_queue_tested_commits_deploy() {
    let gate = job(DEPLOY, "gate");
    assert!(gate.contains("run: python3 .github/scripts/deploy_gate.py"));
    assert!(
        gate.contains("main_ci.py \"$COMMIT\" --wait"),
        "and CI passed on it: {gate}"
    );
    assert!(gate.contains("COMMIT: ${{ github.sha }}"), "{gate}");
    // The verdict is CI's merge-queue run of exactly this commit, on a
    // queue branch of main in this repository.
    assert!(MAIN_CI.contains("and r.get(\"event\") == \"merge_group\""));
    assert!(MAIN_CI.contains("and (r.get(\"head_branch\") or \"\").startswith(QUEUE_BRANCH)"));
    assert!(MAIN_CI.contains("QUEUE_BRANCH = \"gh-readonly-queue/main/\""));
    assert!(MAIN_CI.contains("and (r.get(\"head_repository\") or {}).get(\"full_name\") == repo"));
    assert!(MAIN_CI.contains("and r.get(\"head_sha\") == sha"));
    // A commit that went around the queue is absent, never green.
    assert!(MAIN_CI.contains("return \"absent\""));
    assert!(MAIN_CI.contains("return 0 if result == \"green\" else 1"));
    // Only a push to main, the schedule or a run by hand start a deploy.
    assert!(GATE.contains("EVENTS = (\"push\", \"schedule\", \"workflow_dispatch\")"));
    assert!(!DEPLOY.contains("workflow_run"));
    // The build it ships is the queue's, checked: ci.yml, a queue branch of
    // main in this repository, this commit, its attestation.
    assert!(REUSE.contains("select(.path == \\\".github/workflows/ci.yml\\\" and .event == \\\"merge_group\\\" and (.head_branch | startswith(\\\"gh-readonly-queue/main/\\\")) and .head_repository.full_name == \\\"$repo\\\" and .conclusion == \\\"success\\\")"));
    assert!(REUSE.contains("--signer-workflow \"$repo/.github/workflows/ci.yml\""));
    assert!(REUSE.contains("--source-digest \"$commit\""));
    assert!(CHECK.contains("FORBIDDEN_TRIGGERS = {\"pull_request_target\"}"));
    assert!(CHECK.contains("problems += _workflow_run(name, doc, jobs)"));
}

#[test]
fn a_burst_of_merges_deploys_once_the_newest_head() {
    // An older commit's push run skips once main moved on: the newest
    // commit's own push run deploys it.
    assert!(GATE.contains("if event == \"push\" and main_head and main_head != sha:"));
    // A run that skipped also succeeded: what was deployed is read from the
    // CDK Deploy job, so a skip never hides an undeployed head.
    assert!(GATE.contains("DEPLOY_JOB = \"CDK Deploy\""));
    assert!(GATE.contains("if last_deployed and last_deployed == sha:"));
    // The releases and the build reuse count the new trigger's deploys.
    assert!(AUTO.contains("(.event == \\\"push\\\" or .event == \\\"schedule\\\""));
    assert!(REUSE.contains("(.event == \\\"push\\\" or .event == \\\"schedule\\\""));
}

#[test]
fn a_lost_runner_is_retried_once_and_a_failed_build_never() {
    let wait = job(AUTO, "release-run");
    assert!(wait.contains("actions: write"), "{wait}");
    assert!(!wait.contains("environment:"), "no release secrets: {wait}");
    assert!(wait.contains("python3 .github/scripts/release_wait.py \"$TAG\" \"$COMMIT\""));
    assert!(job(AUTO, "publish").contains("needs: [plan, tag, release-run]"));
    assert!(WAIT.contains("/rerun-failed-jobs\", method=\"POST\""));
    assert!(
        WAIT.contains("if kind != \"infra\" or retried or attempt > 1:"),
        "once, and only for infrastructure"
    );
    assert!(WAIT.contains("lost communication with the server"));
    assert!(WAIT.contains("return \"build\", f\"{name}: \\\"{failed[0]}\\\" failed\""));
    let build = job(RELEASE, "build");
    assert!(build.contains("    timeout-minutes: 60\n"), "{build}");
}

#[test]
fn a_deploy_starts_a_beta_at_most_once_per_gap() {
    let release = job(DEPLOY, "release");
    assert!(release.contains("needs: [gate, deploy]"), "{release}");
    assert!(
        release.contains("if: success() && needs.gate.outputs.changed == 'true'"),
        "only after a deploy that ran: {release}"
    );
    // The beta of the commit this run deployed, in this run.
    assert!(release.contains("uses: ./.github/workflows/auto-release.yml"));
    assert!(release.contains("commit: ${{ github.sha }}"));
    assert!(release.contains(
        "mode: ${{ (github.event_name == 'workflow_dispatch' && inputs.stable_release) && 'stable' || 'beta-after-deploy' }}"
    ));
    assert!(release.contains("actions: write"), "{release}");
    assert!(AUTO.contains("options: [promote, beta, stable, beta-after-deploy]"));
    assert!(AUTO.contains("  BETA_GAP_HOURS: \"4\"\n"));
    assert!(AUTO.contains("[ \"$MODE\" = beta-after-deploy ] && gap=\"$BETA_GAP_HOURS\""));
    assert!(AUTO.contains("--min-gap-hours \"$gap\""));
    assert!(PLAN.contains("published = _published(a.repo)\n"));
    assert!(PLAN.contains("wait = too_soon(published, now, a.min_gap_hours)"));
    // The nightly stays, and promotion is untouched.
    assert!(AUTO.contains("    - cron: \"17 6 * * *\"\n"));
    assert!(AUTO.contains("    - cron: \"17 10 * * *\"\n"));
}
