//! wl. Every dashboard change reached installs only after someone ran
//! `scripts/bump-dashboard.sh` by hand, committed the new pin signed,
//! opened a pull request and merged it. When nobody did, merged dashboard
//! fixes sat on the dashboard's main and no release carried them.
//!
//! Guarantees: `.github/workflows/dashboard-pin.yml` runs on a schedule (and
//! by hand) from main only, with the least permissions it needs; it pins the
//! newest commit of the dashboard's main whose own checks all passed, and
//! only one ahead of the current pin; it keeps exactly one pull request,
//! from one fixed branch, updated in place; the commit is made through
//! GitHub's API with no author or signature of its own, so GitHub signs it
//! verified, and the branch never moves to an unverified one; the pull
//! request is labelled `ch-review`, so CoderHelm reviews and merges it;
//! and when the workflow's own token pushed it, CI is started explicitly.

const WORKFLOW: &str = include_str!("../../../../../.github/workflows/dashboard-pin.yml");
const SCRIPT: &str = include_str!("../../../../../.github/scripts/dashboard_pin.py");
const CI: &str = include_str!("../../../../../.github/workflows/ci.yml");

/// The lines between `key:` at `indent` spaces and the next line indented
/// at most that much.
fn block(text: &'static str, key: &str, indent: usize) -> &'static str {
    let head = format!("\n{}{key}:", " ".repeat(indent));
    let start = text.find(&head).unwrap_or_else(|| panic!("{key}")) + 1;
    let rest = &text[start..];
    let end = rest
        .match_indices('\n')
        .map(|(i, _)| i + 1)
        .find(|&i| {
            let line = &rest[i..];
            let lead = line.len() - line.trim_start_matches(' ').len();
            !line.trim().is_empty() && lead <= indent
        })
        .unwrap_or(rest.len());
    &rest[..end]
}

#[test]
fn it_runs_on_its_own_from_main_with_least_permissions() {
    let on = block(WORKFLOW, "on", 0);
    assert!(on.contains("  schedule:"), "{on}");
    assert!(on.contains("  workflow_dispatch:"), "{on}");
    for untrusted in ["pull_request", "workflow_run", "push:"] {
        assert!(!on.contains(untrusted), "{untrusted} in {on}");
    }
    assert!(
        WORKFLOW.contains("\npermissions: {}\n"),
        "nothing by default"
    );
    let job = block(WORKFLOW, "pin", 2);
    assert!(
        job.contains("    if: github.ref == 'refs/heads/main'"),
        "{job}"
    );
    let perms = block(job, "permissions", 4);
    let granted: Vec<&str> = perms
        .lines()
        .skip(1)
        .map(|l| l.trim().split(" #").next().unwrap_or(""))
        .collect();
    assert_eq!(
        granted,
        ["contents: write", "pull-requests: write", "actions: write"],
        "{perms}"
    );
    assert!(job.contains("persist-credentials: false"), "{job}");
}

#[test]
fn it_pins_only_a_green_commit_ahead_of_the_pin() {
    assert!(SCRIPT.contains("GREEN = {\"success\", \"neutral\", \"skipped\"}"));
    assert!(SCRIPT.contains("if not check_runs:\n        return \"pending\""));
    assert!(SCRIPT.contains("commits?sha=main"), "main's commits only");
    assert!(SCRIPT.contains("if status != \"ahead\":"));
}

#[test]
fn one_pull_request_one_branch_labelled_for_coderhelm() {
    assert!(SCRIPT.contains("BRANCH = \"dashboard-pin\""));
    assert!(SCRIPT.contains("LABEL = \"ch-review\""));
    assert!(SCRIPT.contains("/pulls?state=open&base=main&head={owner}:{BRANCH}"));
    assert!(
        SCRIPT.contains("{\"sha\": sha, \"force\": True}"),
        "updated in place"
    );
    assert!(WORKFLOW.contains("group: dashboard-pin\n  cancel-in-progress: false"));
}

#[test]
fn the_commit_is_signed_by_github_and_checked_verified() {
    let commit = SCRIPT
        .split("def commit(")
        .nth(1)
        .and_then(|s| s.split("\n    def ").next())
        .expect("commit");
    assert!(commit.contains("\"/git/commits\""), "made through the API");
    for own in ["\"author\"", "\"committer\"", "\"signature\""] {
        assert!(!commit.contains(own), "{own} would leave it unsigned");
    }
    let check = commit.find("get(\"verified\")").expect("verified check");
    assert!(check < commit.find("return made[\"sha\"]").unwrap());
    let run = SCRIPT.split("def run(").nth(1).expect("run");
    assert!(
        run.find("self.commit(").unwrap() < run.find("/git/refs").unwrap(),
        "the branch moves only after the verified commit"
    );
}

#[test]
fn ci_runs_on_the_pin_whichever_token_pushed_it() {
    let job = block(WORKFLOW, "pin", 2);
    assert!(job.contains("if: vars.DASHBOARD_PIN_APP_CLIENT_ID != ''"));
    assert!(job.contains("GH_TOKEN: ${{ steps.app.outputs.token || github.token }}"));
    assert!(job.contains("python3 .github/scripts/dashboard_pin.py --dispatch-ci"));
    assert!(SCRIPT.contains("/actions/workflows/ci.yml/dispatches"));
    assert!(block(CI, "on", 0).contains("  workflow_dispatch:\n"));
}
