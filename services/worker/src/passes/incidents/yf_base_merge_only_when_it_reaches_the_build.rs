//! yf. On acme/web, a repository without a merge queue, the auto-merge gate
//! merged the base into an approved, green pull request every time the base
//! had moved. Most of those base changes touched nothing the pull request
//! built with, yet each push restarted CI on the critical path, and while the
//! base kept moving the pull request merged late or not at all.
//!
//! Guarantee: the base's new files are read against the head. The base is
//! merged in, and CI runs on that commit before any merge, only when they
//! reach what the head builds (its files, packages built together with
//! them, workspace-level files, lockfiles, the toolchain, CI config, or
//! anything unreadable), at most once per settle window and once the pull
//! request is otherwise ready. Otherwise the head merges as it is, at that
//! exact head and only while the base is at the tip that was read.

use std::collections::BTreeMap;

use super::fixture::fn_src;
use crate::passes::await_merge::{base_clear_line, base_reach_line, settle_line, Mark};
use crate::passes::base_change::{judge, settle_wait, Inputs, Reach, BASE_MERGE_SETTLE_SECS};

/// acme/web: crates `ledger` and `api` (which builds with `ledger`) and
/// `mailer` in `services/`, the npm workspace `web/`.
fn manifests() -> BTreeMap<String, String> {
    [
        (
            "services/Cargo.toml",
            "[workspace]\nmembers = [\"ledger\", \"api\", \"mailer\"]\n",
        ),
        (
            "services/ledger/Cargo.toml",
            "[package]\nname = \"ledger\"\n",
        ),
        (
            "services/api/Cargo.toml",
            "[package]\nname = \"api\"\n\n[dependencies]\nledger = { path = \"../ledger\" }\n",
        ),
        (
            "services/mailer/Cargo.toml",
            "[package]\nname = \"mailer\"\n",
        ),
        (
            "web/package.json",
            r#"{"name": "acme-web", "workspaces": ["app"], "engines": {"node": ">=20"}}"#,
        ),
        ("web/app/package.json", r#"{"name": "@acme/app"}"#),
    ]
    .iter()
    .map(|(p, t)| (p.to_string(), t.to_string()))
    .collect()
}

/// The pull request: a change to the api's refunds, with its docs page.
const PR: [&str; 2] = ["services/api/src/refunds.rs", "docs/refunds.md"];

fn reach(incoming: &[&str]) -> Vec<Reach> {
    judge(&Inputs {
        pr_files: PR.iter().map(|s| s.to_string()).collect(),
        incoming: incoming.iter().map(|s| s.to_string()).collect(),
        manifests: Some(manifests()),
        ci_text: vec!["      - run: bash scripts/ci/lint.sh\n".into()],
    })
}

#[test]
fn a_base_change_that_never_meets_the_build_merges_the_head_as_it_is() {
    // Main moved in the mailer, the web app and the docs: nothing the api's
    // change builds with.
    assert!(reach(&[
        "services/mailer/src/digest.rs",
        "web/app/src/page.tsx",
        "docs/billing.md",
        "README.md",
    ])
    .is_empty());
    // The gate merges the head as it is, at the base tip it read; the merge
    // call sends the head commit, so a moved head is refused.
    let merge = fn_src(include_str!("../await_merge.rs"), "async fn merge(");
    assert!(merge.contains("judged.as_deref(),"));
    assert!(
        merge.find("base_clear_line(base, &tip)").unwrap()
            < merge.find("judged = Some(tip)").unwrap()
    );
    let client = include_str!("../../clients/github.rs");
    let call = &client[client.find("pub async fn merge_pull_request(").unwrap()..];
    let call = &call[..call.find("async fn guard_refusal(").unwrap()];
    assert!(call.contains("\"sha\": sha,"));
    assert!(call.contains("t == base_tip"));
    let (mark, line) = base_clear_line("main", "d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0");
    assert_eq!(mark, Mark::Done);
    assert!(line.contains("(to d1e2f3a)"), "{line}");
    assert!(
        line.contains("merged as it is, without bringing `main` in"),
        "{line}"
    );
    // A base that moved again after it was read is read again.
    assert!(merge.contains("MergeOutcome::BaseMoved(base) if judged.is_some() =>"));
}

#[test]
fn a_base_change_that_can_reach_the_build_is_merged_in_and_checked_first() {
    for (incoming, expect) in [
        (
            "services/api/src/refunds.rs",
            Reach::OwnFile("services/api/src/refunds.rs".into()),
        ),
        (
            "services/ledger/src/entry.rs",
            Reach::Package {
                file: "services/ledger/src/entry.rs".into(),
                package: "services/ledger".into(),
            },
        ),
        (
            "services/Cargo.toml",
            Reach::Workspace {
                file: "services/Cargo.toml".into(),
                root: "services".into(),
            },
        ),
        (
            "services/Cargo.lock",
            Reach::Lockfile("services/Cargo.lock".into()),
        ),
        (
            "rust-toolchain.toml",
            Reach::Toolchain("rust-toolchain.toml".into()),
        ),
        (
            ".github/workflows/ci.yml",
            Reach::CiConfig(".github/workflows/ci.yml".into()),
        ),
        (
            "scripts/ci/lint.sh",
            Reach::CiConfig("scripts/ci/lint.sh".into()),
        ),
    ] {
        assert_eq!(reach(&[incoming]), vec![expect], "{incoming}");
    }
    // Manifests that can't be read: every base change counts.
    let blind = judge(&Inputs {
        pr_files: PR.iter().map(|s| s.to_string()).collect(),
        incoming: vec!["web/app/src/page.tsx".into()],
        manifests: None,
        ci_text: vec![],
    });
    assert!(!blind.is_empty());

    // The gate names what reached the build, and brings the base in.
    let merge = fn_src(include_str!("../await_merge.rs"), "async fn merge(");
    let moved = &merge[merge.find("MergeOutcome::BaseMoved(base) =>").unwrap()..];
    let at = |needle: &str| moved.find(needle).unwrap_or_else(|| panic!("{needle}"));
    assert!(at("base_reach_line(&base, &reach)") < at("keep_current("));
    // A read that fails is never "can't reach".
    assert!(merge.contains("couldn't be read"));
    let (mark, line) = base_reach_line(
        "main",
        &[Reach::Lockfile("services/Cargo.lock".into()).words()],
    );
    assert_eq!(mark, Mark::Waiting);
    assert!(line.contains("`services/Cargo.lock`, a lockfile"), "{line}");
}

#[test]
fn the_base_comes_in_at_most_once_a_settle_window_and_only_when_ready() {
    let merged_in_at = 2_000_000;
    // Merged in moments ago: the gate waits out the window, reading again on
    // its own timer, before it brings the base in again.
    let left = settle_wait(Some(merged_in_at), merged_in_at + 120).unwrap();
    assert_eq!(left, BASE_MERGE_SETTLE_SECS - 120);
    assert_eq!(
        settle_wait(Some(merged_in_at), merged_in_at + BASE_MERGE_SETTLE_SECS),
        None
    );
    let merge = fn_src(include_str!("../await_merge.rs"), "async fn merge(");
    let moved = &merge[merge.find("MergeOutcome::BaseMoved(base) =>").unwrap()..];
    let at = |needle: &str| moved.find(needle).unwrap_or_else(|| panic!("{needle}"));
    assert!(at("settle_wait(record.base_merge_at, now)") < at("keep_current("));
    assert!(at("return Ok(Next::Watch)") < at("keep_current("));
    let (mark, line) = settle_line("main", left);
    assert_eq!(mark, Mark::Waiting);
    assert!(line.contains("merges `main` in again in about"), "{line}");
    // Each base merge is stamped for the next window.
    let record = fn_src(
        include_str!("../await_merge.rs"),
        "async fn record_base_merge(",
    );
    assert!(record.contains("base_merge_at = :t"));
    // Only once the pull request is otherwise ready: a moved base is read
    // in the merge, which runs only when the gate decided to merge (both
    // keys in, CI green).
    let eval = fn_src(include_str!("../await_merge.rs"), "async fn evaluate(");
    let ready = &eval[eval.find("Action::Merge => {").unwrap()..];
    assert!(ready.contains("merge("));
}
