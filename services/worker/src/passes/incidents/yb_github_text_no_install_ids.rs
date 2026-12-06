//! yb. CoderHelm opened a security pull request in a public repository
//! whose description linked every check to its Actions job (a 12-digit job
//! id in each address) and to CoderHelm's own run page (the run's ULID in
//! its address). The repository's public text guard failed the pull
//! request. The change itself could not work either: it added an npm
//! `overrides` entry for a package that ships inside its parent's tarball
//! (`inBundle` in the lockfile), which no override reaches, so the advisory
//! stayed open whatever the pull request did.
//!
//! Guarantee: every text CoderHelm sends to GitHub goes through
//! `common::outbound_text::scrub_payload` (the GitHub client's
//! `public_payload`, and each writer outside it), which takes out what the
//! guard flags: a link keeps its words, a bare address is said in words,
//! any other id is replaced. And a finding whose copy is bundled by its
//! parent gets no pull request: it says it waits on the parent's release.

use common::outbound_text::{is_clean, texts};
use common::security_fixes::{
    apply, bundled_wait, fixable, npm_lock_copies, plan_units, Finding, FindingState, Observation,
    SecurityConfig, Tier,
};
use serde_json::json;

const JOB: &str = "https://github.com/acme/web/actions/runs/31415926535/job/314159265358";
const RUN: &str = "https://app.example.com/runs/detail?id=01HZX3K9QW7E5R2T8Y4V6P1M0N";

#[test]
fn a_security_pull_request_reaches_github_without_install_ids() {
    let body = format!(
        "| Check | Result |\n|---|---|\n| Lint & Build (CI) | Failed: [log]({JOB}) |\n\nPlan, steps and logs: [the run page]({RUN}).\n\nOpened by CoderHelm · [run log]({RUN})"
    );
    for url in [
        "https://api.github.com/repos/acme/web/pulls",
        "https://api.github.com/repos/acme/web/pulls/12",
        "https://api.github.com/repos/acme/web/issues/12/comments",
    ] {
        let sent = crate::clients::github::public_payload(
            7,
            url,
            &json!({"title": "Update 1 package to fix 1 security advisory", "body": body}),
        );
        for t in texts(&sent) {
            assert!(is_clean(&t), "{url}: {t}");
        }
        assert!(sent["body"].as_str().unwrap().contains("Failed: log |"));
    }
}

#[test]
fn a_bundled_copy_gets_a_wait_not_a_pull_request() {
    let lock = json!({
        "lockfileVersion": 3,
        "packages": {
            "": {"dependencies": {"cloud-kit": "^2.278.0"}},
            "node_modules/cloud-kit": {"version": "2.278.0", "dependencies": {"glob-match": "^11.0.9"}},
            "node_modules/cloud-kit/node_modules/glob-match": {"version": "11.0.9", "inBundle": true}
        }
    });
    let copy = npm_lock_copies(&lock)
        .into_iter()
        .find(|c| c.name == "glob-match")
        .unwrap();
    assert_eq!(copy.bundled_in.as_deref(), Some("cloud-kit"));

    let now = chrono::Utc::now();
    let o = Observation {
        repo: "acme/web".into(),
        manifest: "infra/package-lock.json".into(),
        ecosystem: "npm".into(),
        package: "glob-match".into(),
        version: "11.0.9".into(),
        path: copy.path.clone(),
        bundled_in: copy.bundled_in.clone(),
        ..Default::default()
    };
    let start = Finding {
        id: "mm".into(),
        repo: "acme/web".into(),
        manifest: "infra/package-lock.json".into(),
        ecosystem: "npm".into(),
        package: "glob-match".into(),
        version: "11.0.9".into(),
        fixed_version: Some("11.0.10".into()),
        tier: Some(Tier::P3),
        due_at: "2027-01-01T00:00:00Z".into(),
        ..Default::default()
    };
    let (f, st, _) = apply(Some((start, FindingState::default())), &o, now);
    let cfg = SecurityConfig::default();
    assert!(!fixable(&f, &st, &cfg, now));
    assert!(plan_units(&[(f.clone(), st)], &cfg, now).is_empty());
    let wait = bundled_wait(&f).unwrap();
    assert!(wait.starts_with("Waits on cloud-kit"), "{wait}");
    assert!(wait.contains("11.0.10 or later"), "{wait}");
}
