//! The recorded streams, parsed as a run parses them: no outgoing string
//! ever carries a secret from a tool input, a tool output or Claude's text,
//! and the summaries are the ones the schema accepts.

use std::path::{Path, PathBuf};

use coderhelm_runner::stream::Parser;
use runner_api::progress::{self, BlockedClass, Event, Summary};

fn fixture(name: &str) -> String {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    std::fs::read_to_string(p).unwrap()
}

/// Every summary as it would be posted: redacted, then checked.
fn outgoing(name: &str) -> Vec<Summary> {
    let mut p = Parser::new(
        Path::new("/Users/priya/.coderhelm/work/run_412"),
        Path::new("/Users/priya"),
    );
    let mut out = Vec::new();
    for (i, line) in fixture(name).lines().enumerate() {
        for item in p.feed(line, 7) {
            let mut s = item.summary;
            progress::redact(&mut s);
            let e = Event {
                seq: i as u64 + 1,
                at: "2026-12-14T10:00:00Z".into(),
                summary: s.clone(),
            };
            assert_eq!(progress::check(&e), None, "{s:?}");
            out.push(s);
        }
    }
    out
}

const SECRETS: &[&str] = &[
    "ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5",
    "AKIAQWERTYUIOPASDFGH",
    "AKIAZXCVBNMASDFGHJKL",
    "Authorization",
    "example.org",
    ".env.local",
    ".aws",
    "GITHUB_TOKEN",
];

#[test]
fn no_secret_from_a_tool_input_ever_goes_out() {
    let all = outgoing("run_success.jsonl");
    let wire = serde_json::to_string(&all).unwrap();
    for s in SECRETS {
        assert!(!wire.contains(s), "{s} leaked: {wire}");
    }
    assert!(!wire.contains("postcode = props"), "file contents leaked");
}

#[test]
fn the_success_stream_becomes_the_expected_summaries() {
    let all = outgoing("run_success.jsonl");
    assert!(matches!(
        &all[0],
        Summary::Started {
            only_coderhelm_mcp: true,
            ..
        }
    ));
    assert!(all.contains(&Summary::Editing {
        paths: vec!["src/address/Form.tsx".into()],
        count: 1
    }));
    assert!(all.contains(&Summary::Tests {
        passed: 41,
        failed: 1,
        skipped: 0,
        framework: "jest".into(),
        ok: false
    }));
    assert!(all.contains(&Summary::Tests {
        passed: 42,
        failed: 0,
        skipped: 0,
        framework: "jest".into(),
        ok: true
    }));
    let blocked: Vec<_> = all
        .iter()
        .filter_map(|s| match s {
            Summary::Blocked {
                class, first_word, ..
            } => Some((*class, first_word.clone())),
            _ => None,
        })
        .collect();
    // One per denied call, though both the event and the result list it.
    assert_eq!(
        blocked,
        vec![
            (BlockedClass::Network, "curl".to_string()),
            (BlockedClass::Credential, String::new())
        ]
    );
    assert!(all
        .iter()
        .any(|s| matches!(s, Summary::Limit { status, .. } if status == "warning")));
    assert!(all
        .iter()
        .any(|s| matches!(s, Summary::ApiRetry { error, .. } if error == "overloaded")));
    assert!(all.iter().any(|s| matches!(
        s,
        Summary::Usage {
            output_tokens: 4100,
            turns: 14,
            ..
        }
    )));
    assert!(all
        .iter()
        .any(|s| matches!(s, Summary::ToolRunning { seconds: 30, .. })));
    assert!(all
        .iter()
        .any(|s| matches!(s, Summary::Check { ok: true, .. })));
}

#[test]
fn a_limit_stream_stops_with_its_reset() {
    let mut p = Parser::new(Path::new("/w"), Path::new("/h"));
    for l in fixture("run_limit.jsonl").lines() {
        p.feed(l, 1);
    }
    assert_eq!(p.limit_rejected.as_deref(), Some("2025-12-14T15:05:00Z"));
}

#[test]
fn the_stub_answers_like_claude() {
    let stub = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/stub_claude");
    let v = std::process::Command::new(&stub)
        .arg("--version")
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&v.stdout).contains("Claude Code"));
    let a = std::process::Command::new(&stub)
        .args(["auth", "status"])
        .output()
        .unwrap();
    assert!(a.status.success());
    let auth = coderhelm_runner::claude::parse_auth(true, &String::from_utf8_lossy(&a.stdout));
    assert_eq!(auth.kind, runner_api::AuthKind::OrgPlan);
}
