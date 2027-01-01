//! Every DynamoDB projection the gateway builds, checked the way DynamoDB
//! checks it: no attribute twice, no path inside another, no placeholder
//! without a name.
//!
//! A projection built from a shared list and a few more names once named
//! `waiting_on` twice after the shared list gained it; DynamoDB refused
//! every Chat lookup of runs, tickets and pull requests with "Two document
//! paths overlap". The lists below are walked as written (a name twice
//! fails, even though `Projection::of` keeps it once), the projections as
//! built, and every literal projection in the sources. A source file that
//! builds a projection some other way must be added to [`BUILT`].
//!
//! The lookups themselves run against the AWS stand-in
//! (`crate::fake_aws`), which refuses an overlapping projection as
//! DynamoDB does.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use common::dynamo_projection::{check, repeated, Projection};
use serde_json::json;

use crate::fake_aws;

/// Every attribute list the gateway turns into a projection, by name.
fn lists() -> Vec<(&'static str, Vec<&'static str>)> {
    vec![
        (
            "run_search::LIST_ATTRS",
            super::run_search::LIST_ATTRS.to_vec(),
        ),
        (
            "local_runs::place::ATTRS",
            common::local_runs::place::ATTRS.to_vec(),
        ),
        (
            "chat_work_runs::projection_attrs",
            super::chat_work_runs::projection_attrs(),
        ),
        (
            "chat_work_needs::run_attrs",
            super::chat_work_needs::run_attrs(),
        ),
        ("search::RUN_ATTRS", super::search::RUN_ATTRS.to_vec()),
        ("search::REVIEW_ATTRS", super::search::REVIEW_ATTRS.to_vec()),
        ("search::LIVE_ATTRS", super::search::LIVE_ATTRS.to_vec()),
        (
            "search::RELEASE_ATTRS",
            super::search::RELEASE_ATTRS.to_vec(),
        ),
        ("search::PLAN_ATTRS", super::search::PLAN_ATTRS.to_vec()),
        (
            "security::SPEND_ATTRS",
            super::security::SPEND_ATTRS.to_vec(),
        ),
        (
            "security::TRIAGE_ATTRS",
            super::security::TRIAGE_ATTRS.to_vec(),
        ),
        ("security::DEPS_ATTRS", super::security::DEPS_ATTRS.to_vec()),
        ("analytics::run_attrs", super::analytics::run_attrs(true)),
        (
            "local_runs::steer::ROW_FIELDS",
            super::local_runs::steer::ROW_FIELDS.to_vec(),
        ),
        (
            "local_runs::steer::ROW_FIELDS with run_now::FIELDS",
            super::local_runs::steer::fields(true),
        ),
    ]
}

/// Source files (under `src/`) that pass `.projection_expression(` a
/// built projection rather than a literal; each builds it from a list in
/// [`lists`] through `Projection::of`, or (`admin.rs`) is handed a literal.
const BUILT: &[&str] = &[
    "routes/admin.rs",
    "routes/analytics.rs",
    "routes/api.rs",
    "routes/chat_work_needs.rs",
    "routes/chat_work_runs.rs",
    "routes/local_runs/steer.rs",
    "routes/run_places.rs",
    "routes/search.rs",
    "routes/security.rs",
];

#[test]
fn no_list_names_an_attribute_twice_and_every_projection_passes_dynamodbs_check() {
    let mut bad = Vec::new();
    for (name, attrs) in lists() {
        let twice = repeated(attrs.iter().copied());
        if !twice.is_empty() {
            bad.push(format!("{name} names {twice:?} more than once"));
        }
        let p = Projection::of(attrs.iter().copied());
        if let Err(e) = check(&p.expression, &p.names) {
            bad.push(format!("{name}: {e}"));
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            rust_files(&p, out);
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
}

/// What follows each `.projection_expression(`: `Some(literal)` for a
/// string literal (adjacent pieces joined), `None` for anything else.
fn projection_args(src: &str) -> Vec<(usize, Option<String>)> {
    // Spelled in two pieces so this reader never finds itself.
    let call = concat!(".projection", "_expression(");
    let mut out = Vec::new();
    let mut from = 0;
    while let Some(at) = src[from..].find(call) {
        let start = from + at + call.len();
        from = start;
        let line = src[..start].matches('\n').count() + 1;
        let rest = src[start..].trim_start();
        let Some(body) = rest.strip_prefix('"') else {
            out.push((line, None));
            continue;
        };
        let b = body.as_bytes();
        let mut lit = String::new();
        let mut i = 0;
        while i < b.len() && b[i] != b'"' {
            if b[i] == b'\\' {
                // A line continuation drops the newline and the indent.
                if b.get(i + 1) == Some(&b'\n') {
                    i += 2;
                    while i < b.len() && b[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    continue;
                }
                i += 2;
                continue;
            }
            lit.push(b[i] as char);
            i += 1;
        }
        out.push((line, Some(lit)));
    }
    out
}

#[test]
fn every_projection_in_the_gateways_sources_passes_dynamodbs_check() {
    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src_dir, &mut files);
    let mut literals = 0;
    let mut bad = Vec::new();
    let mut built_seen = Vec::new();
    for f in &files {
        let rel = f
            .strip_prefix(&src_dir)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let src = std::fs::read_to_string(f).unwrap();
        // This file holds the walk itself, and a projection made to be refused.
        if rel == "routes/projection_walk.rs" {
            continue;
        }
        for (line, arg) in projection_args(&src) {
            match arg {
                Some(lit) => {
                    literals += 1;
                    // A `#name` stands for a distinct attribute of its own name.
                    let names: HashMap<String, String> =
                        common::dynamo_projection::placeholders_in(&lit)
                            .into_iter()
                            .map(|p| (p.clone(), p))
                            .collect();
                    if let Err(e) = check(&lit, &names) {
                        bad.push(format!("{rel}:{line}: {e}"));
                    }
                }
                None if BUILT.contains(&rel.as_str()) => built_seen.push(rel.clone()),
                None => bad.push(format!(
                    "{rel}:{line}: a projection built in code; build it with \
                     common::dynamo_projection::Projection::of, add its list to \
                     projection_walk::lists and the file to BUILT"
                )),
            }
        }
    }
    assert!(
        literals > 40,
        "the literal projections were read ({literals})"
    );
    for f in BUILT {
        assert!(
            built_seen.iter().any(|s| s == f),
            "{f} no longer builds a projection: take it out of BUILT"
        );
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn the_reader_joins_a_literal_split_over_lines() {
    let call = concat!(".projection", "_expression(");
    let src = format!("q{call}\"a, b, \\\n        c\").x();\nq{call}&p.expression)");
    assert_eq!(
        projection_args(&src),
        vec![(1, Some("a, b, c".to_string())), (3, None)]
    );
}

const TEAM: &str = "TEAM#fernway";

fn put_run(f: &fake_aws::Fake, run_id: &str, status: &str, ticket: &str, title: &str) {
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(run_id)),
            ("status", json!(status)),
            ("ticket_source", json!("jira")),
            ("ticket_id", json!(ticket)),
            ("title", json!(title)),
            ("repo", json!("fernway/shop")),
            ("created_at", json!(chrono::Utc::now().to_rfc3339())),
            ("waiting_on", json!("review")),
        ],
    );
}

/// The incident, replayed: Chat looks a run up by ticket, by title and
/// by status, and counts the team's runs, through the same code and the
/// same projection it sends DynamoDB. The stand-in refuses an overlapping
/// projection as DynamoDB did ("Two document paths overlap ...
/// [waiting_on]"), so the old projection fails here as it failed for
/// every team.
#[tokio::test]
async fn chat_run_lookups_and_the_tally_are_answered_by_dynamodb() {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    put_run(
        &f,
        "01JFERNWAY00000000000002",
        "running",
        "SHOP-12",
        "Add gift cards to checkout",
    );
    put_run(
        &f,
        "01JFERNWAY00000000000001",
        "completed",
        "SHOP-7",
        "Fix the login redirect",
    );

    let now = chrono::Utc::now();
    for input in [
        json!({"ticket": "SHOP-12"}),
        json!({"query": "gift cards checkout"}),
        json!({"status": "running"}),
        json!({}),
    ] {
        let ask = super::chat_work_runs::RunAsk::from_input(&input, now);
        let found = super::chat_work_runs::matching(&state, TEAM, &ask)
            .await
            .unwrap_or_else(|e| panic!("{input}: {e}"));
        assert!(!found.is_empty(), "{input}: a run was found");
        let first = &found[0];
        // What the run waits on is read, once.
        assert_eq!(
            first
                .get("waiting_on")
                .and_then(|v| v.as_s().ok())
                .map(String::as_str),
            Some("review"),
            "{input}"
        );
    }
    let t = super::chat_work_runs::tally(&state, TEAM, 30)
        .await
        .expect("the tally is answered");
    assert_eq!(t.started, 2);
}

/// The stand-in refuses the projection the lookups sent before the fix,
/// with DynamoDB's own words: the test above would fail on it.
#[tokio::test]
async fn the_stand_in_refuses_the_old_projection_as_dynamodb_did() {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    put_run(&f, "01JFERNWAY00000000000001", "running", "SHOP-7", "x");
    let old: Vec<&str> = super::chat_work_runs::projection_attrs()
        .into_iter()
        .chain([common::run_wait::FIELD_WAITING_ON])
        .collect();
    let names: HashMap<String, String> = old
        .iter()
        .enumerate()
        .map(|(i, a)| (format!("#a{i}"), a.to_string()))
        .collect();
    let expression = (0..old.len())
        .map(|i| format!("#a{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let e = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(
            ":tid",
            aws_sdk_dynamodb::types::AttributeValue::S(TEAM.into()),
        )
        .projection_expression(expression)
        .set_expression_attribute_names(Some(names))
        .send()
        .await
        .expect_err("refused");
    let text = format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(&e));
    assert!(text.contains("ValidationException"), "{text}");
    assert!(text.contains("Two document paths overlap"), "{text}");
    assert!(text.contains("[waiting_on]"), "{text}");
}
