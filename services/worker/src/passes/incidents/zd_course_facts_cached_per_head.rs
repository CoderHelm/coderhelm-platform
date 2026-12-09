//! zd. Reading every plan and diff of a sprint on every refresh would spend a
//! model call and a GitHub request per item, hundreds of times a day, for
//! answers that had not changed. Facts are read once per head and kept.
//!
//! Guarantee: a plan's facts are read again only when its text changes, and a
//! pull request's only when its head commit changes (or the fact schema
//! does); an unchanged head runs no reader, and the worker compares the head
//! before it asks GitHub for the patches. A failed read leaves the earlier facts
//! as they were. One team's facts are keyed by its own partition and a row that
//! is not the asking team's is never read.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use aws_sdk_dynamodb::types::AttributeValue;
use common::course_facts::{self as cf, ChangeFacts, Source};

fn facts(head: &str) -> ChangeFacts {
    ChangeFacts {
        item: "ACME-247".into(),
        source: Source::Diff,
        head: head.into(),
        schema: cf::SCHEMA,
        ..Default::default()
    }
}

#[tokio::test]
async fn an_unchanged_head_runs_no_reader_and_a_moved_head_runs_one() {
    let runs = AtomicUsize::new(0);
    let read = |head: &'static str| {
        runs.fetch_add(1, Ordering::SeqCst);
        async move { Ok::<_, String>(facts(head)) }
    };
    let first = cf::refresh(None, "aaa111", || read("aaa111"))
        .await
        .unwrap();
    assert!(first.ran);
    for _ in 0..5 {
        let again = cf::refresh(Some(first.facts.clone()), "aaa111", || read("aaa111"))
            .await
            .unwrap();
        assert!(!again.ran);
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "five refreshes, one read");
    let moved = cf::refresh(Some(first.facts.clone()), "bbb222", || read("bbb222"))
        .await
        .unwrap();
    assert!(moved.ran);
    assert_eq!(moved.facts.head, "bbb222");
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_failed_read_keeps_the_earlier_facts_and_a_new_schema_reads_again() {
    let kept = facts("aaa111");
    let failed = cf::refresh(Some(kept.clone()), "bbb222", || async {
        Err::<ChangeFacts, _>("GitHub did not answer".to_string())
    })
    .await;
    assert!(failed.is_err(), "the caller keeps what it had");
    let mut old = kept;
    old.schema = cf::SCHEMA - 1;
    assert!(!cf::is_fresh(Some(&old), "aaa111"));
}

#[test]
fn a_plan_is_read_again_only_when_its_text_changes() {
    let a = cf::plan_head("- [ ] one\n", "design");
    assert_eq!(a, cf::plan_head("- [ ] one\n", "design"));
    assert_ne!(a, cf::plan_head("- [x] one\n", "design"));
}

#[test]
fn the_worker_checks_the_head_before_it_asks_github() {
    let src = include_str!("../course_facts.rs");
    let body = src
        .split("async fn read_diff")
        .nth(1)
        .expect("the diff reader");
    let fresh = body.find("is_fresh(").expect("it checks the cache");
    let github = body.find("list_pull_files").expect("it reads the patches");
    assert!(fresh < github, "the cache is checked first");
    let plan = src
        .split("async fn read_plan")
        .nth(1)
        .and_then(|b| b.split("async fn read_diff").next())
        .unwrap();
    assert!(
        plan.contains("cf::refresh("),
        "a plan goes through the cache"
    );
}

#[test]
fn one_teams_facts_are_in_its_own_partition_and_another_teams_row_is_never_read() {
    assert_ne!(cf::pk("team-a"), cf::pk("team-b"));
    assert!(cf::pk("team-a").contains("team-a"));
    let row = |team: &str| -> HashMap<String, AttributeValue> {
        HashMap::from([("team_id".to_string(), AttributeValue::S(team.to_string()))])
    };
    assert!(cf::row_belongs_to("team-a", &row("team-a")));
    assert!(!cf::row_belongs_to("team-a", &row("team-b")));
    assert!(
        !cf::row_belongs_to("team-a", &HashMap::new()),
        "no team on the row"
    );
    assert!(!cf::row_belongs_to("", &row("")), "no asking team");
}

#[test]
fn the_brain_over_one_teams_facts_never_names_another_teams_items() {
    use common::course_facts::Board;
    use common::course_suggest::suggest;
    let team_a = super::za_course_order_from_the_code::sprint();
    let mut team_b = Board {
        team: "team-b".into(),
        ..Default::default()
    };
    team_b.items = vec![super::za_course_order_from_the_code::item(
        "BETA-1",
        "Another team's ticket",
        common::course_facts::Stage::Ready,
    )];
    let a_keys: Vec<String> = team_a.items.iter().map(|i| i.key.clone()).collect();
    for s in suggest(&team_a, 1_796_904_000) {
        assert!(s.keys.iter().all(|k| a_keys.contains(k)), "{s:?}");
        assert!(!s.text.contains("BETA"));
    }
    let b = suggest(&team_b, 1_796_904_000);
    assert!(b
        .iter()
        .all(|s| s.keys.iter().all(|k| k.starts_with("BETA"))));
}
