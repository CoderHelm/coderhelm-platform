//! yb. Required findings the author had fixed came back on every push.
//!
//! A large pull request is read in parts, and a part whose own files are
//! byte for byte the ones an earlier review read takes that reading's
//! answers. Its key holds only the part's files, but some of its findings
//! were about other files: "no test asserts this" is a claim about the
//! pull request's tests, and a finding citing `chart.tsx:318` is about
//! another file's line. The author added the test and removed the line;
//! the part's own file didn't change, so each push re-posted both findings
//! word for word, the test one as required, and a required finding re-posted
//! holds the merge. The review's own summary said the spec covered the case
//! while its finding said no test did.
//!
//! Guarantee: a part's earlier reading is taken only when every finding in
//! it rests on the part's own files (`review_parts::rests_outside`): a tests
//! finding, a finding on another file, or one citing another file in its
//! words sends the part to be read again at the head. A part holding code
//! is shown the pull request's changed tests from the other parts
//! (`review_parts::tests_outside`, `review_pr::part_diff`), so a tests
//! finding, new or checked again, is judged against them.
//!
//! A fresh reading restated it too. The part that read the spec got the
//! open finding ("the legend check can never fail: `chart.tsx:318` sets
//! `data-marks` on the root svg") but not the chart, which another part
//! held; at the head the root svg no longer had it (only the bands and dots
//! did, far from line 318), and the spec's check counted only those. Unable
//! to see that, the part restated the finding word for word.
//!
//! Guarantee, too: every part is shown the changed files CoderHelm's open
//! findings cite (`review_parts::cited_changed`, `review_pr::part_diff`), and
//! a finding whose quoted code isn't at the line it cites at the head is
//! never posted; the open thread it restates is gone
//! (`review_parts::misquoted`, `review_pr::drop_misquoted`).
//!
//! The replay: an invented garden planner's watering chart, read in three
//! parts (the schedule code, the chart, the schedule's spec).

use serde_json::{json, Value};

use common::review_parts::{file_contents, plan, Changed, Checkpoint, MemoryAnswers};

use crate::clients::github::BotReviewThread;
use crate::passes::review_agent::{Finding, PriorStatus};
use crate::passes::review_pr::{drop_misquoted, part_diff, settled_prior_threads};
use crate::passes::review_rules::REQUIRED_MARK;

const SCHEDULE: &str = "web/src/garden/watering.ts";
const CHART: &str = "web/src/garden/chart.tsx";
const SPEC: &str = "web/src/garden/watering.spec.ts";

fn lines(n: usize, text: &str) -> String {
    let mut p = format!("@@ -0,0 +1,{n} @@");
    for i in 0..n {
        p.push_str(&format!("\n+{text} {i}"));
    }
    p
}

fn file(name: &str, blob: &str, patch: &str) -> Value {
    json!({"filename": name, "status": "modified", "sha": blob,
        "additions": patch.matches("\n+").count(), "deletions": 0, "patch": patch})
}

/// The pull request at a head: the schedule code never changes after the
/// first review; the spec and the chart do.
fn compare(spec: &str, chart: &str) -> Value {
    json!({"status": "ahead", "files": [
        file(SCHEDULE, "w1", &lines(400, "const dry = days")),
        file(CHART, chart, &lines(400, if chart == "c1" { "<svg data-marks" } else { "<svg" })),
        file(SPEC, spec, &lines(30, if spec == "s1" { "it('waters')" } else { "it('says too few to plan yet')" })),
    ]})
}

/// What the first review's schedule part answered.
fn schedule_answer() -> Value {
    json!({"summary": "Watering schedule", "findings": [
        {"file": SCHEDULE, "line": 12, "severity": "blocking", "category": "tests",
         "title": "No spec asserts the too-few-to-plan case",
         "body": "Add a case to the spec for a bed with one reading."},
        {"file": SCHEDULE, "line": 40, "severity": "blocking", "category": "bug",
         "title": "Marks drawn twice",
         "body": "`chart.tsx:318` sets `data-marks` on the root svg as well."}
    ]})
}

#[tokio::test]
async fn a_cached_reading_never_brings_back_findings_about_other_files() {
    let store = MemoryAnswers::default();
    let basis = "build\nWatering chart\n";
    let first_head = compare("s1", "c1");
    let files = Changed::from_compare(&first_head);
    let mut first = Checkpoint::new("h1", plan(&files));
    assert_eq!(first.total(), 3, "{:?}", first.parts);
    first
        .reuse_unchanged(&store, &file_contents(&first_head), basis)
        .await;
    for i in 0..first.total() {
        let answer = if first.parts[i].files == [SCHEDULE] {
            schedule_answer()
        } else {
            json!({"findings": []})
        };
        first.finish(i, vec![answer]);
        first.keep(i, &store).await.unwrap();
    }

    // The author adds the spec case and drops the chart's line; the
    // schedule code is byte for byte the same.
    let next_head = compare("s2", "c2");
    let mut next = Checkpoint::new("h2", plan(&Changed::from_compare(&next_head)));
    next.reuse_unchanged(&store, &file_contents(&next_head), basis)
        .await;
    let schedule = next
        .parts
        .iter()
        .position(|p| p.files == [SCHEDULE])
        .unwrap();
    assert!(!next.parts[schedule].reused && !next.parts[schedule].done());
    let carried = next
        .answers()
        .iter()
        .map(|a| a.to_string())
        .collect::<String>();
    assert!(!carried.contains("too-few-to-plan"), "{carried}");
    assert!(!carried.contains("data-marks"), "{carried}");

    // Read again, the schedule part sees the spec as it is at the head.
    let diff = part_diff(&next, schedule, "", "", &next_head, &[]);
    assert!(diff.contains("changed tests"), "{diff}");
    assert!(diff.contains(SPEC) && diff.contains("says too few to plan yet"));

    // Had only the spec moved, the chart part, whose reading rests on its
    // own file, is still taken; the schedule part is still read again.
    let spec_only = compare("s2", "c1");
    let mut again = Checkpoint::new("h3", plan(&Changed::from_compare(&spec_only)));
    again
        .reuse_unchanged(&store, &file_contents(&spec_only), basis)
        .await;
    let at = |f: &str| again.parts.iter().position(|p| p.files == [f]).unwrap();
    assert!(again.parts[at(CHART)].reused);
    assert!(!again.parts[at(SCHEDULE)].reused);
}

/// The chart at the head: `data-marks` only on the bands (line 361), the
/// dots (400) and the legend's dots (481); the root svg (318) has none.
fn chart_at_head() -> String {
    (1..=500)
        .map(|n| match n {
            318 => "  <svg className=\"chart\" role=\"img\">".to_string(),
            361 => "    <rect className=\"band\" data-marks />".to_string(),
            400 => "    <circle className=\"dot\" data-marks />".to_string(),
            481 => "    <circle className=\"legend-dot\" data-marks />".to_string(),
            _ => format!("  // line {n}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

const LEGEND_TITLE: &str = "Legend check can never fail";
const LEGEND_BODY: &str =
    "`chart.tsx:318` sets `data-marks` on the root svg, so `undrawnMarks` is always empty.";

#[test]
fn a_restated_finding_whose_code_left_its_line_is_not_posted_and_settles() {
    // The spec changed in this push, so nothing comes from a cache: the
    // spec's part reads it fresh and restates the open finding.
    let head = compare("s2", "c2");
    let ck = Checkpoint::new("h2", plan(&Changed::from_compare(&head)));
    let thread = BotReviewThread {
        id: "t-legend".into(),
        root_id: 1,
        path: SPEC.into(),
        line: 18,
        outdated: false,
        body: format!("**{LEGEND_TITLE}** (tests)\n{LEGEND_BODY}\n{REQUIRED_MARK}"),
        replies: vec![],
        resolved: false,
        resolved_by_person: false,
    };
    let prior = vec![&thread];

    // The part reading the spec is shown the chart the finding cites.
    let changed: Vec<String> = Changed::from_compare(&head)
        .into_iter()
        .map(|c| c.path)
        .collect();
    let cited = common::review_parts::cited_changed(
        &[&format!("`{SPEC}:18`\n{}", thread.body)],
        &changed,
        &[],
    );
    assert!(cited.contains(&CHART.to_string()), "{cited:?}");
    let spec_part = ck.parts.iter().position(|p| p.files == [SPEC]).unwrap();
    let diff = part_diff(&ck, spec_part, "", "", &head, &cited);
    assert!(
        diff.contains("open findings cite") && diff.contains(CHART),
        "{diff}"
    );

    // It restated the finding word for word: not posted, and the thread is
    // gone, so the required finding no longer holds the merge.
    let mut findings = vec![Finding {
        file: SPEC.into(),
        line: 18,
        severity: "blocking".into(),
        category: "tests".into(),
        title: LEGEND_TITLE.into(),
        body: LEGEND_BODY.into(),
        ..Default::default()
    }];
    let mut statuses = vec![PriorStatus {
        index: 0,
        status: "open".into(),
    }];
    let chart = chart_at_head();
    let content = |p: &str| (p == "chart.tsx" || p == CHART).then(|| chart.clone());
    let dropped = drop_misquoted(&mut findings, &prior, &mut statuses, &content);
    assert!(findings.is_empty());
    assert_eq!(dropped.len(), 1);
    assert!(dropped[0].1.contains("361"), "{dropped:?}");
    assert_eq!(settled_prior_threads(&prior, &statuses).len(), 1);

    // The same words while the root svg still had it stand.
    let still = chart.replace(
        "<svg className=\"chart\" role=\"img\">",
        "<svg className=\"chart\" data-marks>",
    );
    let mut kept = vec![Finding {
        file: SPEC.into(),
        line: 18,
        category: "tests".into(),
        title: LEGEND_TITLE.into(),
        body: LEGEND_BODY.into(),
        ..Default::default()
    }];
    let mut open = vec![];
    let at_line = |p: &str| (p == "chart.tsx").then(|| still.clone());
    assert!(drop_misquoted(&mut kept, &prior, &mut open, &at_line).is_empty());
    assert_eq!(kept.len(), 1);
    assert!(open.is_empty());
}
