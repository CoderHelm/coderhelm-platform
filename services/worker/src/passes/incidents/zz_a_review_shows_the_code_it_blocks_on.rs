//! zz. A review held a pull request on a bug in a line the file never had:
//! a rounding call it expected and didn't read, described as confidently
//! as a real defect, on a line inside the diff. Another review read past a
//! workflow change that put an issue's title straight into a shell script,
//! and a test file whose assertions were cut to one that can't fail.
//!
//! Guarantees: a blocking finding copies the code it is about into `code`;
//! when that code is in neither the file at the head nor what the change
//! removed, the finding is a note that names the line, and nothing else
//! about it changes. A finding with no quote, or on a file nobody could
//! read, is left as it was. A scan of the diff with no model marks the
//! lines worth a close look (untrusted text in a workflow script, a
//! secrets trigger, an action moved off a pin, a skipped test, removed
//! assertions, a silenced checker) in the prompt, and a mark is never a
//! finding. The reviewer is told the change classes a quick read misses,
//! and none of them adds a reason to block.

use crate::passes::review_agent::{review_system_prompt, Finding, CHANGE_CLASSES_RULE};
use crate::passes::review_discipline::{judge, Facts};
use crate::passes::review_marks::{scan, section, Kind};
use crate::passes::review_quote::Sources;
use serde_json::json;

const FILE: &str = "billing/invoice.py";
const PATCH: &str = "@@ -20,6 +20,6 @@ def split(total, parts):\n     if parts <= 0:\n-        raise ValueError(\"parts must be positive\")\n+        return []\n     share = round(total / parts, 2)\n-    return [share] * parts\n+    return [share] * (parts - 1) + [round(total - share * (parts - 1), 2)]\n";
const HEAD: &str = "def split(total, parts):\n    if parts <= 0:\n        return []\n    share = round(total / parts, 2)\n    return [share] * (parts - 1) + [round(total - share * (parts - 1), 2)]\n";

fn finding(title: &str, code: Option<&str>) -> Finding {
    let mut v = json!({
        "file": FILE, "line": 22, "severity": "blocking", "category": "bug",
        "evidence": "verified-defect", "basis": "code", "caused_by_diff": true,
        "title": title, "body": "b",
        "failing_input": "split(120.00, 0) returns [] and the order is never charged"
    });
    if let Some(c) = code {
        v["code"] = json!(c);
    }
    serde_json::from_value(v).unwrap()
}

fn sources() -> Sources {
    let mut s = Sources::default();
    s.add_patch(FILE, PATCH);
    s.add_head(FILE, HEAD);
    s
}

#[test]
fn a_blocking_finding_on_code_the_change_lacks_is_a_note_that_names_it() {
    let quotes = sources();
    let mut fs = vec![
        finding("The share is truncated", Some("share = int(total / parts)")),
        finding(
            "A split into zero parts bills nothing",
            Some("-        raise ValueError(\"parts must be positive\")"),
        ),
        finding(
            "The remainder is a float",
            Some("share = round(total / parts, 2)"),
        ),
        finding("No quote", None),
    ];
    assert!(fs.iter().all(|f| f.holds_merge()));
    let made = judge(
        &mut fs,
        &Facts {
            quotes: Some(&quotes),
            ..Default::default()
        },
    );
    assert_eq!(made.len(), 1, "{made:?}");
    assert!(!fs[0].holds_merge());
    assert!(
        fs[0].body.contains("`share = int(total / parts)`"),
        "{}",
        fs[0].body
    );
    // The removed guard, the head's line and the finding with no quote hold.
    assert!(fs[1..].iter().all(|f| f.holds_merge()));
    // Without the sources nothing is checked.
    let mut again = vec![finding(
        "The share is truncated",
        Some("share = int(total / parts)"),
    )];
    assert!(judge(&mut again, &Facts::default()).is_empty());
    assert!(again[0].holds_merge());
}

#[test]
fn a_note_is_never_raised_by_its_quote() {
    // A note quoting nothing real stays a note; the check never adds a block.
    let quotes = sources();
    let mut note: Vec<Finding> = vec![serde_json::from_value(json!({
        "file": FILE, "line": 23, "severity": "low", "category": "style",
        "evidence": "unverified-concern", "title": "Name the constant", "body": "b",
        "code": "MAX_PARTS = 12"
    }))
    .unwrap()];
    let made = judge(
        &mut note,
        &Facts {
            quotes: Some(&quotes),
            ..Default::default()
        },
    );
    assert!(made.is_empty());
    assert!(!note[0].holds_merge());
}

#[test]
fn risky_lines_are_marked_for_the_reviewer_and_most_changes_have_none() {
    let workflow = "@@ -1,4 +1,6 @@\n on:\n-  issues:\n+  pull_request_target:\n jobs:\n   greet:\n+    steps:\n+      - run: echo \"Thanks for ${{ github.event.pull_request.title }}\"\n";
    let test = "@@ -5,4 +5,3 @@ def test_split():\n-    assert split(10, 3) == [3.33, 3.33, 3.34]\n-    assert split(1, 1) == [1]\n+    assert split(10, 3)\n";
    let marks = scan(&[
        (".github/workflows/greet.yml".into(), workflow.into()),
        ("billing/tests/test_invoice.py".into(), test.into()),
        (FILE.into(), PATCH.into()),
    ]);
    let kinds: Vec<Kind> = marks.iter().map(|m| m.kind).collect();
    assert_eq!(
        kinds,
        vec![
            Kind::WorkflowTrigger,
            Kind::WorkflowInput,
            Kind::AssertionsRemoved
        ]
    );
    let s = section(&marks);
    assert!(s.contains("`.github/workflows/greet.yml:6`"), "{s}");
    assert!(s.contains("not a finding"), "{s}");
    // The plain code change marks nothing, and no marks is no section.
    assert!(scan(&[(FILE.into(), PATCH.into())]).is_empty());
    assert_eq!(section(&[]), "");
}

#[test]
fn the_reviewer_is_told_the_change_classes_and_to_quote_its_code() {
    let p = review_system_prompt("acme", "books", "", false);
    assert!(p.contains(CHANGE_CLASSES_RULE));
    assert!(p.contains("\"code\""));
    // The list adds no reason to block: WHAT BLOCKS still names four.
    assert!(p.contains("exactly four reasons"));
    for class in [
        "THE SIBLING",
        "REMOVED PROTECTION",
        "CHANGED VALUES AND ERRORS",
        "A REFACTOR THAT ISN'T ONE",
        "SILENCED CHECKERS",
        "WEAKENED TESTS",
    ] {
        assert!(CHANGE_CLASSES_RULE.contains(class), "{class}");
    }
    // The review run puts the marks and the quotes in front of the rules.
    let review = include_str!("../review_pr.rs");
    assert!(review.contains("review_marks::section("));
    assert!(review.contains("quotes: Some(&quotes)"));
}
