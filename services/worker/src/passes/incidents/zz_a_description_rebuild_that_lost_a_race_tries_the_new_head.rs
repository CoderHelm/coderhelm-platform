//! zz. A pull request's description kept a statement the facts had refuted
//! ("CI passing" with no recorded check passing). The rebuild after a push
//! read the head, and a second push landed while it read: the rebuild
//! stopped with "the head moved while the description was built", saved
//! nothing, and the description waited for some later step to rebuild it.
//!
//! Guarantee: a rebuild that loses that race starts again on the new head
//! (a bounded number of times), so the facts' corrections reach the saved
//! description; and an unrecorded pass claim is gone from everything the
//! rebuild saves (`description_facts` tests).

use std::path::Path;

fn read(rel: &str) -> String {
    let p = Path::new(env!("CARGO_MANIFEST_DIR")).join(rel);
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// The text of `build` in `description.rs`.
fn build_fn() -> String {
    let src = read("src/passes/description.rs");
    let start = src.find("\nasync fn build(").expect("build");
    let end = src[start + 1..]
        .find("\n}\n")
        .map(|i| start + 1 + i)
        .expect("end of build");
    src[start..end].to_string()
}

#[test]
fn a_build_that_saw_the_head_move_builds_again_on_the_new_head() {
    let b = build_fn();
    let tries = b
        .find("for attempt in 1..=HEAD_TRIES")
        .expect("a bounded retry");
    let moved = b
        .find("building again on the new head")
        .expect("the moved head is built again");
    let cont = b[moved..].find("continue;").map(|i| moved + i);
    assert!(tries < moved && cont.is_some(), "the race goes round again");
    assert!(
        !b.contains("\"the head moved while the description was built\""),
        "the old dead end is gone"
    );
    let src = read("src/passes/description.rs");
    let n: u32 = src
        .split("const HEAD_TRIES: u32 = ")
        .nth(1)
        .and_then(|r| r.split(';').next())
        .and_then(|n| n.trim().parse().ok())
        .expect("HEAD_TRIES");
    assert!((2..=5).contains(&n), "a few tries, never unbounded: {n}");
}

#[test]
fn a_refuted_pass_claim_is_corrected_and_the_log_says_how() {
    let src = read("src/passes/description.rs");
    assert!(src.contains("action = if c.wrote.is_some() { \"rewritten\" } else { \"removed\" }"));
    let f = common::pr_facts::Facts {
        head: "abc1234def".into(),
        checks: vec![common::pr_facts::CheckFact {
            name: "unit tests".into(),
            outcome: common::pr_facts::Outcome::Failed,
            url: String::new(),
        }],
        checks_read: true,
        ..Default::default()
    };
    let body = "## Verification\n\nThe retry loop is covered. CI passing.\n";
    let (out, c) = common::pr_claims::enforce(body, &f);
    assert_eq!(c.len(), 1, "{c:?}");
    assert!(!out.contains("CI passing"), "{out}");
    assert!(out.contains("The retry loop is covered."), "{out}");
}
