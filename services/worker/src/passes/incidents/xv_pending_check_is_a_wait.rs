//! xv. A release's model check was still pending (its signature was being
//! checked) and the hourly check said "a model this release calls was
//! refused; checking again daily". Minutes later the check passed. One
//! yes or no question (`blocking`) was true for a check still running, a
//! check that didn't finish and a refused model, and every caller gave the
//! refusal's reason.
//!
//! Guarantees: `check_hold` tells the three apart, the hourly check and the
//! step before applying give each its own reason, and only a refused model
//! is told to the admins (`notify_blocked`). The Python replays live in
//! `lambda/tests/test_updater_check_pending.py`; this case holds the wiring.

const UPDATER: &str = include_str!("../../../../../lambda/updater/handler.py");

/// The Python function `name` (up to the next top-level definition).
fn py_fn<'a>(src: &'a str, name: &str) -> &'a str {
    let head = format!("\ndef {name}(");
    let start = src.find(&head).unwrap_or_else(|| panic!("{name} is gone"));
    let rest = &src[start + 1..];
    let end = rest[1..]
        .find("\ndef ")
        .or_else(|| rest[1..].find("\nclass "))
        .map(|i| i + 1)
        .unwrap_or(rest.len());
    &rest[..end]
}

#[test]
fn a_check_still_running_is_a_wait_never_a_refusal() {
    let hold = py_fn(UPDATER, "check_hold");
    for kind in ["\"pending\"", "\"stalled\"", "\"refused\""] {
        assert!(hold.contains(kind), "{kind}");
    }
    assert!(UPDATER
        .contains("CHECK_PENDING = \"waiting for the release check, which takes a few minutes\""));
    // Both places that hold an update give the reason check_hold gives.
    assert!(py_fn(UPDATER, "decide").contains("check_hold(model_check, v)"));
    let handle = py_fn(UPDATER, "handle");
    assert!(handle.contains("hold = check_hold(mc, d[\"version\"])"));
    assert!(handle.contains("reason=CHECK_STALLED"));
    assert!(!handle.contains("\"a model this release calls was refused; checking again daily\""));
    // Only a refused model is told.
    let told = py_fn(UPDATER, "notify_blocked");
    assert!(told.contains("record.get(\"pending\") or record.get(\"stalled\")"));
}
