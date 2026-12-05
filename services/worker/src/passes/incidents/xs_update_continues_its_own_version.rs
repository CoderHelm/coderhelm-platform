//! xs. A self-hosted install with auto-update on stayed on one release:
//! each beta was held for a person (it changed permissions), a held
//! update isn't "running", so every hourly check prepared the same release
//! again and marked the waiting one superseded by its own version. Half of
//! each hold allowed nothing new: a log-read statement rewritten with the
//! log group's bare ARN beside its `:*` ARN, compared as text.
//!
//! Guarantees: a second start for the same version continues the prepared
//! change set (`same_version_open`, `continue_open`), never replaces it;
//! permission changes are compared as grants across every policy of a part
//! (`grant_difference`) and the hold names what is newly allowed; an hourly
//! check that can't start its update goes on and tells the admins once
//! (`auto_refused`). The Python replays live in
//! `lambda/tests/test_updater_same_version.py` and
//! `lambda/tests/test_updater_grants.py`; this case holds the wiring.

const UPDATER: &str = include_str!("../../../../../lambda/updater/handler.py");
const IAM_DIFF: &str = include_str!("../../../../../.github/scripts/iam_diff.py");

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
fn a_start_for_the_same_version_continues_the_prepared_one() {
    let begin = py_fn(UPDATER, "begin");
    let same = begin
        .find("same_version_open(")
        .expect("begin looks for the same version first");
    let replace = begin
        .find("check_replaceable(")
        .expect("begin still refuses to replace what runs");
    let supersede = begin
        .find("supersede_open(")
        .expect("begin still replaces an older version");
    assert!(same < replace && replace < supersede, "{begin}");
    assert!(begin.contains("return continue_open("));
    let open = py_fn(UPDATER, "same_version_open");
    assert!(open.contains("e.get(\"version\") == version"));
    assert!(open.contains("CREATE_IN_PROGRESS"));
    let cont = py_fn(UPDATER, "continue_open");
    assert!(cont.contains("\"consent\""));
    assert!(cont.contains("continued=True"));
}

#[test]
fn the_hourly_check_says_what_waits_and_tells_a_refusal_once() {
    let handle = py_fn(UPDATER, "handle");
    assert!(handle.contains("started.get(\"continued\")"));
    assert!(handle.contains("auto_refused(store, env, now, d[\"version\"], str(e))"));
    let refused = py_fn(UPDATER, "auto_refused");
    assert!(refused.contains("notify_once("));
    assert!(refused.contains("AUTO_REFUSED_TELL"));
}

#[test]
fn permissions_are_compared_as_what_they_allow() {
    let changes = py_fn(UPDATER, "permission_changes");
    assert!(changes.contains("grant_difference(old, new, changed)"));
    assert!(changes.contains("couldn't be compared"));
    let diff = py_fn(UPDATER, "grant_difference");
    assert!(diff.contains("_widening(_attached(old), _attached(new))"));
    // The release notes compare the same way.
    assert!(IAM_DIFF.contains("u.grant_difference(sa, sb, changed)"));
    // A log group's ARN with or without ":*" is the same group.
    assert!(py_fn(UPDATER, "_covers").contains("_LOG_GROUP_ARN"));
}
