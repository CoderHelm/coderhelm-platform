//! yh. For you's "CoderHelm asks you" listed every waiting run of the team
//! to whoever opened the page, CoderHelm's own failures among them, with a
//! terminal's colour codes in the text. The behaviour itself (three people,
//! an unowned run, an own failure) is held by the gateway's page tests
//! (`routes/foryou/owner_tests.rs`); this case holds what that page rests
//! on, with invented text:
//!
//! - the page decides a run's owner (`run_owner`) before it builds an ask,
//!   and an other person's run is skipped, an unowned run goes to admins only;
//! - CoderHelm's own failure wording is told apart by one function, so the
//!   three failures that reached a person are never a question;
//! - colour codes are stripped on the server, in the text of a run's wait.

use std::path::{Path, PathBuf};

use common::rendered::{clip, is_own_failure, strip_ansi};

fn services() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("services dir")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(services().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

#[test]
fn the_page_decides_whose_a_run_is_before_it_asks() {
    let src = read("gateway/src/routes/foryou.rs");
    let ask = src
        .find("CoderHelm's own failure is CoderHelm's to mend")
        .expect("own failure check");
    let owner = src[ask..].find("run_owner(").expect("owner check") + ask;
    let build = src[owner..].find("\"group\": \"asks\"").expect("ask item") + owner;
    assert!(
        ask < owner && owner < build,
        "own failure, then owner, then the ask"
    );
    let after = &src[owner..build];
    assert!(after.contains("RunOwner::Other => continue"));
    assert!(
        after.contains("v.is_admin"),
        "only an admin gets the unowned line"
    );
}

#[test]
fn the_three_failures_that_reached_a_person_are_not_questions() {
    for own in [
        "CoderHelm met an error it doesn't know how to repair, and stopped.",
        "Planning made no progress in planning after two tries.",
        "2 CI fix rounds changed no code. The pull request stays a draft.",
    ] {
        assert!(is_own_failure(own), "{own}");
    }
    assert!(!is_own_failure(
        "Should the saved list keep items for 30 days?"
    ));
}

#[test]
fn a_run_waits_in_plain_text() {
    assert_eq!(
        strip_ansi("\u{1b}[31m| \u{1b}[0m\u{1b}[1mfailed"),
        "| failed"
    );
    assert_eq!(strip_ansi("[31m| [0m [1m failed"), "|   failed");
    let cut = clip(
        "The check named a column that no longer exists in the table",
        30,
    );
    assert!(cut.ends_with('…') && !cut.contains("exis…"), "{cut}");
    let wait = read("common/src/run_wait.rs");
    assert!(
        wait.contains("strip_ansi(&w.detail)"),
        "a run's wait is read without colour codes"
    );
}
