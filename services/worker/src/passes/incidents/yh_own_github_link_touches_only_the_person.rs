//! yh. A person linking their own GitHub account (For you, Connected
//! accounts) went to `/auth/github`, the sign-in that also links the team's
//! GitHub App installations. On a self-hosted install it ran that
//! installation linking and ended on the admin GitHub page with "GitHub
//! showed your account no installation of the CoderHelm app", and the page
//! they came from was dropped (the return path allowed only an AI tool's
//! consent page), so they landed on Runs. A failure went to the sign-in
//! screen, which a signed-in person is sent past, to Runs, without a word.
//!
//! Guarantees:
//! - a personal link carries `purpose=user_link` and the page it began on in
//!   a sealed cookie bound to the OAuth state; the callback branches on it
//!   before any installation is read;
//! - the personal link's finish writes the person's own user record and
//!   nothing else: no team record, installation, repository or Jira write,
//!   and it never reads the callback's `installation_id`;
//! - it never signs anyone in: with no standing session it returns to the
//!   page with `expired`;
//! - the return path is a path on the dashboard, never another site, and a
//!   failed link goes back to that page with the reason;
//! - the gateway's own tests run these through the real handlers against
//!   the AWS stand-in (`routes/github_link_flows.rs`), asserting the team's
//!   records are byte-identical afterwards.

use std::path::{Path, PathBuf};

fn services() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("services dir")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(services().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// The text of `fn name`, from its signature to the next top-level item.
fn function<'a>(src: &'a str, signature: &str) -> &'a str {
    let start = src
        .find(signature)
        .unwrap_or_else(|| panic!("{signature} not found"));
    let tail = &src[start..];
    let end = tail.find("\n}\n").map(|e| e + 3).unwrap_or(tail.len());
    &tail[..end]
}

#[test]
fn the_personal_link_writes_the_persons_own_record_and_nothing_of_the_teams() {
    let auth = read("gateway/src/routes/auth.rs");
    let f = function(&auth, "pub(crate) async fn finish_user_link(");
    for forbidden in [
        "teams_table_name",
        "repos_table_name",
        "jira_config_table_name",
        "settings_table_name",
        "table_name(&state.config.table_name)",
        "github_installation_id",
        "github_install_id",
        "resolve_team_by_installation",
        "fetch_installation_repos",
        "user_app_installations",
        "installation_id",
        "link_installation",
        "may_link_for_team",
    ] {
        assert!(
            !f.contains(forbidden),
            "the personal link touches the team's connection ({forbidden})"
        );
    }
    assert_eq!(
        f.matches(".update_item()").count(),
        1,
        "one write: the person's own record"
    );
    assert!(f.contains("users_table_name"));
    assert!(
        f.contains("attribute_exists(pk)"),
        "an existing record only"
    );
    // No other write of any kind.
    for w in [".put_item()", ".delete_item()", ".transact_write_items()"] {
        assert!(!f.contains(w), "{w}");
    }
}

#[test]
fn the_callback_branches_on_the_purpose_before_any_installation_is_read() {
    let auth = read("gateway/src/routes/auth.rs");
    let f = function(&auth, "pub(crate) async fn github_sign_in_with_token(");
    let branch = f.find("finish_user_link(").expect("the personal branch");
    let installations = f.find("user_app_installations(").expect("the admin flow");
    assert!(
        branch < installations,
        "the purpose is read before the installations are"
    );
    // A purpose the person didn't ask for can't be forged: the cookie is
    // sealed and bound to the OAuth state.
    let intent = read("gateway/src/routes/link_intent.rs");
    assert!(intent.contains("ct_eq"), "constant-time signature check");
    assert!(
        intent.contains("i.bound_state == state"),
        "bound to the OAuth state"
    );
}

#[test]
fn a_personal_link_never_signs_anyone_in_and_a_failure_goes_back_to_the_page() {
    let auth = read("gateway/src/routes/auth.rs");
    let f = function(&auth, "pub(crate) async fn finish_user_link(");
    assert!(f.contains("Reason::Expired"), "no session: expired");
    assert!(!f.contains("sign_in_with_github"), "no sign-in here");
    let w = function(&auth, "pub(crate) fn link_failed_or_redirect(");
    assert!(w.contains("intent_failure_redirect"));
    let intent = read("gateway/src/routes/link_intent.rs");
    let safe = function(&intent, "pub fn safe_return_to(");
    for rule in ["starts_with('/')", "\"://\"", "'\\\\'", "is_ascii_graphic"] {
        assert!(safe.contains(rule), "the return path rule {rule}");
    }
}

#[test]
fn the_dashboard_sends_the_purpose_and_the_page_it_is_on() {
    // The dashboard repository isn't here; the gateway's contract is the
    // query it reads.
    let auth = read("gateway/src/routes/auth.rs");
    let q = function(&auth, "pub struct GithubLoginQuery {");
    assert!(q.contains("pub return_to: Option<String>"));
    assert!(q.contains("pub purpose: Option<String>"));
}
