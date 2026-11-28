//! wj. A team turned on the rule that everyone signs in with the company's
//! identity provider. The page explaining what happens if the provider is
//! down said there was no way around it inside the product, spelling the
//! product's name with a small h, and named the platform repository the
//! same way. The dashboard spelled it CoderHelm everywhere else, and had to
//! correct the gateway's words on that page before showing them. The same
//! spelling was in Chat's prompts, emails, error messages and the docs: in
//! a little over a hundred files, nothing checked it.
//!
//! Guarantees: every string, comment and page people or a model read
//! writes CoderHelm. CI's Workflow security job fails on any other spelling
//! (`.github/scripts/brand_spelling.py`): identifiers keep their names, and
//! values already stored or matched elsewhere (an audit actor, a step name
//! in a team's workflow, User-Agent values, the Jira app's listed name)
//! are kept by an allowlist or a marked line that says why. A setup step
//! written under the earlier spelling is still recognised as CoderHelm's.

use common::e2e::ci_setup::UPLOAD_STEP_NAME;
use common::jira_connection::NOT_CONNECTED;
use common::stale_prs::{DEFAULT_CLOSE_MESSAGE, DEFAULT_WARN_MESSAGE};

const SSO: &str = include_str!("../../../../gateway/src/routes/require_sso.rs");
const UNDERSTAND: &str = include_str!("../../../../gateway/src/routes/chat_understand.rs");
const SETUP: &str = include_str!("../../../../gateway/src/routes/chat_setup.rs");
const BRAIN: &str = include_str!("../../../../gateway/src/routes/brain.rs");
const EMAIL: &str = include_str!("../../../../gateway/src/routes/email.rs");
const CI_SETUP: &str = include_str!("../../../../common/src/e2e/ci_setup.rs");
const CI: &str = include_str!("../../../../../.github/workflows/ci.yml");

/// The spelling the page carried, built so this file doesn't carry it.
const OLD: &str = concat!("Coder", "helm");

/// Each place `OLD` appears as a word (not inside an identifier such as
/// `CoderhelmReadOnly`), with its line.
fn words(src: &str) -> Vec<&str> {
    let ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    src.match_indices(OLD)
        .filter(|(i, _)| {
            let after = src[i + OLD.len()..].chars().next();
            let before = src[..*i].chars().next_back();
            !after.is_some_and(ident) && !before.is_some_and(ident)
        })
        .map(|(i, _)| {
            let start = src[..i].rfind('\n').map_or(0, |n| n + 1);
            let end = src[i..].find('\n').map_or(src.len(), |n| i + n);
            &src[start..end]
        })
        .collect()
}

#[test]
fn the_sign_in_rule_names_coderhelm() {
    let body = &SSO[SSO.find("pub fn recovery_words(").unwrap()..];
    let body = &body[..body.find("\n}\n").unwrap()];
    assert!(body.contains("There is no way around it inside CoderHelm"));
    assert!(body.contains("from the CoderHelm platform repository"));
    assert!(body.contains("contacts CoderHelm support"));
    assert!(words(body).is_empty());
}

#[test]
fn chat_and_emails_name_coderhelm() {
    for (name, src) in [
        ("require_sso.rs", SSO),
        ("chat_understand.rs", UNDERSTAND),
        ("chat_setup.rs", SETUP),
        ("brain.rs", BRAIN),
        ("email.rs", EMAIL),
    ] {
        assert!(words(src).is_empty(), "{name}: {:?}", words(src));
    }
    assert!(UNDERSTAND.contains("what CoderHelm is set up to do"));
    assert!(BRAIN.contains("a software team that uses CoderHelm."));
    for text in [NOT_CONNECTED, DEFAULT_WARN_MESSAGE, DEFAULT_CLOSE_MESSAGE] {
        assert!(
            text.contains("CoderHelm") && words(text).is_empty(),
            "{text}"
        );
    }
}

#[test]
fn a_setup_step_written_before_is_still_ours() {
    assert_eq!(UPLOAD_STEP_NAME, "Upload E2E results for CoderHelm");
    let earlier = format!("\"Upload E2E results for {OLD}\"");
    let line = CI_SETUP.lines().find(|l| l.contains(&earlier)).unwrap();
    assert!(line.contains("brand-spelling: allow"));
    assert!(CI_SETUP.contains("|| name == EARLIER_UPLOAD_STEP_NAME"));
    // Every other appearance in the file is a type path or a marked line.
    for l in words(CI_SETUP) {
        assert!(l.contains("brand-spelling: allow"), "{l}");
    }
}

#[test]
fn ci_fails_on_the_old_spelling() {
    let job = &CI[CI.find("\n  workflows:").unwrap()..];
    let job = &job[..job.find("\n  rust-lint:").unwrap()];
    assert!(job.contains("- name: Brand spelling"));
    assert!(job.contains("python3 .github/scripts/brand_spelling.py"));
    assert!(job.contains("-p test_brand_spelling.py"));
}
