//! Giving a ticket needs the person's proven Jira link, through the real
//! handlers against the AWS stand-in (`crate::fake_aws`).
//!
//! The rules: only a code from Jira or Atlassian sign-in proves the account
//! (a pick or a match does not); a give without proof answers what the sheet
//! needs to prove it in place; a proven link whose account row names nobody
//! is claimed back, and one whose row names another person proves nothing;
//! a proven link the same person made under another sign-in (the same
//! email) moves to this one, and never to someone with another email or an
//! open invitation.

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension,
};
use serde_json::{json, Value};

use super::foryou_link::{self as fl, Proof};
use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::models::Claims;
use crate::AppState;
use common::foryou::LinkMethod;

const TEAM: &str = "TEAM#acme";
const DANA_ACCOUNT: &str = "557058:dana0001";
const MARA_ACCOUNT: &str = "557058:mara0001";

struct World {
    f: Fake,
    state: Arc<AppState>,
}

async fn world() -> World {
    let f = fake_aws::start().await;
    f.store.put(
        "jira-config",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#config")),
            ("forge_secret", json!("sealed-secret")),
            ("site_url", json!("https://acme.atlassian.net")),
        ],
    );
    let state = fake_aws::state_all_tables(&f.url);
    let w = World { f, state };
    w.person("USER#dana", "dana-ortiz@acme.example", "active");
    w.person("USER#mara", "mara-lin@acme.example", "active");
    w.jira_user(DANA_ACCOUNT, "Dana Ortiz");
    w.jira_user(MARA_ACCOUNT, "Mara Lin");
    w
}

impl World {
    fn person(&self, id: &str, email: &str, status: &str) {
        self.f.store.put(
            "users",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(id)),
                ("email", json!(email)),
                ("role", json!("member")),
                ("status", json!(status)),
            ],
        );
    }

    fn jira_user(&self, account: &str, name: &str) {
        self.f.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(format!("JIRAUSER#{account}"))),
                ("name", json!(name)),
            ],
        );
    }

    /// Both rows of a link, as `foryou_link::link` writes them.
    fn linked(&self, user: &str, account: &str, method: &str) {
        self.f.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(format!("FORYOU#JIRA#{user}"))),
                ("account_id", json!(account)),
                ("method", json!(method)),
            ],
        );
        self.hold(account, user, method);
    }

    /// The account row as it stands: `holder` empty for nobody.
    fn hold(&self, account: &str, holder: &str, method: &str) {
        let name = self.account_row(account).map(|r| r["name"].clone());
        let mut item = vec![
            ("pk", json!(TEAM)),
            ("sk", json!(format!("JIRAUSER#{account}"))),
            ("name", name.unwrap_or(json!(""))),
        ];
        if !holder.is_empty() {
            item.push(("linked_user", json!(holder)));
            item.push(("link_method", json!(method)));
        }
        self.f.store.put("settings", &item);
    }

    fn link_row(&self, user: &str) -> Option<Value> {
        self.f
            .store
            .get("settings", TEAM, &format!("FORYOU#JIRA#{user}"))
    }

    fn account_row(&self, account: &str) -> Option<Value> {
        self.f
            .store
            .get("settings", TEAM, &format!("JIRAUSER#{account}"))
    }

    async fn proof(&self, user: &str) -> Proof {
        fl::jira_proof(&self.state, TEAM, user).await
    }

    fn claims(&self, id: &str, email: &str) -> Claims {
        let t = jwt::create_session_token(
            id,
            TEAM,
            email,
            "member",
            None,
            &SignInProof::new(false, "password"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap();
        jwt::validate_token(&t, &self.state.secrets.jwt_secret).unwrap()
    }

    async fn give_preview(&self, id: &str, email: &str) -> (StatusCode, Value) {
        match super::foryou_give::preview(
            State(self.state.clone()),
            Extension(self.claims(id, email)),
            Query(super::foryou_give::KeyQuery {
                key: "BOOK-112".into(),
            }),
        )
        .await
        {
            Ok(j) => (StatusCode::OK, j.0),
            Err((c, j)) => (c, j.0),
        }
    }
}

#[tokio::test]
async fn no_link_proves_nothing_and_the_give_says_how_to_link_in_place() {
    let w = world().await;
    assert_eq!(w.proof("dana").await, Proof::None);
    let (code, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(body["needs"], "jira_proof");
    assert_eq!(body["jira"]["state"], "not_linked");
    assert!(!body["error"].as_str().unwrap().contains("For you page"));
}

#[tokio::test]
async fn a_pick_or_a_match_shows_the_sprint_but_the_give_asks_jira_to_confirm() {
    let w = world().await;
    for method in ["manual", "email", "name"] {
        w.linked("dana", DANA_ACCOUNT, method);
        let p = w.proof("dana").await;
        assert_eq!(
            p,
            Proof::Unproven {
                account: DANA_ACCOUNT.into(),
                method: LinkMethod::parse(method)
            }
        );
        let (code, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
        assert_eq!(code, StatusCode::CONFLICT, "{method}");
        assert_eq!(body["needs"], "jira_proof");
        assert_eq!(body["jira"]["state"], "unproven");
        assert_eq!(body["jira"]["name"], "Dana Ortiz");
        assert_eq!(body["jira"]["method"], method);
        assert!(body["error"].as_str().unwrap().contains("Dana Ortiz"));
        // The pick itself is left as it was.
        assert_eq!(w.link_row("dana").unwrap()["method"], method);
    }
}

#[tokio::test]
async fn a_code_or_atlassian_link_is_proof_and_the_give_goes_on_to_the_sprint() {
    let w = world().await;
    for method in ["code", "atlassian"] {
        w.linked("dana", DANA_ACCOUNT, method);
        assert_eq!(w.proof("dana").await, Proof::Proven(DANA_ACCOUNT.into()));
        assert_eq!(
            fl::proven_jira(&w.state, TEAM, "dana").await.as_deref(),
            Some(DANA_ACCOUNT)
        );
        // Past the proof: the refusal now is about the sprint, never the link.
        let (_, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
        assert_ne!(body["needs"], "jira_proof", "{method}: {body}");
    }
}

#[tokio::test]
async fn a_stale_proof_is_claimed_back_when_nobody_holds_it_and_proves_nothing_when_someone_does() {
    let w = world().await;
    w.linked("dana", DANA_ACCOUNT, "code");
    // The account row lost its holder (a write failed half way).
    w.hold(DANA_ACCOUNT, "", "");
    assert_eq!(w.proof("dana").await, Proof::Proven(DANA_ACCOUNT.into()));
    assert_eq!(w.account_row(DANA_ACCOUNT).unwrap()["linked_user"], "dana");
    // Another person holds the account now: Dana's old row proves nothing.
    w.hold(DANA_ACCOUNT, "mara", "code");
    assert_eq!(w.proof("dana").await, Proof::Held(DANA_ACCOUNT.into()));
    assert_eq!(fl::proven_jira(&w.state, TEAM, "dana").await, None);
    assert_eq!(w.account_row(DANA_ACCOUNT).unwrap()["linked_user"], "mara");
    let (code, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(body["jira"]["state"], "held");
}

#[tokio::test]
async fn a_proof_made_under_the_same_persons_other_sign_in_moves_to_this_one() {
    let w = world().await;
    // Dana signed in another way before, with the same email, and proved her
    // account there. Today's sign-in has only a pick of it.
    w.person("USER#dana-old", "Dana-Ortiz@acme.example", "active");
    w.linked("dana-old", DANA_ACCOUNT, "code");
    w.linked("dana", DANA_ACCOUNT, "manual");
    w.hold(DANA_ACCOUNT, "dana-old", "code");
    assert_eq!(w.proof("dana").await, Proof::Proven(DANA_ACCOUNT.into()));
    assert_eq!(w.link_row("dana").unwrap()["method"], "code");
    assert!(
        w.link_row("dana-old").is_none(),
        "the old sign-in's row went"
    );
    assert_eq!(w.account_row(DANA_ACCOUNT).unwrap()["linked_user"], "dana");
    // And with no row at all for today's sign-in, the same.
    let w = world().await;
    w.person("USER#dana-old", "dana-ortiz@acme.example", "active");
    w.linked("dana-old", DANA_ACCOUNT, "atlassian");
    assert_eq!(w.proof("dana").await, Proof::Proven(DANA_ACCOUNT.into()));
    assert_eq!(w.link_row("dana").unwrap()["method"], "atlassian");
}

#[tokio::test]
async fn another_persons_proof_never_moves() {
    let w = world().await;
    // Mara's own proof: another email.
    w.linked("mara", MARA_ACCOUNT, "code");
    assert_eq!(w.proof("dana").await, Proof::None);
    assert_eq!(w.account_row(MARA_ACCOUNT).unwrap()["linked_user"], "mara");
    // An invitation with Dana's email holds a proof (never real, but never trusted).
    w.person("USER#invite_1", "dana-ortiz@acme.example", "invited");
    w.linked("invite_1", DANA_ACCOUNT, "code");
    assert_eq!(w.proof("dana").await, Proof::None);
    assert_eq!(w.link_row("invite_1").unwrap()["account_id"], DANA_ACCOUNT);
    // A same-email sign-in that holds only a pick moves nothing.
    let w = world().await;
    w.person("USER#dana-old", "dana-ortiz@acme.example", "active");
    w.linked("dana-old", DANA_ACCOUNT, "manual");
    assert_eq!(w.proof("dana").await, Proof::None);
    assert!(w.link_row("dana-old").is_some());
}

#[test]
fn the_pure_rules() {
    assert_eq!(fl::check_own("dana", "dana"), fl::OwnLink::Proven);
    assert_eq!(fl::check_own("USER#dana", "dana"), fl::OwnLink::Proven);
    assert_eq!(fl::check_own("dana", ""), fl::OwnLink::Reclaim);
    assert_eq!(fl::check_own("dana", "mara"), fl::OwnLink::Held);
    assert!(fl::same_person("a@x.example", "A@X.example", "active"));
    assert!(!fl::same_person("", "", "active"));
    assert!(!fl::same_person("a@x.example", "a@x.example", "invited"));
    assert!(!fl::same_person("a@x.example", "b@x.example", "active"));
    let v = fl::needs_proof(&Proof::None, None, true);
    assert_eq!(v["atlassian"], true);
    assert_eq!(v["jira"]["state"], "not_linked");
    assert!(v["jira"]["method"].is_null());
}
