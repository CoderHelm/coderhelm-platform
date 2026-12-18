//! Giving a ticket needs the person's proven Jira link, through the real
//! handlers against the AWS stand-in (`crate::fake_aws`).
//!
//! The rules: a code from Jira or Atlassian sign-in proves the account, and
//! so does the person's own pick when nobody else links or fits it and the
//! Jira name is theirs (or an admin confirmed it); a match never does; a give without proof answers what the sheet
//! needs to prove it in place; a proven link whose account row names nobody
//! is claimed back, and one whose row names another person proves nothing;
//! and an email alone never carries a link from one sign-in to another.

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension,
};
use serde_json::{json, Value};

use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::identity::{self as fl, Proof, Why};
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

    /// The account row with extra fields (an admin's confirm or flag).
    fn account_flags(&self, account: &str, name: &str, holder: &str, extra: &[(&str, Value)]) {
        let mut item = vec![
            ("pk", json!(TEAM)),
            ("sk", json!(format!("JIRAUSER#{account}"))),
            ("name", json!(name)),
            ("linked_user", json!(holder)),
            ("link_method", json!("manual")),
        ];
        item.extend(extra.iter().cloned());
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
async fn an_unconfirmed_match_asks_for_the_code() {
    let w = world().await;
    for method in ["email", "name"] {
        w.linked("dana", DANA_ACCOUNT, method);
        assert_eq!(
            w.proof("dana").await,
            Proof::Unproven {
                account: DANA_ACCOUNT.into(),
                method: LinkMethod::parse(method),
                why: Why::Unconfirmed,
            }
        );
        let (code, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
        assert_eq!(code, StatusCode::CONFLICT, "{method}");
        assert_eq!(body["needs"], "jira_proof");
        assert_eq!(body["jira"]["state"], "unproven");
        assert_eq!(body["jira"]["why"], "unconfirmed");
        assert_eq!(body["jira"]["name"], "Dana Ortiz");
        assert_eq!(w.link_row("dana").unwrap()["method"], method);
    }
}

#[tokio::test]
async fn an_uncontested_confirmed_pick_with_matching_names_gives_and_routes() {
    let w = world().await;
    // "Yes, that's me": Dana's own pick. Her email's usual form is the
    // Jira name, and nobody else links or fits the account.
    w.linked("dana", DANA_ACCOUNT, "manual");
    assert_eq!(w.proof("dana").await, Proof::Proven(DANA_ACCOUNT.into()));
    assert_eq!(
        fl::jira(&w.state, TEAM, "dana").await.state,
        fl::JiraState::Linked
    );
    assert_eq!(
        fl::proven_jira(&w.state, TEAM, "dana").await.as_deref(),
        Some(DANA_ACCOUNT)
    );
    let (_, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
    assert_ne!(body["needs"], "jira_proof", "{body}");
    // Routing: the ticket assigned to that account is Dana's, so a run for
    // it goes to her machine.
    assert_eq!(
        crate::identity::member_of_jira_account(&w.state, TEAM, DANA_ACCOUNT)
            .await
            .as_deref(),
        Some("USER#dana")
    );
    // Accents and case in the Jira name don't matter.
    w.jira_user(DANA_ACCOUNT, "DANA ÓRTIZ");
    w.hold(DANA_ACCOUNT, "dana", "manual");
    assert_eq!(w.proof("dana").await, Proof::Proven(DANA_ACCOUNT.into()));
}

#[tokio::test]
async fn a_contested_pick_asks_for_the_code_and_routes_nowhere() {
    // Another member's row names the same account.
    let w = world().await;
    w.linked("dana", DANA_ACCOUNT, "manual");
    w.f.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("FORYOU#JIRA#mara")),
            ("account_id", json!(DANA_ACCOUNT)),
            ("method", json!("name")),
        ],
    );
    assert!(matches!(
        w.proof("dana").await,
        Proof::Unproven {
            why: Why::Contested,
            ..
        }
    ));
    assert_eq!(
        fl::jira(&w.state, TEAM, "dana").await.state,
        fl::JiraState::Contested
    );
    assert_eq!(
        crate::identity::member_of_jira_account(&w.state, TEAM, DANA_ACCOUNT).await,
        None
    );
    let (code, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(body["jira"]["why"], "contested");
    assert!(body["error"].as_str().unwrap().contains("Another member"));
    // Another member whose email fits the same Jira name.
    let w = world().await;
    w.linked("dana", DANA_ACCOUNT, "manual");
    w.person("USER#dortiz", "d.ortiz@acme.example", "active");
    assert!(matches!(
        w.proof("dana").await,
        Proof::Unproven {
            why: Why::Contested,
            ..
        }
    ));
    // A code still proves it.
    w.linked("dana", DANA_ACCOUNT, "code");
    assert_eq!(w.proof("dana").await, Proof::Proven(DANA_ACCOUNT.into()));
}

#[tokio::test]
async fn a_pick_whose_jira_name_isnt_theirs_asks_for_the_code_unless_an_admin_confirmed_it() {
    let w = world().await;
    w.jira_user("557058:sam0001", "Sam Reed");
    w.linked("dana", "557058:sam0001", "manual");
    assert!(matches!(
        w.proof("dana").await,
        Proof::Unproven {
            why: Why::NamesDiffer,
            ..
        }
    ));
    assert_eq!(
        fl::jira(&w.state, TEAM, "dana").await.state,
        fl::JiraState::NameMismatch
    );
    let (code, body) = w.give_preview("USER#dana", "dana-ortiz@acme.example").await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(body["jira"]["why"], "names_differ");
    assert!(body["error"].as_str().unwrap().contains("Sam Reed"));
    // An admin confirmed it.
    w.account_flags(
        "557058:sam0001",
        "Sam Reed",
        "dana",
        &[("admin_confirmed_by", json!("mara"))],
    );
    assert_eq!(
        w.proof("dana").await,
        Proof::Proven("557058:sam0001".into())
    );
    // An admin flagged it: the code, even with matching names.
    let w = world().await;
    w.linked("dana", DANA_ACCOUNT, "manual");
    w.account_flags(
        DANA_ACCOUNT,
        "Dana Ortiz",
        "dana",
        &[("admin_flagged", json!(true))],
    );
    assert!(matches!(
        w.proof("dana").await,
        Proof::Unproven {
            why: Why::Flagged,
            ..
        }
    ));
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
async fn an_email_alone_never_carries_a_link_to_another_sign_in() {
    let w = world().await;
    // Another sign-in with Dana's email proved the account there. Today's
    // sign-in has nothing: it proves again, nothing moves.
    w.person("USER#dana-old", "dana-ortiz@acme.example", "active");
    w.linked("dana-old", DANA_ACCOUNT, "code");
    assert_eq!(w.proof("dana").await, Proof::None);
    assert!(w.link_row("dana").is_none());
    assert_eq!(w.link_row("dana-old").unwrap()["method"], "code");
    assert_eq!(
        w.account_row(DANA_ACCOUNT).unwrap()["linked_user"],
        "dana-old"
    );
    // Today's sign-in picking the same account: it's held, so it's no link.
    w.linked("dana", DANA_ACCOUNT, "manual");
    w.hold(DANA_ACCOUNT, "dana-old", "code");
    assert_eq!(w.proof("dana").await, Proof::Held(DANA_ACCOUNT.into()));
    assert_eq!(
        fl::jira(&w.state, TEAM, "dana").await.state,
        fl::JiraState::Contested
    );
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
    assert_eq!(fl::pick_holds(false, false, false, true), Ok(()));
    assert_eq!(fl::pick_holds(false, true, false, false), Ok(()));
    assert_eq!(fl::pick_holds(true, true, false, true), Err(Why::Flagged));
    assert_eq!(fl::pick_holds(false, true, true, true), Err(Why::Contested));
    assert_eq!(
        fl::pick_holds(false, false, false, false),
        Err(Why::NamesDiffer)
    );
    let v = fl::needs_proof(&Proof::None, None, true);
    assert_eq!(v["atlassian"], true);
    assert_eq!(v["jira"]["state"], "not_linked");
    assert!(v["jira"]["method"].is_null());
}
