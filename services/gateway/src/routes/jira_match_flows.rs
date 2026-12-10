//! A person's Jira account matched automatically, changed, and refused,
//! through the real handlers against the AWS stand-in (`crate::fake_aws`).
//!
//! The rules: with no link, one Jira user that fits by email, else by a name
//! only one Jira user has, is linked with how it was matched; a person's own
//! pick or code always wins; "Not me" is remembered; one account is never
//! matched to two people; and none of it reads or writes the team's Jira
//! connection or GitHub installation (their records stay byte-identical).

use std::sync::Arc;

use axum::{extract::State, http::StatusCode, Extension, Json};
use serde_json::{json, Value};

use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::models::Claims;
use crate::AppState;

const TEAM: &str = "TEAM#acme";

struct World {
    f: Fake,
    state: Arc<AppState>,
}

fn world_with(f: Fake) -> World {
    let state = fake_aws::state_all_tables(&f.url);
    World { f, state }
}

async fn world() -> World {
    let f = fake_aws::start().await;
    // The team's own connections, which a personal match must leave alone.
    f.store.put(
        "jira-config",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#config")),
            ("forge_secret", json!("sealed-secret")),
            ("site", json!("acme.atlassian.net")),
        ],
    );
    f.store.put(
        "teams",
        &[
            ("team_id", json!(TEAM)),
            ("sk", json!("META")),
            ("github_installation_id", json!(4242)),
        ],
    );
    let w = world_with(f);
    w.person("USER#dana", "dana-ortiz@acme.example", "Dana Ortiz");
    w.person("USER#mara", "mara-lin@acme.example", "Mara Lin");
    w
}

impl World {
    fn person(&self, id: &str, email: &str, name: &str) {
        self.f.store.put(
            "users",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(id)),
                ("email", json!(email)),
                ("name", json!(name)),
                ("role", json!("member")),
                ("status", json!("active")),
            ],
        );
    }

    fn jira_user(&self, account: &str, name: &str, email: &str) {
        let mut item = vec![
            ("pk", json!(TEAM)),
            ("sk", json!(format!("JIRAUSER#{account}"))),
            ("name", json!(name)),
        ];
        if !email.is_empty() {
            item.push(("email", json!(email)));
        }
        self.f.store.put("settings", &item);
    }

    fn claims(&self, id: &str) -> Claims {
        let email = match id {
            "USER#dana" => "dana-ortiz@acme.example",
            "USER#dana2" => "d.ortiz@other.example",
            _ => "mara-lin@acme.example",
        };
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

    fn team_records(&self) -> Value {
        json!({
            "jira": self.f.store.items("jira-config", TEAM),
            "teams": self.f.store.items("teams", TEAM),
        })
    }

    async fn matched(&self, id: &str) -> (Option<String>, String, Option<(String, String)>) {
        super::foryou_link::linked_or_matched(
            &self.state,
            &self.claims(id),
            id.trim_start_matches("USER#"),
        )
        .await
    }

    fn link_row(&self, user: &str) -> Option<Value> {
        self.f
            .store
            .get("settings", TEAM, &format!("FORYOU#JIRA#{user}"))
    }
}

const DANA: &str = "557058:dana0001";
const OTHER: &str = "557058:dana0002";

#[tokio::test]
async fn an_email_match_is_stored_with_its_method_and_the_team_connection_is_untouched() {
    let w = world().await;
    w.jira_user(DANA, "D. Ortiz", "Dana-Ortiz@Acme.example");
    w.jira_user("557058:mara0001", "Mara Lin", "");
    let before = w.team_records();
    let (account, method, conflict) = w.matched("USER#dana").await;
    assert_eq!(account.as_deref(), Some(DANA));
    assert_eq!(method, "email");
    assert!(conflict.is_none());
    let row = w.link_row("dana").expect("the link is stored");
    assert_eq!(row["account_id"], DANA);
    assert_eq!(row["method"], "email");
    // The account row says who holds it, and how.
    let acct =
        w.f.store
            .get("settings", TEAM, &format!("JIRAUSER#{DANA}"))
            .unwrap();
    assert_eq!(acct["linked_user"], "dana");
    assert_eq!(acct["link_method"], "email");
    // The next read is the stored link, not a new match.
    let (again, m2, _) = w.matched("USER#dana").await;
    assert_eq!((again.as_deref(), m2.as_str()), (Some(DANA), "email"));
    // The team's Jira connection and installation are byte-identical, and
    // the only tables written are the settings (links) ones.
    assert_eq!(w.team_records(), before);
    let writes: Vec<String> =
        w.f.store
            .dynamo_calls()
            .into_iter()
            .filter(|(a, _)| {
                ["Put", "Update", "Delete", "Transact"]
                    .iter()
                    .any(|k| a.contains(k))
            })
            .map(|(_, t)| t)
            .collect();
    assert!(writes.iter().all(|t| t == "settings"), "{writes:?}");
}

#[tokio::test]
async fn a_name_only_one_jira_user_has_matches_when_atlassian_hides_the_email() {
    let w = world().await;
    w.jira_user(DANA, "Dana Ortiz", "");
    let (account, method, _) = w.matched("USER#dana").await;
    assert_eq!((account.as_deref(), method.as_str()), (Some(DANA), "name"));
    // Two Jira users with the name: no guess, for anyone.
    let w = world().await;
    w.jira_user(DANA, "Dana Ortiz", "");
    w.jira_user(OTHER, "dana ortiz", "");
    let (account, _, conflict) = w.matched("USER#dana").await;
    assert!(account.is_none() && conflict.is_none());
    assert!(w.link_row("dana").is_none());
}

#[tokio::test]
async fn one_jira_account_is_never_matched_to_two_people_both_are_asked() {
    let w = world().await;
    // A second CoderHelm person with the same display name.
    w.person("USER#dana2", "d.ortiz@other.example", "Dana Ortiz");
    w.jira_user(DANA, "Dana Ortiz", "");
    let (account, method, conflict) = w.matched("USER#dana").await;
    assert!(account.is_none(), "nobody is linked");
    assert!(method.is_empty());
    assert_eq!(conflict.as_ref().map(|c| c.0.as_str()), Some(DANA));
    assert!(w.link_row("dana").is_none());
    // The other person is asked too.
    let (a2, _, c2) = w.matched("USER#dana2").await;
    assert!(a2.is_none());
    assert_eq!(c2.as_ref().map(|c| c.0.as_str()), Some(DANA));
}

#[tokio::test]
async fn not_me_removes_a_match_and_it_is_never_made_again() {
    let w = world().await;
    w.jira_user(DANA, "D. Ortiz", "dana-ortiz@acme.example");
    let (account, _, _) = w.matched("USER#dana").await;
    assert_eq!(account.as_deref(), Some(DANA));
    let before = w.team_records();
    let res = super::foryou_link::not_me(
        State(w.state.clone()),
        Extension(w.claims("USER#dana")),
        Json(json!({"account_id": DANA})),
    )
    .await
    .expect("answers");
    assert_eq!(res.0["removed"], true);
    assert!(w.link_row("dana").is_none());
    let acct =
        w.f.store
            .get("settings", TEAM, &format!("JIRAUSER#{DANA}"))
            .unwrap();
    assert!(acct.get("linked_user").is_none());
    // Never again for that account.
    let (account, _, _) = w.matched("USER#dana").await;
    assert!(account.is_none());
    assert_eq!(w.team_records(), before);
}

impl World {
    async fn pick(&self, id: &str, account: &str) -> (StatusCode, Json<Value>) {
        super::foryou_link::pick(
            State(self.state.clone()),
            Extension(self.claims(id)),
            Json(json!({"account_id": account})),
        )
        .await
    }

    /// The person redeems a signed one-time code from Jira as `account`.
    async fn code_link(&self, id: &str, account: &str) -> (StatusCode, String) {
        let Json(made) =
            super::foryou_link::make_code(State(self.state.clone()), Extension(self.claims(id)))
                .await
                .expect("a code");
        let code = made["code"].as_str().unwrap().to_string();
        super::foryou_link::link_with_code(&self.state, TEAM, account, &code).await
    }

    async fn proven(&self, id: &str) -> Option<String> {
        super::foryou_link::proven_jira(&self.state, TEAM, id.trim_start_matches("USER#")).await
    }
}

#[tokio::test]
async fn a_pick_wins_over_a_match_and_never_takes_a_link_a_person_made_themselves() {
    let w = world().await;
    w.jira_user(DANA, "Dana Ortiz", "dana-ortiz@acme.example");
    let (a, m, _) = w.matched("USER#dana").await;
    assert_eq!((a.as_deref(), m.as_str()), (Some(DANA), "email"));
    // Mara picks Dana's account herself: she wins, Dana's match is gone.
    let before = w.team_records();
    let (code, body) = w.pick("USER#mara", DANA).await;
    assert_eq!(code, StatusCode::OK, "{}", body.0);
    assert_eq!(w.link_row("mara").unwrap()["method"], "manual");
    assert!(w.link_row("dana").is_none(), "the match was replaced");
    // Dana can't take it back by a pick: Mara linked it herself.
    assert_eq!(w.pick("USER#dana", DANA).await.0, StatusCode::CONFLICT);
    // Dana redeems her own signed code from Jira as that account: the code
    // outranks Mara's pick, which goes, and a pick never takes it back.
    let (code, words) = w.code_link("USER#dana", DANA).await;
    assert_eq!(code, StatusCode::OK, "{words}");
    assert_eq!(w.link_row("dana").unwrap()["method"], "code");
    assert!(w.link_row("mara").is_none(), "the pick was replaced");
    assert_eq!(w.pick("USER#mara", DANA).await.0, StatusCode::CONFLICT);
    // Re-picking her own code-linked account keeps the proof.
    assert_eq!(w.pick("USER#dana", DANA).await.0, StatusCode::OK);
    assert_eq!(w.link_row("dana").unwrap()["method"], "code");
    assert_eq!(w.proven("USER#dana").await.as_deref(), Some(DANA));
    // An id nobody on this site has is refused.
    let (code, _) = w.pick("USER#dana", "557058:madeup99").await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert_eq!(w.team_records(), before);
}

#[tokio::test]
async fn only_a_code_link_opens_actions_a_match_or_a_pick_only_shows_the_sprint() {
    let w = world().await;
    w.jira_user(DANA, "D. Ortiz", "dana-ortiz@acme.example");
    w.jira_user(OTHER, "Mara L.", "");
    // An automatic match is a link, but no proof.
    let (a, _, _) = w.matched("USER#dana").await;
    assert_eq!(a.as_deref(), Some(DANA));
    assert_eq!(
        super::foryou_link::linked_jira(&w.state, TEAM, "dana")
            .await
            .as_deref(),
        Some(DANA)
    );
    assert!(w.proven("USER#dana").await.is_none());
    // A pick is no proof either, even of an account nobody else holds.
    assert_eq!(w.pick("USER#mara", OTHER).await.0, StatusCode::OK);
    assert!(w.proven("USER#mara").await.is_none());
    // The code is.
    assert_eq!(w.code_link("USER#mara", OTHER).await.0, StatusCode::OK);
    assert_eq!(w.proven("USER#mara").await.as_deref(), Some(OTHER));
}

#[tokio::test]
async fn search_finds_the_sites_jira_users_by_name_or_email_and_hides_full_addresses() {
    let w = world().await;
    w.jira_user(DANA, "Dana Ortiz", "dana-ortiz@acme.example");
    w.jira_user(OTHER, "Mara Lin", "mara@acme.example");
    let ask = |q: &str| {
        super::foryou_link::search(
            State(w.state.clone()),
            Extension(w.claims("USER#dana")),
            axum::extract::Query(super::foryou_link::SearchQuery { q: q.into() }),
        )
    };
    let r = ask("ortiz").await.unwrap().0;
    assert_eq!(r["users"].as_array().unwrap().len(), 1);
    assert_eq!(r["users"][0]["account_id"], DANA);
    assert_eq!(r["users"][0]["email_hint"], "d***@acme.example");
    // A partial address finds nobody (no probing of addresses); the whole
    // address the person already knows does.
    assert_eq!(ask("mara@acme").await.unwrap().0["users"], json!([]));
    let r = ask("mara@acme.example").await.unwrap().0;
    assert_eq!(r["users"][0]["account_id"], OTHER);
    // Nothing (or one letter) typed lists the likeliest people first, with why.
    let r = ask("d").await.unwrap().0;
    assert_eq!(r["users"][0]["account_id"], DANA);
    assert!(r["users"][0]["reason"].as_str().unwrap().len() > 3);
    assert_eq!(r["users"].as_array().unwrap().len(), 2);
    assert_eq!(
        ask("").await.unwrap().0["users"].as_array().unwrap().len(),
        2
    );
}

#[tokio::test]
async fn an_account_another_person_linked_is_never_listed_and_a_pick_names_who_was_linked() {
    let w = world().await;
    w.jira_user(DANA, "Dana Ortiz", "dana-ortiz@acme.example");
    w.jira_user(OTHER, "Mara Lin", "");
    let (code, body) = w.pick("USER#mara", OTHER).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(body.0["name"], "Mara Lin");
    assert_eq!(body.0["account_id"], OTHER);
    let r = super::foryou_link::search(
        State(w.state.clone()),
        Extension(w.claims("USER#dana")),
        axum::extract::Query(super::foryou_link::SearchQuery { q: String::new() }),
    )
    .await
    .unwrap()
    .0;
    let ids: Vec<&str> = r["users"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u["account_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec![DANA]);
}
