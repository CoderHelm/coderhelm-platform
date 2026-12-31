//! A team of its own for another GitHub account, through the real routes
//! against the AWS stand-in: who gets one, and what never happens.

use axum::{
    body::Body,
    http::{header, Method, Request, StatusCode},
};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::auth::{connect_team, trip_session};
use super::installation_link::{link_one_of, GithubWho, Linked, Proof};
use super::installation_link_flows::{
    location, sent_from_github, state_of, world, World, GITHUB_ID, TEAM, USER, WHO,
};
use super::link_intent;
use crate::auth::jwt::{self, SignInProof};
use crate::middleware::auth::SESSION_TTL_SECS;

const CONNECT: &str = "/auth/github?purpose=team_link&installation_id=";
const ANOTHER: &str = "/auth/github?purpose=team_link&another=1";
const LEE: &str = "USER#lee";
const LEE_TEAM: &str = "TEAM#lee";

/// Dana's team is at work on acme's repositories, with settings, a key and a
/// colleague. Dana also has a GitHub account of their own.
async fn at_work() -> World {
    let w = world().await;
    w.team(TEAM, Some((30, "acme")));
    w.repo(TEAM, "acme/web", true);
    w.member(TEAM, "USER#colleague", "admin", None);
    for sk in ["READERS", "SETTINGS#WORKFLOW", "APIKEY#k1", "JIRA#CONFIG"] {
        let row = [
            ("pk", json!(TEAM)),
            ("sk", json!(sk)),
            ("enabled", json!(true)),
        ];
        w.f.store.put("settings", &row);
    }
    w
}

fn visible() -> Vec<(u64, String)> {
    vec![(30, "acme".into()), (10, "dana".into())]
}

fn session_of(w: &World, user: &str, team: &str, role: &str, via: &str) -> String {
    jwt::create_session_token(
        user,
        team,
        "dana@acme.example",
        role,
        None,
        &SignInProof::new(false, via),
        &w.state.secrets.jwt_secret,
        SESSION_TTL_SECS,
    )
    .unwrap()
}

/// What one trip to GitHub and back leaves a browser with.
struct Back {
    to: String,
    said: String,
    /// The choice's cookie, `name=value`.
    choice: Option<String>,
    session: String,
}

impl Back {
    fn cookies(&self) -> String {
        [
            Some(format!("__Host-coderhelm_session={}", self.session)),
            self.choice.clone(),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join("; ")
    }
}

async fn trip(
    w: &World,
    uri: &str,
    session: &str,
    who: GithubWho<'_>,
    seen: &[(u64, String)],
) -> Back {
    let start = w.start(uri, session).await;
    let headers = sent_from_github(&start);
    let now = chrono::Utc::now().timestamp();
    let key = &w.state.secrets.jwt_secret;
    let trip = link_intent::read(key, &headers, &state_of(&start), now).expect("a trip");
    let token = trip_session(&w.state, &headers, Some(&trip)).expect("their session");
    let res = connect_team(&w.state, token, Some(&trip), who, seen)
        .await
        .unwrap();
    let to = location(&res);
    let set: Vec<&str> = res
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    let cookie = |name: &str| {
        let c = set.iter().find(|c| c.starts_with(name))?;
        if name.contains("team_choice") {
            // No page can read it, no other site can send it.
            for flag in ["HttpOnly", "Secure", "SameSite=Strict"] {
                assert!(c.contains(flag), "{c}");
            }
        }
        Some(c.split(';').next().unwrap().to_string())
    };
    Back {
        said: to
            .split_once("github_link=")
            .map(|(_, w)| w.to_string())
            .unwrap_or_default(),
        to,
        choice: cookie("__Host-coderhelm_team_choice="),
        session: cookie("__Host-coderhelm_session=")
            .unwrap()
            .split_once('=')
            .unwrap()
            .1
            .to_string(),
    }
}

async fn ask(
    w: &World,
    method: Method,
    uri: &str,
    cookies: &str,
    body: Value,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-forwarded-for", "203.0.113.9")
        .header(header::COOKIE, cookies)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = crate::build_app(w.state.clone())
        .oneshot(req)
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

const CHOICE: &str = "/api/github/team-choice";

async fn shown(w: &World, cookies: &str) -> (StatusCode, Value) {
    ask(w, Method::GET, CHOICE, cookies, json!({})).await
}

async fn yes(w: &World, cookies: &str) -> (StatusCode, Value) {
    ask(w, Method::POST, CHOICE, cookies, json!({})).await
}

fn teams(w: &World) -> usize {
    w.f.store.rows("teams").len()
}

/// Dana is taken off `team`.
async fn leave(w: &World, team: &str) {
    use aws_sdk_dynamodb::types::AttributeValue;
    let gone = w.state.dynamo.delete_item().table_name("users");
    gone.key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S(USER.into()))
        .send()
        .await
        .unwrap();
}

/// Every row that isn't about counting requests or the choice itself.
fn everything(w: &World) -> Vec<Value> {
    ["teams", "main", "users", "repos", "settings"]
        .iter()
        .flat_map(|t| w.f.store.rows(t))
        .filter(|r| {
            let pk = r["pk"].as_str().unwrap_or("");
            !["TEAM_CHOICE#", "RATELIMIT#"]
                .iter()
                .any(|p| pk.starts_with(p))
                && !pk.to_lowercase().contains("signup")
        })
        .map(|mut r| {
            // Any request says the person was here.
            r.as_object_mut().unwrap().remove("last_seen_at");
            r
        })
        .collect()
}

fn of(team: &str, rows: Vec<Value>) -> Vec<Value> {
    rows.into_iter()
        .filter(|r| r["pk"] == team || r["team_id"] == team)
        .collect()
}

/// The way there with the second account under another GitHub login: whatever
/// comes of it, who they are on the team they came from stays, and so does
/// the login their session has.
#[tokio::test]
async fn another_login_changes_nothing_on_the_team_they_came_from() {
    let w = at_work().await;
    w.team("TEAM#secret", Some((50, "globex")));
    w.member(TEAM, USER, "owner", Some(4242));
    let before = everything(&w);
    let seen = [visible(), vec![(40, "side".into()), (50, "globex".into())]].concat();
    for uri in [
        format!("{CONNECT}40"),
        format!("{CONNECT}50"),
        format!("{CONNECT}60"),
        format!("{CONNECT}10"),
        ANOTHER.to_string(),
    ] {
        let back = trip(&w, &uri, &w.session("owner"), WHO, &seen).await;
        let claims = jwt::validate_token(&back.session, &w.state.secrets.jwt_secret).unwrap();
        assert_eq!(claims.github_login, None, "{uri}");
        assert_eq!(before, everything(&w), "{uri}: {}", back.said);
        if back.choice.is_some() {
            let (status, made) = yes(&w, &back.cookies()).await;
            assert_eq!(status, StatusCode::OK, "{made}");
            assert_eq!(of(TEAM, before), of(TEAM, everything(&w)));
            break;
        }
    }
    assert_eq!(teams(&w), 3, "it went all the way");
}

/// Connecting for a team and making a team for the same account at the same
/// moment: one of them gets it.
#[tokio::test]
async fn a_connect_and_a_new_team_never_share_an_installation() {
    // Ownership was recorded for the team before, and never.
    for recorded in [true, false] {
        for delay in [0, 3, 9] {
            let w = at_work().await;
            w.team(LEE_TEAM, None);
            if recorded {
                let row = [
                    ("pk", json!("INSTALLATION#10")),
                    ("sk", json!("OWNER")),
                    ("team_id", json!(LEE_TEAM)),
                    ("decided_at", json!("2026-01-01T00:00:00Z")),
                ];
                w.f.store.put("settings", &row);
            }
            let uri = format!("{CONNECT}10");
            let back = trip(&w, &uri, &w.session("owner"), WHO, &visible()).await;
            w.f.store.hold_calls(20);
            let c = back.cookies();
            let connect = async {
                tokio::time::sleep(std::time::Duration::from_millis(delay * 10)).await;
                super::installation_link::link(&w.state, LEE_TEAM, 10, "dana", 888, true).await
            };
            let (made, linked) = tokio::join!(yes(&w, &c), connect);
            let held = w.f.store.rows("teams");
            let held = held.iter().filter(|t| t["github_installation_id"] == 10);
            assert_eq!(held.count(), 1, "{made:?} {linked:?}");
            assert_ne!(
                made.0 == StatusCode::OK,
                matches!(linked, Linked::Yes { .. }),
                "one of them, and only one, is told it worked"
            );
        }
    }
}

/// The app taken off the second account and put back on: its team has it
/// again, by GitHub's event or by the person's own way there, and no third
/// team is made. The first team's comes back the same way.
#[tokio::test]
async fn an_account_whose_app_was_removed_goes_back_to_its_team() {
    async fn made(w: &World) -> String {
        let uri = format!("{CONNECT}10");
        let back = trip(w, &uri, &w.session("owner"), WHO, &visible()).await;
        let (_, made) = yes(w, &back.cookies()).await;
        made["team_id"].as_str().unwrap().to_string()
    }
    let w = at_work().await;
    w.member(TEAM, USER, "owner", Some(GITHUB_ID));
    let team = made(&w).await;
    for (off, on, of, account) in [(10, 11, team.as_str(), "dana"), (30, 31, TEAM, "acme")] {
        let gone = super::installation_owner::unlink(&w.state, of, off, true).await;
        assert_eq!(gone, Ok(true));
        assert_eq!(
            w.installs(on, account, GITHUB_ID).await.as_deref(),
            Some(of)
        );
        assert_eq!(w.installation(of), Some(on));
    }
    // An account none of their teams had joins none of the two.
    assert_eq!(w.installs(77, "side", GITHUB_ID).await, None);
    // The event never came: their own way there finds it.
    for uri in [format!("{CONNECT}12"), ANOTHER.to_string()] {
        let had = w.installation(&team).unwrap();
        let gone = super::installation_owner::unlink(&w.state, &team, had, true).await;
        assert_eq!(gone, Ok(true));
        let seen = [(31, "acme".into()), (12, "dana".into())];
        let back = trip(&w, &uri, &w.session("owner"), WHO, &seen).await;
        let (_, body) = shown(&w, &back.cookies()).await;
        assert_eq!(
            (&body["kind"], &body["team"]["team_id"]),
            (&json!("yours"), &json!(team))
        );
        assert_eq!(w.installation(&team), Some(12));
    }
    assert_eq!(teams(&w), 2);
    // Somebody who only works in that team is asked about one of their own.
    let gone = super::installation_owner::unlink(&w.state, &team, 12, true).await;
    assert_eq!(gone, Ok(true));
    w.member(&team, USER, "member", Some(GITHUB_ID));
    let seen = [(31, "acme".into()), (13, "dana".into())];
    let back = trip(&w, ANOTHER, &w.session("owner"), WHO, &seen).await;
    let (_, body) = shown(&w, &back.cookies()).await;
    assert_eq!(body["kind"], "new_team");
    assert_eq!(w.installation(&team), None);
}

/// The account doesn't go back by itself to a team that never lost it to an
/// uninstall, nor from outside to one with a sign-in of its own or that moved.
#[tokio::test]
async fn an_account_goes_back_only_where_it_may() {
    for case in ["let go", "okta", "moved", "open"] {
        let w = at_work().await;
        w.member(TEAM, USER, "owner", Some(GITHUB_ID));
        w.team(LEE_TEAM, Some((10, "dana")));
        w.member(LEE_TEAM, USER, "owner", Some(GITHUB_ID));
        let gone = super::installation_owner::unlink(&w.state, LEE_TEAM, 10, case != "let go");
        assert_eq!(gone.await, Ok(true));
        let rule = match case {
            "okta" => Some((super::require_sso::RULE_ATTR, "okta")),
            "moved" => Some(("moved_to", "https://coderhelm.acme.example")),
            _ => None,
        };
        if let Some((what, is)) = rule {
            let row = [
                ("pk", json!(LEE_TEAM)),
                ("sk", json!(super::sign_in::TEAM_RULE_SK)),
                (what, json!(is)),
            ];
            w.f.store.put("settings", &row);
        }
        // From another team's session first, then as GitHub's own event.
        let seen = [(30, "acme".into()), (12, "dana".into())];
        let back = trip(&w, &format!("{CONNECT}12"), &w.session("owner"), WHO, &seen).await;
        let (_, body) = shown(&w, &back.cookies()).await;
        let connected = w.installation(LEE_TEAM).is_some();
        assert_eq!(connected, case == "open", "{case}");
        let by_event = w.installs(12, "dana", GITHUB_ID).await;
        let want = match case {
            // Connected by now: nothing is left for the event.
            "open" => (None, "choose_team", json!("yours")),
            "let go" => (None, "choose_team", json!("new_team")),
            "okta" => (Some(LEE_TEAM), "own_sign_in", Value::Null),
            _ => (None, "own_sign_in", Value::Null),
        };
        let got = (
            by_event.as_deref(),
            back.said.as_str(),
            body["kind"].clone(),
        );
        assert_eq!(got, want, "{case}");
        let connected = w.installation(LEE_TEAM).is_some();
        assert_eq!(connected, matches!(case, "open" | "okta"), "{case}");
    }
}

/// Someone whose sign-in is one GitHub login makes a team with another: both
/// teams are in their list from either.
#[tokio::test]
async fn a_team_made_with_another_login_is_in_the_list_from_both() {
    let w = at_work().await;
    let mut me = w.f.store.get("users", TEAM, USER).unwrap();
    me["gsi1pk"] = json!(format!("GHUSER#{}", USER.trim_start_matches("USER#")));
    me["gsi1sk"] = json!(TEAM);
    me["gsi2pk"] = json!("EMAIL#dana@acme.example");
    me["gsi2sk"] = json!(TEAM);
    let row: Vec<(&str, Value)> = me
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    w.f.store.put("users", &row);
    let back = trip(&w, ANOTHER, &w.session("owner"), WHO, &visible()).await;
    let (_, made) = yes(&w, &back.cookies()).await;
    let new = made["team_id"].as_str().unwrap();
    for on in [TEAM, new] {
        let c = format!(
            "__Host-coderhelm_session={}",
            session_of(&w, USER, on, "owner", "google")
        );
        let (_, list) = ask(&w, Method::GET, "/api/teams", &c, json!({})).await;
        let mut ids: Vec<&str> = list["teams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["team_id"].as_str().unwrap())
            .collect();
        ids.sort();
        let mut both = [TEAM, new];
        both.sort();
        assert_eq!(ids, both, "on {on}");
    }
}

/// An installation GitHub won't speak about doesn't hide the ones after it,
/// and one a self-hosted install serves is taken.
#[tokio::test]
async fn one_that_cant_be_read_or_is_an_installs_hides_no_other() {
    let w = at_work().await;
    let row = [
        ("pk", json!("HYBRIDGH#90")),
        ("sk", json!("LINK")),
        ("install_id", json!("ins-1")),
    ];
    w.f.store.put("settings", &row);
    // GitHub can't be asked here with a token, so 80 has no answer.
    let who = GithubWho {
        proof: Proof::Token("none"),
        ..WHO
    };
    let seen = [
        visible(),
        vec![(80, "suspended".into()), (90, "dana".into())],
    ]
    .concat();
    let alone = trip(&w, &format!("{CONNECT}80"), &w.session("owner"), who, &seen).await;
    assert_eq!(alone.said, "server");
    let alone = trip(&w, &format!("{CONNECT}90"), &w.session("owner"), who, &seen).await;
    assert_eq!(alone.said, "owned_elsewhere");
    let back = trip(&w, ANOTHER, &w.session("owner"), who, &seen).await;
    let (_, body) = shown(&w, &back.cookies()).await;
    assert_eq!(
        (&body["kind"], &body["account"]),
        (&json!("new_team"), &json!("dana"))
    );
    // An install that took it between the question and the answer keeps it.
    let row = [
        ("pk", json!("HYBRIDGH#10")),
        ("sk", json!("LINK")),
        ("install_id", json!("ins-1")),
    ];
    w.f.store.put("settings", &row);
    assert_eq!(yes(&w, &back.cookies()).await.0, StatusCode::CONFLICT);
    assert_eq!(teams(&w), 1);
}

/// A session a team's Okta signed in speaks for that team: the same choice,
/// the same person, and the only difference is how they signed in.
#[tokio::test]
async fn a_session_held_to_a_team_makes_none() {
    use axum::{extract::State, Extension};
    let w = at_work().await;
    let uri = format!("{CONNECT}10");
    let back = trip(&w, &uri, &w.session("owner"), WHO, &visible()).await;
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(header::COOKIE, back.cookies().parse().unwrap());
    let mut claims = jwt::validate_token(&back.session, &w.state.secrets.jwt_secret).unwrap();
    for held in [true, false] {
        claims.held = held;
        let r = super::second_team::show(
            State(w.state.clone()),
            Extension(claims.clone()),
            headers.clone(),
        )
        .await;
        assert_eq!(r.is_err(), held);
    }
    for handler in ["second_team::show", "second_team::create"] {
        assert!(super::oidc_signin::HELD_REFUSED.contains(&handler));
    }
}

/// The whole way: connect another account, say yes, work there.
#[tokio::test]
async fn another_account_gets_a_team_of_its_own_with_its_maker_alone() {
    let w = at_work().await;
    let before = everything(&w);
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    assert_eq!(back.said, "choose_team");
    assert_eq!(teams(&w), 1, "asking makes nothing");
    let c = back.cookies();
    let (status, body) = shown(&w, &c).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], "new_team");
    assert_eq!(body["account"], "dana");
    assert_eq!(body["account_type"], "User");
    assert_eq!(body["current_team"], "acme");

    // Whatever the page sends changes nothing.
    let lies = json!({"installation_id": 99, "account": "evil", "team_id": TEAM});
    let (status, made) = ask(&w, Method::POST, CHOICE, &c, lies).await;
    assert_eq!(status, StatusCode::OK, "{made}");
    let team = made["team_id"].as_str().unwrap().to_string();
    assert_eq!(made["org"], "dana");
    assert_ne!(team, TEAM);
    assert_eq!(teams(&w), 2);
    assert_eq!(w.installation(&team), Some(10));

    // Its maker is alone in it, and nothing came along.
    let people = w.f.store.items("users", &team);
    assert_eq!(people.len(), 1);
    assert_eq!(people[0]["sk"], USER);
    assert_eq!(people[0]["role"], "owner");
    assert_eq!(people[0]["github_id"], GITHUB_ID);
    let kept: Vec<Value> = w.f.store.items("settings", &team);
    assert!(
        kept.iter()
            .all(|r| r["sk"].as_str().unwrap().contains("TOKEN_LIMIT")
                || r["action"] == "team_created"),
        "{kept:?}"
    );
    assert!(kept
        .iter()
        .any(|r| r["sk"].as_str().unwrap().contains("TOKEN_LIMIT")));
    assert!(!crate::bases::readers_enabled(&w.state, &team).await);
    assert!(w
        .f
        .store
        .items("repos", &team)
        .iter()
        .all(|r| r["enabled"] == false));

    // The team they came from is as it was.
    assert_eq!(of(TEAM, before), of(TEAM, everything(&w)));

    // Pressed again, from anywhere: the same team.
    let (status, again) = yes(&w, &c).await;
    assert_eq!((status, &again), (StatusCode::OK, &made));
    let (_, body) = shown(&w, &c).await;
    assert_eq!(body["kind"], "yours");
    assert_eq!(body["team"], made);
    assert_eq!(teams(&w), 2);

    // And they can open it, and it is in their list.
    let (status, _) = ask(
        &w,
        Method::POST,
        "/api/teams/switch",
        &c,
        json!({"team_id": team}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, list) = ask(&w, Method::GET, "/api/teams", &c, json!({})).await;
    let listed: Vec<&Value> = list["teams"].as_array().unwrap().iter().collect();
    assert!(
        listed.iter().any(|t| t["team_id"] == made["team_id"]),
        "{list}"
    );
}

/// Only an account GitHub says they run; nothing about a team they aren't on.
#[tokio::test]
async fn an_account_they_dont_run_or_that_has_a_team_is_never_offered() {
    let w = at_work().await;
    w.team("TEAM#secret", Some((50, "globex")));
    let seen = [visible(), vec![(40, "side".into()), (50, "globex".into())]].concat();
    for (id, word) in [
        (40, "not_yours"),
        (50, "owned_elsewhere"),
        (60, "none_visible"),
    ] {
        let uri = format!("{CONNECT}{id}");
        let back = trip(&w, &uri, &w.session("owner"), WHO, &seen).await;
        assert_eq!(back.said, word);
        assert!(back.choice.is_none(), "{word}");
        assert!(!back.to.contains("secret"));
        assert_eq!(yes(&w, &back.cookies()).await.0, StatusCode::NOT_FOUND);
    }
    assert_eq!(teams(&w), 2);
    // An invite they haven't taken doesn't put them on the team.
    w.member("TEAM#secret", USER, "member", None);
    let mut invited = w.f.store.get("users", "TEAM#secret", USER).unwrap();
    invited["status"] = json!("invited");
    let row: Vec<(&str, Value)> = invited
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    w.f.store.put("users", &row);
    let back = trip(&w, &format!("{CONNECT}50"), &w.session("owner"), WHO, &seen).await;
    assert_eq!(back.said, "owned_elsewhere");
    // On it, they are shown the way there, for as long as they are.
    w.member("TEAM#secret", USER, "member", None);
    let back = trip(&w, &format!("{CONNECT}50"), &w.session("owner"), WHO, &seen).await;
    let (_, body) = shown(&w, &back.cookies()).await;
    assert_eq!(body["kind"], "yours");
    assert_eq!(
        body["team"],
        json!({"team_id": "TEAM#secret", "org": "globex"})
    );
    assert_eq!(
        yes(&w, &back.cookies()).await.0,
        StatusCode::NOT_FOUND,
        "nothing to make"
    );
    leave(&w, "TEAM#secret").await;
    assert_eq!(shown(&w, &back.cookies()).await.0, StatusCode::NOT_FOUND);
}

/// The choice is one person's, in one browser, from one team, for a while.
#[tokio::test]
async fn a_choice_serves_only_who_was_asked_and_only_for_a_while() {
    let w = at_work().await;
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    let choice = back.choice.clone().unwrap();
    let name = choice.split_once('=').unwrap().1.to_string();
    assert!(
        !format!("{:?}", w.f.store.rows("settings")).contains(&name),
        "the stored record doesn't give the cookie away"
    );
    let with = |session: String| format!("__Host-coderhelm_session={session}; {choice}");
    // Somebody else on the same team with the same cookie.
    let other = with(session_of(&w, "USER#colleague", TEAM, "admin", "google"));
    // The person without it, and with a made-up one.
    let bare = format!("__Host-coderhelm_session={}", back.session);
    let made_up = format!("{bare}; __Host-coderhelm_team_choice=AAAA");
    // A session a team's Okta signed in.
    let held = with(session_of(&w, USER, TEAM, "owner", "okta"));
    for c in [&other, &bare, &made_up, &held] {
        assert!(!shown(&w, c).await.0.is_success(), "{c}");
        assert!(!yes(&w, c).await.0.is_success(), "{c}");
    }
    // From another team of theirs: the question was about the first.
    w.team(LEE_TEAM, None);
    w.member(LEE_TEAM, USER, "owner", None);
    let elsewhere = with(session_of(&w, USER, LEE_TEAM, "owner", "google"));
    assert_eq!(yes(&w, &elsewhere).await.0, StatusCode::NOT_FOUND);
    // Too late.
    let mut row =
        w.f.store
            .rows("settings")
            .into_iter()
            .find(|r| r["pk"].as_str().unwrap().starts_with("TEAM_CHOICE#"))
            .unwrap();
    row["until"] = json!(chrono::Utc::now().timestamp() - 1);
    let row: Vec<(&str, Value)> = row
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    w.f.store.put("settings", &row);
    assert_eq!(shown(&w, &back.cookies()).await.0, StatusCode::NOT_FOUND);
    assert_eq!(yes(&w, &back.cookies()).await.0, StatusCode::NOT_FOUND);
    assert_eq!(teams(&w), 2, "nothing was made");
}

/// Two presses at once make one team; two people wanting one organization
/// make one team, and the second is told it is taken.
#[tokio::test]
async fn presses_at_the_same_moment_make_one_team() {
    let w = at_work().await;
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    w.f.store.hold_calls(20);
    let c = back.cookies();
    let (a, b) = tokio::join!(yes(&w, &c), yes(&w, &c));
    assert_eq!(a.0, StatusCode::OK, "{}", a.1);
    assert_eq!(a, b);
    assert_eq!(teams(&w), 2);

    let w = at_work().await;
    w.team(LEE_TEAM, Some((70, "lee")));
    w.repo(LEE_TEAM, "lee/notes", true);
    w.member(LEE_TEAM, LEE, "owner", None);
    let seen = [visible(), vec![(20, "side".into())]].concat();
    let runs = GithubWho {
        proof: Proof::Runs(&[20]),
        ..WHO
    };
    let lee = GithubWho {
        id: 888,
        login: "lee",
        proof: Proof::Runs(&[20]),
    };
    let uri = format!("{CONNECT}20");
    let one = trip(&w, &uri, &w.session("owner"), runs, &seen).await;
    let lees = session_of(&w, LEE, LEE_TEAM, "owner", "google");
    let two = trip(&w, &uri, &lees, lee, &seen).await;
    w.f.store.hold_calls(20);
    let (one, two) = (one.cookies(), two.cookies());
    let (a, b) = tokio::join!(yes(&w, &one), yes(&w, &two));
    let mut codes = [a.0, b.0];
    codes.sort();
    assert_eq!(codes, [StatusCode::OK, StatusCode::CONFLICT], "{a:?} {b:?}");
    assert_eq!(teams(&w), 3);
    let held = w.f.store.rows("teams");
    let held = held.iter().filter(|t| t["github_installation_id"] == 20);
    assert_eq!(held.count(), 1);
}

/// A team another way of connecting reached first keeps the installation.
#[tokio::test]
async fn an_account_connected_meanwhile_is_not_taken() {
    let w = at_work().await;
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    w.team(LEE_TEAM, Some((10, "dana")));
    let (status, body) = yes(&w, &back.cookies()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "owned_elsewhere");
    assert!(!body.to_string().contains("lee"));
    assert_eq!(w.installation(LEE_TEAM), Some(10));
    assert_eq!(teams(&w), 2);
}

/// A claim holds only while no other team has claimed since it was read.
#[tokio::test]
async fn of_two_claims_on_one_installation_the_second_fails() {
    use aws_sdk_dynamodb::types::TransactWriteItem;
    let w = world().await;
    for _ in 0..2 {
        let one = super::installation_owner::claim(&w.state, 5, "TEAM#one", "t").await;
        let two = super::installation_owner::claim(&w.state, 5, "TEAM#two", "t").await;
        let write = |put: aws_sdk_dynamodb::types::Put| {
            let item = TransactWriteItem::builder().put(put).build();
            w.state
                .dynamo
                .transact_write_items()
                .transact_items(item)
                .send()
        };
        assert!(write(one.unwrap()).await.is_ok());
        assert!(write(two.unwrap()).await.is_err());
        let r = super::installation_owner::recorded(&w.state, 5).await;
        assert_eq!(r.as_deref(), Some("TEAM#one"));
        // Again, now over an old record of a team without the installation.
        w.f.store.put(
            "settings",
            &[
                ("pk", json!("INSTALLATION#5")),
                ("sk", json!("OWNER")),
                ("team_id", json!("TEAM#gone")),
            ],
        );
    }
}

/// A team that got the installation after everyone looked still keeps it.
#[tokio::test]
async fn a_claim_never_takes_an_installation_a_team_has() {
    let w = world().await;
    w.team(LEE_TEAM, Some((5, "lee")));
    w.f.store.put(
        "settings",
        &[
            ("pk", json!("INSTALLATION#5")),
            ("sk", json!("OWNER")),
            ("team_id", json!(LEE_TEAM)),
        ],
    );
    let claim = |team: &'static str| super::installation_owner::claim(&w.state, 5, team, "t");
    assert!(claim(TEAM).await.is_err());
    assert!(claim(LEE_TEAM).await.is_ok(), "its own, again");
}

/// Whatever fails, there is no half a team.
#[tokio::test]
async fn a_failure_leaves_nothing_behind() {
    let w = at_work().await;
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    let before = everything(&w);
    w.f.store.cancel_transactions();
    let (status, body) = yes(&w, &back.cookies()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(before, everything(&w));
}

/// New teams from one address are counted here as at sign-up, and every rule
/// a sign-up follows is asked before anything is written.
#[tokio::test]
async fn the_rules_for_new_teams_hold() {
    let w = at_work().await;
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    for _ in 0..super::open_signup::PER_ADDRESS_PER_HOUR {
        assert!(super::open_signup::allow_new_team(&w.state, "203.0.113.9")
            .await
            .is_ok());
    }
    let (status, body) = yes(&w, &back.cookies()).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(teams(&w), 1);

    let src = include_str!("second_team.rs");
    let create = &src[src.find("pub async fn create(").unwrap()..];
    let at = |what: &str| create.find(what).unwrap_or_else(|| panic!("{what}"));
    let written = at("write_together(");
    for rule in [
        "open_signup::refuses_email(",
        "gate::free_installation_taken(",
        "open_signup::allow_new_team(",
        "on_github(",
        "installation_owner::holder(",
    ] {
        assert!(at(rule) < written, "{rule}");
    }
}

/// Someone who can't connect for their team may still have one of their own.
#[tokio::test]
async fn a_member_gets_their_own_team_and_leaves_the_teams_account_alone() {
    let w = at_work().await;
    w.member(TEAM, USER, "member", None);
    let back = trip(&w, ANOTHER, &w.session("member"), WHO, &visible()).await;
    assert_eq!(back.said, "choose_team");
    let (status, made) = yes(&w, &back.cookies()).await;
    assert_eq!(status, StatusCode::OK, "{made}");
    assert_eq!(w.installation(TEAM), Some(30));
    let me = w.f.store.get("users", TEAM, USER).unwrap();
    assert_eq!(me["role"], "member", "no more on the old team");

    // On a team without an account they only connect for it if they may.
    let w = world().await;
    w.member(TEAM, USER, "member", None);
    let back = trip(
        &w,
        &format!("{CONNECT}30"),
        &w.session("member"),
        WHO,
        &visible(),
    )
    .await;
    assert_eq!(back.said, "not_admin");
    assert_eq!((teams(&w), w.installation(TEAM)), (1, None));
}

/// "Another account" finds one of theirs the app is already on, and passes
/// over those that have a team. With none left, they install it on one.
#[tokio::test]
async fn another_account_is_found_when_the_app_is_already_on_it() {
    let w = at_work().await;
    w.team("TEAM#secret", Some((50, "globex")));
    let seen = [visible(), vec![(50, "globex".into()), (40, "side".into())]].concat();
    let back = trip(&w, ANOTHER, &w.session("owner"), WHO, &seen).await;
    assert_eq!(back.said, "choose_team");
    let (_, body) = shown(&w, &back.cookies()).await;
    assert_eq!(body["account"], "dana");

    let back = trip(&w, ANOTHER, &w.session("owner"), WHO, &seen[..1]).await;
    assert!(back.choice.is_none());
    assert!(
        back.said == "none_visible" || back.to.contains("/installations/new"),
        "{}",
        back.to
    );
    // Connecting without asking for another stays with the team's own.
    let plain = "/auth/github?purpose=team_link";
    let back = trip(&w, plain, &w.session("owner"), WHO, &seen).await;
    assert_eq!(back.said, "linked");
    assert_eq!(w.installation(TEAM), Some(30));
}

/// A new, unused team keeps its account: no other team of its maker's takes
/// it, by connecting or by signing in.
#[tokio::test]
async fn a_team_made_on_purpose_keeps_its_account() {
    let w = at_work().await;
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    let (_, made) = yes(&w, &back.cookies()).await;
    let team = made["team_id"].as_str().unwrap();
    w.team(LEE_TEAM, None);
    w.member(LEE_TEAM, USER, "owner", Some(GITHUB_ID));
    let seen = [(10, "dana".to_string())];
    let r = link_one_of(&w.state, LEE_TEAM, &seen, None, WHO).await;
    assert_eq!(r, Some(Linked::OtherTeam));
    assert_eq!(w.installation(team), Some(10));
}

/// Leaving the new team ends the way back into it, and what they may do in a
/// team is read from that team when they switch.
#[tokio::test]
async fn the_choice_and_the_switch_ask_who_is_on_the_team_now() {
    let w = at_work().await;
    let back = trip(
        &w,
        &format!("{CONNECT}10"),
        &w.session("owner"),
        WHO,
        &visible(),
    )
    .await;
    let c = back.cookies();
    let (_, made) = yes(&w, &c).await;
    let team = made["team_id"].as_str().unwrap().to_string();
    w.member(&team, USER, "viewer", Some(GITHUB_ID));
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/teams/switch")
        .header(header::COOKIE, &c)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "team_id": team }).to_string()))
        .unwrap();
    let res = crate::build_app(w.state.clone())
        .oneshot(req)
        .await
        .unwrap();
    let set = res.headers()[header::SET_COOKIE].to_str().unwrap();
    let token = set.split(';').next().unwrap().split_once('=').unwrap().1;
    let claims = jwt::validate_token(token, &w.state.secrets.jwt_secret).unwrap();
    assert_eq!(
        (claims.role.as_str(), claims.team_id.as_str()),
        ("viewer", team.as_str())
    );
    leave(&w, &team).await;
    assert_eq!(shown(&w, &c).await.0, StatusCode::NOT_FOUND);
    assert_eq!(yes(&w, &c).await.0, StatusCode::NOT_FOUND);
    let (status, _) = ask(
        &w,
        Method::POST,
        "/api/teams/switch",
        &c,
        json!({"team_id": team}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}
