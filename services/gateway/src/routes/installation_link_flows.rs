//! Connecting a team's GitHub, through the real handlers against the AWS
//! stand-in: installing the app is enough, from anywhere, and connecting
//! GitHub always ends on the team of the person who pressed it.

use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, HeaderMap, HeaderValue, Request},
};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::auth::{connect_team, trip_session};
use super::installation_link::{link_for_sender, link_one_of, GithubWho, Linked, Proof};
use super::link_intent::{self, Purpose};
use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::AppState;

pub(super) const TEAM: &str = "TEAM#dana";
pub(super) const USER: &str = "USER#Google_1";
pub(super) const GITHUB_ID: u64 = 777;
pub(super) const WHO: GithubWho = GithubWho {
    id: GITHUB_ID,
    login: "dana",
    proof: Proof::Runs(&[30]),
};

pub(super) struct World {
    pub(super) f: Fake,
    pub(super) state: Arc<AppState>,
}

/// Dana signed up with Google, so their record has no GitHub account yet, and
/// their team no installation.
pub(super) async fn world() -> World {
    let f = fake_aws::start().await;
    let mut state = fake_aws::state_all_tables(&f.url);
    {
        let st = Arc::get_mut(&mut state).expect("the only holder");
        st.secrets.github_client_id = "Iv1.test".into();
        st.secrets.github_client_secret = "never-shown".into();
        st.secrets.github_webhook_secret = "ws".into();
    }
    let w = World { f, state };
    w.team(TEAM, None);
    w.member(TEAM, USER, "owner", None);
    w
}

impl World {
    pub(super) fn team(&self, team: &str, installation: Option<(u64, &str)>) {
        let mut own = vec![("team_id", json!(team)), ("sk", json!("META"))];
        let mut main = vec![("pk", json!(team)), ("sk", json!("META"))];
        if let Some((id, org)) = installation {
            own.extend([
                ("github_installation_id", json!(id)),
                ("github_org", json!(org)),
            ]);
            main.extend([("github_install_id", json!(id)), ("github_org", json!(org))]);
        }
        self.f.store.put("teams", &own);
        self.f.store.put("main", &main);
    }

    pub(super) fn member(&self, team: &str, user: &str, role: &str, github: Option<u64>) {
        let mut row = vec![
            ("pk", json!(team)),
            ("sk", json!(user)),
            ("email", json!("dana@acme.example")),
            ("role", json!(role)),
            ("status", json!("active")),
        ];
        if let Some(id) = github {
            row.extend([
                ("github_id", json!(id)),
                ("gsi1pk", json!(format!("GHUSER#{id}"))),
                ("gsi1sk", json!(team)),
            ]);
        }
        self.f.store.put("users", &row);
    }

    pub(super) fn repo(&self, team: &str, name: &str, on: bool) {
        self.f.store.put(
            "repos",
            &[
                ("pk", json!(team)),
                ("sk", json!(format!("REPO#{name}"))),
                ("repo_name", json!(name)),
                ("enabled", json!(on)),
            ],
        );
    }

    /// The installation on both of the team's records, which always agree.
    pub(super) fn installation(&self, team: &str) -> Option<u64> {
        let rows = self.f.store.rows("teams");
        let own = rows.iter().find(|r| r["team_id"] == team).unwrap();
        let main = self.f.store.get("main", team, "META").unwrap();
        assert_eq!(own["github_installation_id"], main["github_install_id"]);
        own["github_installation_id"].as_u64()
    }

    pub(super) fn repos(&self, team: &str) -> Vec<String> {
        let rows = self.f.store.items("repos", team);
        rows.iter()
            .map(|r| r["repo_name"].as_str().unwrap().to_string())
            .collect()
    }

    /// An event from GitHub, signed, through the real handler.
    async fn github(
        &self,
        event: &'static str,
        body: &str,
    ) -> Result<axum::http::StatusCode, axum::http::StatusCode> {
        use hmac::{Hmac, Mac};
        let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(b"ws").unwrap();
        mac.update(body.as_bytes());
        let signed = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
        let mut headers = HeaderMap::new();
        headers.insert("x-github-event", HeaderValue::from_static(event));
        headers.insert("x-hub-signature-256", signed.parse().unwrap());
        super::github_webhook::handle(
            axum::extract::State(self.state.clone()),
            headers,
            body.to_string().into(),
        )
        .await
    }

    pub(super) fn session(&self, role: &str) -> String {
        jwt::create_session_token(
            USER,
            TEAM,
            "dana@acme.example",
            role,
            None,
            &SignInProof::new(false, "google"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap()
    }

    pub(super) async fn start(&self, uri: &str, session: &str) -> axum::response::Response {
        let mut b = Request::builder()
            .uri(uri)
            .header("x-forwarded-for", "203.0.113.9");
        if !session.is_empty() {
            b = b.header(
                header::COOKIE,
                format!("__Host-coderhelm_session={session}"),
            );
        }
        crate::build_app(self.state.clone())
            .oneshot(b.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    pub(super) async fn installs(&self, id: u64, account: &str, by: u64) -> Option<String> {
        link_for_sender(&self.state, "installation", &installed(id, account, by), id).await
    }
}

fn installed(id: u64, account: &str, by: u64) -> Value {
    json!({
        "action": "created",
        "installation": {"id": id, "account": {"login": account}},
        "sender": {"id": by, "login": "dana", "type": "User"},
    })
}

pub(super) fn location(res: &axum::response::Response) -> String {
    let l = res.headers().get(header::LOCATION);
    l.map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default()
}

/// The cookies the browser sends when GitHub's page sends the person back:
/// those set `SameSite=Lax`, never the session (`SameSite=Strict`).
pub(super) fn sent_from_github(res: &axum::response::Response) -> HeaderMap {
    let set: Vec<String> = res
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .filter(|c| c.contains("SameSite=Lax"))
        .map(|c| c.split(';').next().unwrap().to_string())
        .collect();
    let mut h = HeaderMap::new();
    h.insert(
        header::COOKIE,
        HeaderValue::from_str(&set.join("; ")).unwrap(),
    );
    h
}

pub(super) fn state_of(res: &axum::response::Response) -> String {
    let to = url::Url::parse(&location(res)).unwrap();
    let s = to.query_pairs().find(|(k, _)| k == "state").unwrap();
    s.1.to_string()
}

/// The first time, GitHub shows its Authorize page, and pressing it sends
/// the person back without their session cookie. They still come back as
/// themselves, on their own team, whether or not the link said why it went.
#[tokio::test]
async fn connecting_github_ends_on_the_team_of_whoever_pressed_it() {
    for uri in [
        "/auth/github",
        "/auth/github?purpose=team_link&installation_id=30",
    ] {
        let w = world().await;
        let start = w.start(uri, &w.session("owner")).await;
        let headers = sent_from_github(&start);
        let now = chrono::Utc::now().timestamp();
        let key = &w.state.secrets.jwt_secret;
        let trip = link_intent::read(key, &headers, &state_of(&start), now).expect("a trip");
        assert_eq!(trip.purpose, Purpose::TeamLink, "{uri}");
        let session = trip_session(&w.state, &headers, Some(&trip)).expect("their session");

        let seen = [(10, "dana".to_string()), (30, "acme".to_string())];
        let res = connect_team(&w.state, session, Some(&trip), WHO, &seen)
            .await
            .unwrap();
        let to = location(&res);
        assert!(
            to.ends_with("/settings/integrations/github/?github_link=linked"),
            "{to}"
        );
        assert_eq!(w.installation(TEAM), Some(30), "{uri}");
        assert_eq!(w.f.store.rows("teams").len(), 1, "no second team");
        let me = w.f.store.get("users", TEAM, USER).unwrap();
        assert_eq!(me["github_login"], "dana");
    }
}

#[tokio::test]
async fn a_sign_in_stays_a_sign_in_and_a_connect_never_becomes_one() {
    let w = world().await;
    // Signed out: a sign-in, as before.
    let res = w.start("/auth/github", "").await;
    assert!(location(&res).starts_with("https://github.com/login/oauth/authorize"));
    let headers = sent_from_github(&res);
    let (key, now) = (&w.state.secrets.jwt_secret, chrono::Utc::now().timestamp());
    assert!(link_intent::read(key, &headers, &state_of(&res), now).is_none());
    // Connecting without a session asks for sign-in first, on the same page.
    let res = w.start("/auth/github?purpose=team_link", "").await;
    assert!(
        location(&res).ends_with("/settings/integrations/github/?github_link=signin"),
        "{}",
        location(&res)
    );
}

/// The app installed from anywhere is enough for a team without an account,
/// and for the account the team has. It never swaps one account for another.
#[tokio::test]
async fn installing_the_app_connects_it_to_the_installers_team() {
    let w = world().await;
    w.member(TEAM, USER, "owner", Some(GITHUB_ID));
    assert_eq!(
        w.installs(10, "dana", GITHUB_ID).await.as_deref(),
        Some(TEAM)
    );
    assert_eq!(w.installation(TEAM), Some(10));
    w.repo(TEAM, "dana/notes", false);
    // The same account installed again takes the old installation's place.
    assert_eq!(
        w.installs(11, "Dana", GITHUB_ID).await.as_deref(),
        Some(TEAM)
    );
    assert_eq!(w.installation(TEAM), Some(11));
    // Another account never does: they are asked about a team for it.
    assert_eq!(w.installs(30, "acme", GITHUB_ID).await, None);
    assert_eq!(w.installation(TEAM), Some(11));
    assert_eq!(w.repos(TEAM), ["dana/notes"]);
    // At work: no install takes it away.
    w.repo(TEAM, "dana/notes", true);
    assert_eq!(w.installs(12, "dana", GITHUB_ID).await, None);
    assert_eq!(w.installation(TEAM), Some(11));
}

/// Access given later to an installation nobody has is enough too: it is how
/// people who are stuck today try again.
#[tokio::test]
async fn choosing_repositories_connects_an_installation_nobody_has() {
    let w = world().await;
    w.member(TEAM, USER, "owner", Some(GITHUB_ID));
    let mut p = installed(30, "acme", GITHUB_ID);
    p["action"] = json!("added");
    // Adding some repositories says nothing of the others in it.
    p["installation"]["repository_selection"] = json!("selected");
    let r = link_for_sender(&w.state, "installation_repositories", &p, 30).await;
    assert_eq!(r, None);
    p["installation"]["repository_selection"] = json!("all");
    let r = link_for_sender(&w.state, "installation_repositories", &p, 30).await;
    assert_eq!(r.as_deref(), Some(TEAM));
    p["action"] = json!("removed");
    let r = link_for_sender(&w.state, "installation_repositories", &p, 40).await;
    assert_eq!(r, None);
}

#[tokio::test]
async fn an_install_nobody_can_be_told_from_connects_to_no_team() {
    let w = world().await;
    // CoderHelm never verified this GitHub account.
    assert_eq!(w.installs(30, "acme", GITHUB_ID).await, None);
    // A member doesn't choose for the team.
    w.member(TEAM, USER, "member", Some(GITHUB_ID));
    assert_eq!(w.installs(30, "acme", GITHUB_ID).await, None);
    // Someone who runs two teams chooses in the dashboard.
    w.member(TEAM, USER, "owner", Some(GITHUB_ID));
    w.team("TEAM#other", None);
    w.member("TEAM#other", USER, "admin", Some(GITHUB_ID));
    assert_eq!(w.installs(30, "acme", GITHUB_ID).await, None);
    // An app's own event names no person.
    let mut bot = installed(30, "acme", GITHUB_ID);
    bot["sender"]["type"] = json!("Bot");
    let r = link_for_sender(&w.state, "installation", &bot, 30).await;
    assert_eq!(r, None);
    assert_eq!(w.installation(TEAM), None);
}

/// One person's install never changes the account a shared team has.
#[tokio::test]
async fn an_install_never_moves_a_team_with_other_people() {
    let w = world().await;
    w.team(TEAM, Some((30, "acme")));
    w.member(TEAM, USER, "admin", Some(GITHUB_ID));
    w.member(TEAM, "USER#lee", "owner", None);
    assert_eq!(w.installs(40, "dana", GITHUB_ID).await, None);
    assert_eq!(w.installation(TEAM), Some(30));
}

/// The empty second team a GitHub sign-in used to start gives the
/// installation back; a team anyone else is on, or that did any work, keeps it.
#[tokio::test]
async fn only_the_persons_own_unused_team_gives_an_installation_up() {
    let seen = [(30, "acme".to_string())];
    let setup = || async {
        let w = world().await;
        w.team("TEAM#stray", Some((30, "acme")));
        w.member("TEAM#stray", "USER#777", "owner", Some(GITHUB_ID));
        w.repo("TEAM#stray", "acme/web", false);
        w
    };
    let w = setup().await;
    let r = link_one_of(&w.state, TEAM, &seen, None, WHO).await;
    assert!(matches!(r, Some(Linked::Yes { .. })), "{r:?}");
    assert_eq!(w.installation(TEAM), Some(30));
    assert_eq!(w.installation("TEAM#stray"), None);

    let stays = |w: World| async move {
        let r = link_one_of(&w.state, TEAM, &seen_acme(), None, WHO).await;
        assert_eq!(w.installation("TEAM#stray"), Some(30));
        assert_eq!(w.installation(TEAM), None);
        r
    };
    let w = setup().await;
    w.member("TEAM#stray", "USER#lee", "member", None);
    assert_eq!(stays(w).await, Some(Linked::OtherTeam));
    let w = setup().await;
    w.member("TEAM#stray", "USER#777", "owner", Some(778));
    assert_eq!(stays(w).await, Some(Linked::OtherTeam));
    let w = setup().await;
    w.repo("TEAM#stray", "acme/web", true);
    assert_eq!(stays(w).await, Some(Linked::OtherTeam));
    let w = setup().await;
    w.f.store.put(
        "runs",
        &[("team_id", json!("TEAM#stray")), ("run_id", json!("r1"))],
    );
    assert_eq!(stays(w).await, Some(Linked::OtherTeam));
    // A team that can't be read is never taken for an empty one.
    let w = setup().await;
    w.f.store.fail_reads("users", "TEAM#stray");
    assert_eq!(stays(w).await, Some(Linked::Failed));
}

/// GitHub lists an installation to anybody who can read one repository in
/// it. That never gives their team the organization's repositories.
#[tokio::test]
async fn an_organization_joins_only_the_team_of_someone_who_runs_it() {
    let reader = GithubWho {
        proof: Proof::Runs(&[]),
        ..WHO
    };
    let both = [(10, "Dana".to_string()), (30, "acme".to_string())];
    let w = world().await;
    let r = link_one_of(&w.state, TEAM, &seen_acme(), Some(30), reader).await;
    assert_eq!(r, Some(Linked::NotTheirs));
    assert_eq!(w.installation(TEAM), None);
    assert!(w.repos(TEAM).is_empty());
    // Their own account still connects, never the organization listed first.
    let r = link_one_of(&w.state, TEAM, &both, None, reader).await;
    assert!(matches!(r, Some(Linked::Yes { .. })), "{r:?}");
    assert_eq!(w.installation(TEAM), Some(10));
    // Another team's stays theirs, whoever asks.
    let w = world().await;
    w.team("TEAM#acme", Some((30, "acme")));
    w.member("TEAM#acme", "USER#lee", "owner", Some(778));
    for who in [WHO, reader] {
        let r = link_one_of(&w.state, TEAM, &seen_acme(), Some(30), who).await;
        assert_eq!(r, Some(Linked::OtherTeam));
    }
    assert_eq!(w.installs(30, "acme", GITHUB_ID).await, None);
    assert_eq!(w.installation(TEAM), None);
    assert_eq!(w.installation("TEAM#acme"), Some(30));
}

fn seen_acme() -> [(u64, String); 1] {
    [(30, "acme".to_string())]
}

#[tokio::test]
async fn the_page_is_told_the_truth_when_nothing_was_connected() {
    let said = |w: &World, role: &str, seen: Vec<(u64, String)>| {
        let (state, session) = (w.state.clone(), w.session(role));
        async move {
            let r = connect_team(&state, &session, None, WHO, &seen).await;
            let to = location(&r.unwrap());
            to.split_once("github_link=").unwrap().1.to_string()
        }
    };
    let w = world().await;
    assert_eq!(said(&w, "owner", vec![]).await, "none_visible");
    w.f.store.cancel_transactions();
    assert_eq!(said(&w, "owner", seen_acme().to_vec()).await, "server");
    let w = world().await;
    w.team(TEAM, Some((10, "dana")));
    w.repo(TEAM, "dana/notes", true);
    assert_eq!(
        said(&w, "owner", seen_acme().to_vec()).await,
        "other_account"
    );
    assert_eq!(w.installation(TEAM), Some(10));
    let w = world().await;
    w.member(TEAM, USER, "member", None);
    assert_eq!(said(&w, "member", seen_acme().to_vec()).await, "not_admin");
    assert_eq!(w.installation(TEAM), None);
}

/// An installation has one team: its recorded owner.
#[tokio::test]
async fn only_the_owner_keeps_an_installation_several_teams_had() {
    const ALL: [&str; 3] = ["TEAM#owner", "TEAM#old", "TEAM#older"];
    let setup = |owner: &'static str| async move {
        let w = world().await;
        for t in ALL {
            w.team(t, Some((30, "acme")));
            w.member(t, &format!("USER#{t}"), "owner", None);
        }
        w.team("TEAM#side", Some((40, "side")));
        w.repo("TEAM#old", "acme/web", true);
        w.f.store.put(
            "settings",
            &[
                ("pk", json!("INSTALLATION#30")),
                ("sk", json!("OWNER")),
                ("team_id", json!(owner)),
            ],
        );
        w
    };
    let w = setup("TEAM#owner").await;
    for _ in 0..2 {
        let owner = super::github_webhook::installation_owner_of(&w.state, 30).await;
        assert_eq!(owner.unwrap().as_deref(), Some("TEAM#owner"));
        assert_eq!(w.installation("TEAM#owner"), Some(30));
        assert_eq!(w.installation("TEAM#old"), None);
        assert_eq!(w.installation("TEAM#older"), None);
        assert_eq!(w.installation("TEAM#side"), Some(40), "another account's");
    }
    for (t, id) in [
        ("TEAM#owner", Ok(30)),
        ("TEAM#old", Err(axum::http::StatusCode::BAD_REQUEST)),
        ("TEAM#older", Err(axum::http::StatusCode::BAD_REQUEST)),
    ] {
        let got = super::api::get_team_installation_id(&w.state, t).await;
        assert_eq!(got, id, "{t}");
    }
    // Nothing else of theirs is touched, and which one it was is kept.
    assert_eq!(w.repos("TEAM#old"), ["acme/web"]);
    let rows = w.f.store.rows("teams");
    let old = rows.iter().find(|r| r["team_id"] == "TEAM#old").unwrap();
    assert_eq!(old["installation_released"], 30);

    // An owner that no longer has it, or couldn't be read, cuts nobody off.
    let gone = setup("TEAM#gone").await;
    let unread = setup("TEAM#owner").await;
    unread.f.store.fail_reads("settings", "INSTALLATION#30");
    for w in [gone, unread] {
        let _ = super::github_webhook::installation_owner_of(&w.state, 30).await;
        for t in ALL {
            assert_eq!(w.installation(t), Some(30), "{t}");
        }
    }
}

/// The same when its events are handled by the organization's own install:
/// the real handler forwards the event, and the others' links still go.
#[tokio::test]
async fn forwarded_events_also_leave_the_owner_alone_with_the_installation() {
    let mut w = world().await;
    {
        let st = Arc::get_mut(&mut w.state).expect("the only holder");
        st.secrets.hybrid_master_key = Some("k".repeat(32));
    }
    for t in ["TEAM#owner", "TEAM#old"] {
        w.team(t, Some((30, "acme")));
    }
    let put = |pk: &str, sk: &str, k: &str, v: &str| {
        let row = [("pk", json!(pk)), ("sk", json!(sk)), (k, json!(v))];
        w.f.store.put("settings", &row);
    };
    put("INSTALLATION#30", "OWNER", "team_id", "TEAM#owner");
    put("HYBRIDGH#30", "LINK", "install_id", "ins-1");

    let body = r#"{"action":"queued","installation":{"id":30}}"#;
    let said = w.github("workflow_job", body).await;
    assert_eq!(said, Ok(axum::http::StatusCode::OK));
    // It went the forwarding way: that is what keeps a record of it.
    assert!(w.f.store.rows("settings").iter().any(|r| r["pk"]
        .as_str()
        .is_some_and(|k| k.contains("ins-1") && k != "HYBRIDGH#30")));
    assert_eq!(w.installation("TEAM#owner"), Some(30));
    assert_eq!(w.installation("TEAM#old"), None);
}

/// Uninstalling the app takes off that installation and nothing else.
#[tokio::test]
async fn an_uninstall_takes_off_only_its_own_installation() {
    let gone = r#"{"action":"deleted","installation":{"id":30,"account":{"login":"acme"}}}"#;
    let w = world().await;
    w.team(TEAM, Some((30, "acme")));
    let _ = w.github("installation", gone).await;
    assert_eq!(w.installation(TEAM), None);

    // The worker's copy already names the account the team moved to.
    let w = world().await;
    w.team(TEAM, Some((30, "acme")));
    let moved = [
        ("pk", json!(TEAM)),
        ("sk", json!("META")),
        ("github_install_id", json!(40)),
        ("github_org", json!("side")),
    ];
    w.f.store.put("main", &moved);
    let _ = w.github("installation", gone).await;
    let main = w.f.store.get("main", TEAM, "META").unwrap();
    assert_eq!(main["github_install_id"], 40);
    assert_eq!(main["github_org"], "side");
}

/// A repository GitHub names again stays as the team set it.
#[tokio::test]
async fn a_repository_added_again_keeps_its_settings() {
    let w = world().await;
    w.team(TEAM, Some((30, "acme")));
    w.repo(TEAM, "acme/web", true);
    let repos = r#"[{"full_name":"acme/web"},{"full_name":"acme/api"}]"#;
    for (event, body) in [
        (
            "installation_repositories",
            format!(
                r#"{{"action":"added","installation":{{"id":30,"account":{{"login":"acme"}}}},"repositories_added":{repos}}}"#
            ),
        ),
        (
            "installation",
            format!(
                r#"{{"action":"created","installation":{{"id":30,"account":{{"login":"acme"}}}},"repositories":{repos}}}"#
            ),
        ),
    ] {
        let _ = w.github(event, &body).await;
        let rows = w.f.store.items("repos", TEAM);
        let on =
            |name: &str| rows.iter().find(|r| r["repo_name"] == name).unwrap()["enabled"].clone();
        assert_eq!(on("acme/web"), true, "{event}");
        assert_eq!(on("acme/api"), false, "{event}");
    }
}

/// Connecting the same account again keeps the name the team chose.
#[tokio::test]
async fn connecting_again_keeps_a_renamed_team() {
    let w = world().await;
    w.team(TEAM, Some((30, "acme")));
    let renamed = [
        ("pk", json!(TEAM)),
        ("sk", json!("META")),
        ("github_install_id", json!(30)),
        ("github_org", json!("Platform crew")),
    ];
    w.f.store.put("main", &renamed);
    let r = connect_team(&w.state, &w.session("owner"), None, WHO, &seen_acme()).await;
    assert!(r.is_ok());
    let main = w.f.store.get("main", TEAM, "META").unwrap();
    assert_eq!(main["github_org"], "Platform crew");
    assert_eq!(w.installation(TEAM), Some(30));
}
