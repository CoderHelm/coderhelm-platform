//! For you's first paint and its budget: what waits on an outside system or
//! on Navigator is never on the page's critical path, the reads that don't
//! depend on each other are made together, and a slow Jira gives way to a
//! kept answer (with its age) or to words, never to a held page.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::Extension;
use common::mcp_remote::http::{Http, HttpError, HttpRequest, HttpResponse, Limit};
use serde_json::{json, Value};

use super::foryou::{self, ForYouQuery};
use super::foryou_cache::{self, KeptHttp};
use super::team_jira;
use crate::fake_aws;
use crate::models::Claims;

const HOLD_MS: u64 = 120;

fn claims(team: &str) -> Claims {
    Claims {
        sub: "USER#dana".into(),
        team_id: team.into(),
        email: "dana@example.com".into(),
        role: "member".into(),
        github_login: Some("dana-ortiz".into()),
        aud: "coderhelm-dashboard".into(),
        exp: 0,
        iat: 0,
        support_view: None,
        custom: None,
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    }
}

/// The text of `get_for_you` alone.
fn page_source() -> &'static str {
    let all = include_str!("foryou.rs");
    let from = all
        .find("pub async fn get_for_you(")
        .expect("get_for_you exists");
    let to = all[from..]
        .find("/// How long Navigator's slice")
        .expect("the stuck endpoint follows the page");
    &all[from..from + to]
}

#[test]
fn navigator_is_not_read_inside_the_page() {
    let src = page_source();
    for banned in [
        "stuck_for_foryou",
        "course::",
        "read_answer",
        "course_items",
    ] {
        assert!(
            !src.contains(banned),
            "/api/foryou must not run Navigator ({banned}): it has its own endpoint"
        );
    }
}

#[test]
fn the_slow_reads_are_held_to_the_budget() {
    let src = page_source();
    assert!(
        src.contains("kept_for_repos"),
        "the tests read is the kept one, never GitHub inline"
    );
    let all = include_str!("foryou.rs");
    let reads_from = all.find("pub async fn reads(").unwrap();
    let reads_to = all[reads_from..].find("pub async fn forget").unwrap();
    let reads = &all[reads_from..reads_from + reads_to];
    assert!(
        reads.contains("KeptHttp::new") && reads.contains("sprint_of("),
        "Jira goes through kept answers and the kept team sprint"
    );
    assert!(
        !reads.contains("needs::SOURCE_BUDGET"),
        "the twelve second source budget is not For you's"
    );
    let signals = include_str!("foryou_signals.rs");
    assert!(
        signals.contains("tokio::time::timeout(budget, repo_facts"),
        "GitHub owner reads are bounded"
    );
}

#[tokio::test]
async fn the_page_reads_what_does_not_depend_on_each_other_together() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    f.store.hold_calls(HOLD_MS);
    let at = Instant::now();
    let out = foryou::get_for_you(
        State(state),
        Extension(claims("TEAM#1")),
        Query(ForYouQuery::default()),
    )
    .await;
    let took = at.elapsed();
    assert!(out.is_ok(), "the page answers on an empty team");
    // The pull request records, the name, the repositories, the nudges, the
    // runs and the Jira settings are asked together.
    assert!(
        f.store.most_calls_at_once() >= 5,
        "only {} reads were made at once",
        f.store.most_calls_at_once()
    );
    // The longest chain of reads that must follow each other (link, the
    // team's installation and roles, the sources, the settings): a line of
    // the thirty or so reads would take three times as long.
    assert!(
        took < Duration::from_millis(HOLD_MS * 12),
        "the page took {took:?}"
    );
}

/// What is read again after a person's change goes through many functions,
/// each waiting for the next. The gateway's threads have 2 MiB of stack: a
/// large read added there must not come near that, so this one gets less.
#[test]
fn what_a_persons_change_reads_again_fits_a_smaller_stack() {
    let read = || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let f = fake_aws::start().await;
            let state = fake_aws::state_all_tables(&f.url);
            f.store.hold_calls(20);
            let who = claims("TEAM#small-stack");
            // Until what is read behind the change is done.
            let change = foryou::person_changed(&state, &who);
            crate::behind::scope(Duration::from_secs(60), None, change).await;
            f.store.most_calls_at_once()
        })
    };
    let thread = std::thread::Builder::new().stack_size(1536 * 1024);
    let at_once = thread.spawn(read).unwrap().join().unwrap();
    assert!(at_once >= 5, "the reads ran: {at_once} at once");
}

struct Slow {
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl Http for Slow {
    async fn send(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(30)).await;
        Err(HttpError::Unreachable("never".into()))
    }
}

fn app() -> super::chat_work_tickets::JiraApp {
    super::chat_work_tickets::JiraApp {
        issues_url: "https://jira-app.example.com/issues".into(),
        secret: "s".into(),
        site: "https://acme.atlassian.net".into(),
    }
}

/// The Jira app's answer to the team sprint read.
struct TeamSprint {
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl Http for TeamSprint {
    async fn send(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let body = json!({
            "team_sprint": {"found": true, "kind": "scrum"},
            "issues": [
                {"key": "BOOK-1", "assignee_id": "acct-dana", "status_category": "indeterminate"},
                {"key": "BOOK-2", "assignee_id": "acct-sam", "status_category": "new"},
                {"key": "BOOK-3", "assignee_id": "acct-dana", "status_category": "done"},
            ]
        });
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

fn projects() -> Vec<String> {
    vec!["BOOK".to_string()]
}

#[tokio::test]
async fn a_slow_jira_never_holds_a_request_that_has_the_team_sprint_kept() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let team = "TEAM#ts1";
    // The first read of a team is the only one that waits.
    let first = std::sync::Arc::new(TeamSprint {
        calls: AtomicUsize::new(0),
    });
    team_jira::use_http(team, first.clone());
    let got = team_jira::read(&state, team, &app(), &projects(), None, false)
        .await
        .expect("the first read");
    assert_eq!(got.board.issues.len(), 3);
    // Jira goes slow, and the kept board is old and then forced: every
    // request still answers at once, from what is kept.
    let slow = std::sync::Arc::new(Slow {
        calls: AtomicUsize::new(0),
    });
    team_jira::use_http(team, slow.clone());
    for force in [false, true] {
        let at = Instant::now();
        let got = team_jira::read(&state, team, &app(), &projects(), None, force)
            .await
            .expect("kept");
        assert!(
            at.elapsed() < Duration::from_millis(500),
            "{:?}",
            at.elapsed()
        );
        assert_eq!(got.board.issues.len(), 3);
        assert_eq!(got.updating, force, "a forced read runs behind it");
    }
}

#[tokio::test]
async fn a_pick_shows_the_persons_tickets_from_the_kept_sprint_with_no_jira_call() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let team = "TEAM#ts2";
    let jira = std::sync::Arc::new(TeamSprint {
        calls: AtomicUsize::new(0),
    });
    team_jira::use_http(team, jira.clone());
    team_jira::read(&state, team, &app(), &projects(), None, false)
        .await
        .unwrap();
    let calls = jira.calls.load(Ordering::SeqCst);
    // Linked as Dana, then changed to Sam: each view is the same kept board
    // filtered, and Jira is not asked.
    let at = Instant::now();
    let got = team_jira::read(&state, team, &app(), &projects(), None, false)
        .await
        .unwrap();
    let dana = team_jira::tickets_of(&got.board, "acct-dana");
    let sam = team_jira::tickets_of(&got.board, "acct-sam");
    assert!(at.elapsed() < Duration::from_millis(500));
    assert_eq!(dana.len(), 1);
    assert_eq!(dana[0]["key"], "BOOK-1");
    assert_eq!(sam[0]["key"], "BOOK-2");
    assert_eq!(jira.calls.load(Ordering::SeqCst), calls, "no Jira call");
}

#[tokio::test]
async fn a_webhook_reads_the_team_sprint_again_and_marks_what_was_built_from_it() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let team = "TEAM#ts3";
    let jira = std::sync::Arc::new(TeamSprint {
        calls: AtomicUsize::new(0),
    });
    team_jira::use_http(team, jira.clone());
    team_jira::read(&state, team, &app(), &projects(), None, false)
        .await
        .unwrap();
    foryou_cache::put(
        &state,
        team,
        foryou_cache::KIND_PAGE,
        "dana",
        &json!({"page": {}}),
    )
    .await;
    // The board changed in Jira: a read that lands marks the pages.
    team_jira::use_http(team, std::sync::Arc::new(Changed));
    team_jira::read(&state, team, &app(), &projects(), None, true)
        .await
        .unwrap();
    let mut marked = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let page = foryou_cache::get(&state, team, foryou_cache::KIND_PAGE, "dana")
            .await
            .unwrap();
        if page.dirty {
            marked = true;
            break;
        }
    }
    assert!(marked, "the page built from the old board is marked");
}

/// Navigator's finished tickets come from a second kept board: the request
/// that first needs it starts the read and goes on, and the next one has it.
#[tokio::test]
async fn the_sprint_by_its_id_is_never_waited_for_and_a_failing_read_is_not_on_its_way() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let team = "TEAM#ts5";
    let jira = std::sync::Arc::new(TeamSprint {
        calls: AtomicUsize::new(0),
    });
    team_jira::use_http(team, jira);
    let (board, reading) = team_jira::peek(&state, team, &app(), &projects(), "41", false).await;
    assert!(board.is_none() && reading);
    let mut got = None;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        got = team_jira::peek(&state, team, &app(), &projects(), "41", false)
            .await
            .0;
        if got.is_some() {
            break;
        }
    }
    assert_eq!(got.expect("kept").issues.len(), 3);
    // A team whose read fails is told "not counted", never "on its way" for ever.
    let team = "TEAM#ts6";
    team_jira::use_http(team, std::sync::Arc::new(Refused));
    let mut reading = true;
    for _ in 0..50 {
        (_, reading) = team_jira::peek(&state, team, &app(), &projects(), "41", false).await;
        if !reading {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(!reading);
}

struct Refused;

#[async_trait::async_trait]
impl Http for Refused {
    async fn send(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
        Err(HttpError::Unreachable("refused".into()))
    }
}

struct Changed;

#[async_trait::async_trait]
impl Http for Changed {
    async fn send(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let body = json!({
            "team_sprint": {"found": true, "kind": "scrum"},
            "issues": [{"key": "BOOK-9", "assignee_id": "acct-dana", "status_category": "new"}]
        });
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

fn mine_request() -> HttpRequest {
    let body = json!({ "forge_secret": "s", "mine": { "account_id": "acct-1" } });
    HttpRequest::json(&app().issues_url, &body, Limit::Metadata)
}

#[tokio::test]
async fn a_persons_jira_read_never_waits_for_jira_kept_or_not() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let team = "TEAM#ts4";
    let slow = std::sync::Arc::new(Slow {
        calls: AtomicUsize::new(0),
    });
    team_jira::use_http(team, slow.clone());
    // Nothing kept for this person: no wait, no failure; it is read behind.
    let http = KeptHttp::new(&state, team, "dana", false);
    let at = Instant::now();
    assert!(http.send(mine_request()).await.is_err());
    assert!(at.elapsed() < Duration::from_millis(500));
    let served = http.served();
    assert!(served.pending && served.updating && served.stale);
    // A kept answer is shown at once with its age while Jira is slow; a
    // fresh ask reads behind it.
    for fresh in [false, true] {
        foryou_cache::put(
            &state,
            team,
            foryou_cache::KIND_HTTP,
            &super_name("dana", &mine_request()),
            &json!({"status": 200, "body": "{\"issues\":[]}"}),
        )
        .await;
        let http = KeptHttp::new(&state, team, "dana", fresh);
        let at = Instant::now();
        let r = http.send(mine_request()).await.expect("the kept answer");
        assert_eq!(r.status, 200);
        assert!(at.elapsed() < Duration::from_millis(500));
        assert_eq!(http.served().updating, fresh);
        assert!(!http.served().pending);
    }
}

fn super_name(owner: &str, req: &HttpRequest) -> String {
    foryou_cache::request_name(owner, req)
}

#[test]
fn no_request_path_calls_jira_or_github_inline() {
    // The page and the sprint read: no direct Jira transport, no per-person sprint call.
    let foryou_src = include_str!("foryou.rs");
    for banned in ["GuardedHttps", "ask_sprint", "foryou_tests::for_repos("] {
        assert!(
            !foryou_src.contains(banned),
            "For you's request path must not use {banned}"
        );
    }
    // Navigator's board read goes through the kept team sprint only.
    let course = include_str!("course.rs");
    let from = course.find("async fn read_board(").unwrap();
    let to = course[from..]
        .find("/// How long the team's pace is kept")
        .unwrap();
    let read_board = &course[from..from + to];
    assert!(read_board.contains("team_jira::read("));
    assert!(!read_board.contains("ask("));
    // The team's pace is kept the same way: the request reads what is kept and
    // the Jira app is asked only from the background function.
    let from = course.find("fn read_pace(").unwrap();
    let to = course[from..].find("fn fetch_pace(").unwrap();
    assert!(!course[from..from + to].contains("ask("));
    // The team's pace is kept the same way: the request reads what is kept and
    // the Jira app is asked only from the background function.
    let from = course.find("fn read_pace(").unwrap();
    let to = course[from..].find("fn fetch_pace(").unwrap();
    assert!(!course[from..from + to].contains("ask("));
    // The one function that calls the Jira app for the sprint is the
    // background refresh in `team_jira`.
    let team = include_str!("team_jira.rs");
    assert!(team.contains("async fn refresh_now("));
    // GitHub's tests read happens only inside the background reader.
    let tests = include_str!("foryou_tests.rs");
    let kept = tests.find("pub async fn kept_for_repos(").unwrap();
    let body_end = tests[kept..].find("fn read_in_background").unwrap();
    assert!(!tests[kept..kept + body_end].contains("read(&state, &token"));
    assert!(!tests[kept..kept + body_end].contains("github_token"));
}

#[tokio::test]
async fn navigators_slice_is_shown_from_its_kept_read_with_its_age() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    foryou_cache::put(
        &state,
        "TEAM#1",
        foryou_cache::KIND_STUCK,
        "dana",
        &json!({"rows": [
            {"key": "course:BOOK-9:no_activity", "since": "2026-12-01T10:00:00Z", "title": "BOOK-9", "where": "BOOK-9"},
            {"key": "course:BOOK-8:run_stalled", "since": "2026-11-30T10:00:00Z", "title": "BOOK-8", "where": "BOOK-8"},
        ]}),
    )
    .await;
    f.store.hold_calls(HOLD_MS);
    let at = Instant::now();
    let out = foryou::get_stuck(
        State(state),
        Extension(claims("TEAM#1")),
        Query(ForYouQuery::default()),
    )
    .await;
    // Kept read, the settings, nothing else: no Navigator read.
    assert!(at.elapsed() < Duration::from_millis(HOLD_MS * 6));
    let v = out.0;
    assert_eq!(v["state"], "ok");
    assert_eq!(v["stale"], false);
    assert!(v["as_of"].is_string());
    let keys: Vec<&str> = v["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["key"].as_str())
        .collect();
    assert_eq!(
        keys,
        ["course:BOOK-8:run_stalled", "course:BOOK-9:no_activity"],
        "oldest first"
    );
}

#[tokio::test]
async fn a_webhook_marks_the_kept_reads_old_and_a_purge_drops_them() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    foryou_cache::put(
        &state,
        "TEAM#1",
        foryou_cache::KIND_STUCK,
        "dana",
        &json!({"rows": []}),
    )
    .await;
    let t = chrono::Utc::now().timestamp();
    let kept = foryou_cache::get(&state, "TEAM#1", foryou_cache::KIND_STUCK, "dana")
        .await
        .unwrap();
    assert!(kept.fresh(t));
    foryou_cache::on_github_event(&state, "TEAM#1", "pull_request").await;
    let kept = foryou_cache::get(&state, "TEAM#1", foryou_cache::KIND_STUCK, "dana")
        .await
        .unwrap();
    assert!(kept.dirty && !kept.fresh(t) && kept.usable(t));
    // An event that moves nothing Navigator rests on leaves it alone.
    foryou_cache::put(
        &state,
        "TEAM#1",
        foryou_cache::KIND_STUCK,
        "dana",
        &json!({"rows": []}),
    )
    .await;
    foryou_cache::on_github_event(&state, "TEAM#1", "star").await;
    assert!(
        foryou_cache::get(&state, "TEAM#1", foryou_cache::KIND_STUCK, "dana")
            .await
            .unwrap()
            .fresh(t)
    );
    foryou_cache::touch(&state, "TEAM#1", &[foryou_cache::KIND_STUCK], None, true).await;
    assert!(
        foryou_cache::get(&state, "TEAM#1", foryou_cache::KIND_STUCK, "dana")
            .await
            .is_none()
    );
}

#[tokio::test]
async fn what_one_person_does_drops_only_their_kept_reads() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let both = [foryou_cache::KIND_HTTP, foryou_cache::KIND_STUCK];
    for who in ["dana", "dana2", "mara"] {
        foryou_cache::put(
            &state,
            "TEAM#1",
            foryou_cache::KIND_STUCK,
            who,
            &json!({"rows": []}),
        )
        .await;
        foryou_cache::put(
            &state,
            "TEAM#1",
            foryou_cache::KIND_HTTP,
            &format!("{who}#abc"),
            &json!({"status": 200, "body": "{}"}),
        )
        .await;
    }
    foryou_cache::touch(&state, "TEAM#1", &both, Some("dana"), true).await;
    let left: Vec<String> = f
        .store
        .items("settings", "TEAM#1")
        .iter()
        .filter_map(|i| i["sk"].as_str().map(str::to_string))
        .collect();
    assert_eq!(left.len(), 4, "{left:?}");
    assert!(
        left.iter()
            .all(|k| !k.ends_with("#dana") && !k.contains("#dana#")),
        "{left:?}"
    );
    assert!(left.iter().any(|k| k.contains("dana2")) && left.iter().any(|k| k.contains("mara")));
}

// ── Kept signals, the version poll, kept boards ─────────────────────────────

fn kept_signals_doc() -> Value {
    json!({
        "mains": [], "repos": [], "deploys": [], "alerts": [], "claims": [],
        "changed": {}, "held": null, "owners_late": false, "changes_late": false
    })
}

async fn body_of(r: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(r.into_body(), 4 << 20).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
fn a_page_load_never_computes_signals_inline() {
    let page = page_source();
    assert!(
        !page.contains("foryou_signals::gather("),
        "the page must read the kept signals, never gather them"
    );
    assert!(page.contains("foryou_signals::kept("));
    // The kept read itself reads one row and starts a background refresh; the
    // reads of GitHub and of the team's tables are in `make_kept` only.
    let all = include_str!("foryou_signals.rs");
    let from = all.find("pub async fn kept(").unwrap();
    let to = all[from..]
        .find("/// Makes this person's signals again")
        .unwrap();
    let body = &all[from..from + to];
    for banned in [
        "gather(",
        "repo_facts(",
        "changes_since(",
        "claims_of(",
        "team_data(",
        "held_update(",
        "get_json(",
    ] {
        assert!(!body.contains(banned), "`kept` must not call {banned}");
    }
    assert!(body.contains("refresh_in_background"));
}

#[tokio::test]
async fn a_load_without_kept_signals_goes_on_and_says_they_are_coming() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let r = foryou::get_for_you(
        State(state.clone()),
        Extension(claims("TEAM#fast")),
        Query(ForYouQuery::default()),
    )
    .await
    .unwrap();
    let v = body_of(r).await;
    assert_eq!(v["kept"]["signals_pending"], true);
    assert!(v["version"].is_string());
}

#[tokio::test]
async fn a_load_with_kept_signals_shows_them_with_no_pending_flag() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    foryou_cache::put(
        &state,
        "TEAM#fast",
        foryou_cache::KIND_SIG,
        "dana",
        &kept_signals_doc(),
    )
    .await;
    let r = foryou::get_for_you(
        State(state),
        Extension(claims("TEAM#fast")),
        Query(ForYouQuery::default()),
    )
    .await
    .unwrap();
    let v = body_of(r).await;
    assert_eq!(v["kept"]["signals_pending"], false);
    assert!(v["kept"]["signals_as_of"].is_string());
}

#[tokio::test]
async fn a_poll_that_shows_the_current_version_gets_nothing_back_and_fast() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let first = foryou::get_for_you(
        State(state.clone()),
        Extension(claims("TEAM#fast")),
        Query(ForYouQuery::default()),
    )
    .await
    .unwrap();
    let version = body_of(first).await["version"]
        .as_str()
        .unwrap()
        .to_string();
    // The poll: the kept page and the person's settings, then 304. A budget
    // of three table reads (the page, the settings, a spare) on a slow table.
    f.store.hold_calls(HOLD_MS);
    let at = Instant::now();
    let r = foryou::get_for_you(
        State(state.clone()),
        Extension(claims("TEAM#fast")),
        Query(ForYouQuery {
            since: Some(version.clone()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(r.status(), axum::http::StatusCode::NOT_MODIFIED);
    assert!(
        at.elapsed() < Duration::from_millis(HOLD_MS * 3),
        "the poll took {:?}",
        at.elapsed()
    );
    // A caller that shows another version gets the page.
    let r = foryou::get_for_you(
        State(state.clone()),
        Extension(claims("TEAM#fast")),
        Query(ForYouQuery {
            since: Some("old".into()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(r.status(), axum::http::StatusCode::OK);
    assert_eq!(body_of(r).await["version"], version.as_str());
    f.store.hold_calls(0);
    // What the person changes in their own settings makes the next poll a
    // full read again.
    foryou::update_prefs(&state, &claims("TEAM#fast"), |p| {
        p.muted_kinds.insert("review".into());
        Ok(())
    })
    .await
    .unwrap();
    let r = foryou::get_for_you(
        State(state),
        Extension(claims("TEAM#fast")),
        Query(ForYouQuery {
            since: Some(version),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(r.status(), axum::http::StatusCode::OK);
}

#[tokio::test]
async fn an_old_stuck_read_is_shown_at_once_and_renewed_behind() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let slow = Duration::from_millis(HOLD_MS);
    foryou_cache::put(
        &state,
        "TEAM#fast",
        foryou_cache::KIND_STUCK,
        "dana",
        &json!({"rows": []}),
    )
    .await;
    let rows = f.store.items("settings", "TEAM#fast");
    let row = rows
        .iter()
        .find(|r| r["sk"].as_str().is_some_and(|s| s.contains("#stuck#")))
        .unwrap();
    f.store.put(
        "settings",
        &[
            ("pk", json!("TEAM#fast")),
            ("sk", row["sk"].clone()),
            ("doc", row["doc"].clone()),
            ("at", json!(chrono::Utc::now().timestamp() - 600)),
        ],
    );
    f.store.hold_calls(HOLD_MS);
    for fresh in [None, Some("1".to_string())] {
        let at = Instant::now();
        let out = foryou::get_stuck(
            State(state.clone()),
            Extension(claims("TEAM#fast")),
            Query(ForYouQuery {
                fresh,
                ..Default::default()
            }),
        )
        .await;
        assert!(
            at.elapsed() < slow * 6,
            "the stuck read waited ({:?})",
            at.elapsed()
        );
        assert_eq!(out.0["stale"], true);
        assert!(out.0["as_of"].is_string());
    }
}

#[tokio::test]
async fn kept_boards_answer_with_their_age_and_never_ask_jira() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    foryou_cache::put(
        &state,
        "TEAM#fast",
        foryou_cache::KIND_BOARDS,
        "all",
        &json!({"boards": [{"id": 7, "name": "Booking"}]}),
    )
    .await;
    f.store.hold_calls(HOLD_MS);
    let at = Instant::now();
    let out = super::course::boards(State(state), Extension(claims("TEAM#fast")))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert!(at.elapsed() < Duration::from_millis(HOLD_MS * 3));
    assert_eq!(out.0["boards"][0]["name"], "Booking");
    assert!(out.0["age_seconds"].is_number());
}

#[tokio::test]
async fn a_webhook_marks_the_kept_signals_and_page_old() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    for kind in [foryou_cache::KIND_SIG, foryou_cache::KIND_PAGE] {
        foryou_cache::put(&state, "TEAM#fast", kind, "dana", &json!({})).await;
    }
    foryou_cache::on_github_event(&state, "TEAM#fast", "check_run").await;
    let t = chrono::Utc::now().timestamp();
    for kind in [foryou_cache::KIND_SIG, foryou_cache::KIND_PAGE] {
        let k = foryou_cache::get(&state, "TEAM#fast", kind, "dana")
            .await
            .unwrap();
        assert!(k.dirty && !k.fresh(t) && k.usable(t), "{kind}");
    }
}

/// The replayed pattern (invented data): a whole page is kept for Dana; a
/// read that misses something (here the signals, not read yet) answers
/// with the whole one and leaves it kept, instead of replacing it with a
/// page that lacks what it couldn't read.
#[tokio::test]
async fn a_read_that_missed_something_never_replaces_the_whole_page_kept() {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    let team = "TEAM#whole";
    let whole = json!({
        "page": {
            "needs": {"returned": [{"key": "pr:acme/web#41", "kind": "ready_to_merge"}]},
            "sources": [{"name": "Pull requests", "read": "ok", "detail": ""}],
            "kept": {},
        },
        "version": "v-whole",
        "prefs_v": null,
        "login": "dana-ortiz",
        "whole": true,
    });
    foryou_cache::put(&state, team, foryou_cache::KIND_PAGE, "dana", &whole).await;
    let r = foryou::get_for_you(
        State(state.clone()),
        Extension(claims(team)),
        Query(ForYouQuery {
            fresh: Some("1".into()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let v = body_of(r).await;
    assert_eq!(v["version"], "v-whole", "the whole page answers");
    assert_eq!(v["needs"]["returned"][0]["key"], "pr:acme/web#41");
    assert_eq!(v["kept"]["page_stale"], true, "shown with its age");
    let kept = foryou_cache::get(&state, team, foryou_cache::KIND_PAGE, "dana")
        .await
        .unwrap();
    assert_eq!(kept.doc["version"], "v-whole", "and stays kept");
    // Once the signals are read, a whole read replaces it.
    foryou_cache::put(
        &state,
        team,
        foryou_cache::KIND_SIG,
        "dana",
        &kept_signals_doc(),
    )
    .await;
    let r = foryou::get_for_you(
        State(state.clone()),
        Extension(claims(team)),
        Query(ForYouQuery {
            fresh: Some("1".into()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let v = body_of(r).await;
    assert_ne!(v["version"], "v-whole", "{} {}", v["sources"], v["kept"]);
    let kept = foryou_cache::get(&state, team, foryou_cache::KIND_PAGE, "dana")
        .await
        .unwrap();
    assert_eq!(kept.doc["whole"], true);
    assert_eq!(kept.doc["login"], "dana-ortiz");
}

/// Two sessions of the same person, one from before they linked the GitHub
/// account they use now: both get the page made for the record's login,
/// and a page kept for the other login is never served to either.
#[tokio::test]
async fn every_session_of_one_person_gets_the_page_for_their_login_now() {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let team = "TEAM#who";
    state
        .dynamo
        .put_item()
        .table_name(&state.config.users_table_name)
        .item("pk", A::S(team.into()))
        .item("sk", A::S("USER#dana".into()))
        .item("github_login", A::S("dana-ortiz".into()))
        .send()
        .await
        .unwrap();
    // A page kept for the login an older session carried.
    foryou_cache::put(
        &state,
        team,
        foryou_cache::KIND_PAGE,
        "dana",
        &json!({"page": {"viewer": {"github": "dana-old"}, "kept": {}}, "version": "v-old", "prefs_v": null, "login": "dana-old", "whole": true}),
    )
    .await;
    let mut old = claims(team);
    old.github_login = Some("dana-old".into());
    for c in [old, claims(team)] {
        let r = foryou::get_for_you(
            State(state.clone()),
            Extension(c),
            Query(ForYouQuery::default()),
        )
        .await
        .unwrap();
        let v = body_of(r).await;
        assert_ne!(v["version"], "v-old");
        assert_eq!(v["viewer"]["github"], "dana-ortiz");
        assert_eq!(v["accounts"]["github"]["login"], "dana-ortiz");
    }
}
