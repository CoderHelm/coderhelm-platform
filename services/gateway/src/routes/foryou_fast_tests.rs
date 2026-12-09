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

use super::foryou::{self, ForYouQuery, Sprint};
use super::foryou_cache::{self, KeptHttp};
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
    assert!(src.contains("FOR_YOU_BUDGET"), "the tests read is bounded");
    let all = include_str!("foryou.rs");
    let reads_from = all.find("pub async fn reads(").unwrap();
    let reads_to = all[reads_from..].find("pub async fn forget").unwrap();
    let reads = &all[reads_from..reads_from + reads_to];
    assert!(
        reads.contains("KeptHttp::new"),
        "Jira goes through kept answers"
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

#[tokio::test]
async fn a_slow_jira_cannot_hold_the_page_past_its_budget() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let slow = Slow {
        calls: AtomicUsize::new(0),
    };
    let http = KeptHttp::new(&state, "TEAM#1", "dana", false, &slow);
    let at = Instant::now();
    let sprint = foryou::ask_sprint(&http, &app(), "acct-1").await;
    let took = at.elapsed();
    assert!(
        took < foryou_cache::LIVE_BUDGET + Duration::from_millis(1500),
        "a Jira that never answers held the sprint for {took:?}"
    );
    match sprint {
        Sprint::Failed(why) => assert!(why.contains("in time"), "{why}"),
        other => panic!("expected the sprint to say Jira didn't answer, got {other:?}"),
    }
    assert_eq!(slow.calls.load(Ordering::SeqCst), 1);
}

fn sprint_body() -> Value {
    json!({"sprint": {"found": true}, "issues": [{"key": "BOOK-1"}]})
}

#[tokio::test]
async fn a_kept_sprint_stands_in_for_a_slow_jira_and_says_how_old_it_is() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    // The sprint was read two minutes ago.
    let body = json!({ "forge_secret": "s", "sprint": { "account_id": "acct-1" } });
    let req = HttpRequest::json(&app().issues_url, &body, Limit::Metadata);
    let slow = Slow {
        calls: AtomicUsize::new(0),
    };
    {
        let live = KeptHttp::new(&state, "TEAM#1", "dana", true, &Ok200);
        live.send(req.clone()).await.expect("live read");
    }
    // Make it old (two minutes) by writing the row back dated.
    let rows = f.store.items("settings", "TEAM#1");
    assert_eq!(rows.len(), 1, "the read was kept");
    let sk = rows[0]["sk"].as_str().unwrap().to_string();
    f.store.put(
        "settings",
        &[
            ("pk", json!("TEAM#1")),
            ("sk", json!(sk)),
            ("doc", rows[0]["doc"].clone()),
            ("at", json!(chrono::Utc::now().timestamp() - 120)),
        ],
    );
    let http = KeptHttp::new(&state, "TEAM#1", "dana", false, &slow);
    let at = Instant::now();
    let sprint = foryou::ask_sprint(&http, &app(), "acct-1").await;
    // Older than fresh: shown at once, without asking Jira on this call.
    assert!(at.elapsed() < Duration::from_millis(1200));
    assert_eq!(slow.calls.load(Ordering::SeqCst), 0);
    assert!(
        matches!(sprint, Sprint::Ok(ref l) if l.len() == 1),
        "{sprint:?}"
    );
    let served = http.served();
    assert!(served.stale, "the page must ask again");
    assert!(served
        .oldest
        .is_some_and(|t| t <= chrono::Utc::now().timestamp() - 119));
    // A fresh ask that finds Jira down still shows the kept read, flagged old.
    let http = KeptHttp::new(&state, "TEAM#1", "dana", true, &slow);
    let sprint = foryou::ask_sprint(&http, &app(), "acct-1").await;
    assert!(matches!(sprint, Sprint::Ok(_)), "{sprint:?}");
    assert!(http.served().stale);
}

struct Ok200;

#[async_trait::async_trait]
impl Http for Ok200 {
    async fn send(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
        Ok(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&sprint_body()).unwrap(),
        })
    }
}

#[tokio::test]
async fn a_fresh_kept_read_is_used_without_asking_jira() {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let body = json!({ "forge_secret": "s", "sprint": { "account_id": "acct-2" } });
    let req = HttpRequest::json(&app().issues_url, &body, Limit::Metadata);
    KeptHttp::new(&state, "TEAM#1", "dana", false, &Ok200)
        .send(req.clone())
        .await
        .unwrap();
    let slow = Slow {
        calls: AtomicUsize::new(0),
    };
    let http = KeptHttp::new(&state, "TEAM#1", "dana", false, &slow);
    let r = http.send(req).await.unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(slow.calls.load(Ordering::SeqCst), 0);
    assert!(!http.served().stale);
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
