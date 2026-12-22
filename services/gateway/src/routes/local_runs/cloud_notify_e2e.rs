//! Runs in the cloud tell their person the way runs on a machine do,
//! replayed against the AWS stand-in (its SES is the mail sink): each event
//! from the run's own record, through `common::local_runs::cloud`, which
//! the worker calls where a run's status changes. Checks who hears it, once,
//! on which channels, with which link; that a person who answered, is
//! looking at the run, has no linked account or is on another team doesn't;
//! and that email is the last resort: once, late, and only for what still
//! needs them.
//!
//! Invented data only: Larkspur, Priya Raman, SHOP-412.

use std::sync::Arc;

use axum::extract::State;
use axum::{Extension, Json};
use common::agent_policy::approvals::Approval;
use common::local_runs::cloud;
use common::local_runs::send::{self, NoticeCheck, NoticeMessage, Told};
use runner_api::notify::{Channel, Inbox, LocalNotify, Moment};
use serde_json::{json, Value};

use super::tests::{claims, member, read, setup, ADMIN, PRIYA, SAM, TEAM};
use super::{dash, jira_rows_tests, notify_e2e};
use crate::fake_aws::Fake;
use crate::AppState;

const OTHER_TEAM: &str = "TEAM#fernway";
const PRIYA_JIRA: &str = "712020:priya-raman";

struct World {
    f: Fake,
    state: Arc<AppState>,
}

impl World {
    async fn new() -> World {
        let (f, state) = setup().await;
        let mut s = Arc::try_unwrap(state).ok().expect("one owner");
        s.config.ses_from_address = "coderhelm@larkspur.example".into();
        let w = World {
            f,
            state: Arc::new(s),
        };
        // Quiet hours follow the clock; off unless a test turns them on.
        for p in [PRIYA, SAM, ADMIN] {
            w.save(p, |n| n.quiet.on = false).await;
        }
        w
    }

    async fn save(&self, person: &str, change: impl FnOnce(&mut LocalNotify)) {
        let who = Extension(claims(person, "member", None));
        let (_, v) = read(dash::notifications(State(self.state.clone()), who.clone()).await).await;
        let mut n: LocalNotify = serde_json::from_value(v).unwrap();
        n.time_zone = "UTC".into();
        change(&mut n);
        let (s, v) = read(
            dash::save_notifications(State(self.state.clone()), who, Default::default(), Json(n))
                .await,
        )
        .await;
        assert_eq!(s, 200, "{v}");
    }

    /// A run in the cloud that Priya started from GitHub.
    fn run(&self, id: &str, status: &str, more: &[(&str, Value)]) {
        let mut item = vec![
            ("team_id", json!(TEAM)),
            ("run_id", json!(id)),
            ("ticket_id", json!("SHOP-412")),
            ("title", json!("Show the order total")),
            ("status", json!(status)),
            ("requester_key", json!("github:priya-raman")),
        ];
        item.extend(more.iter().cloned());
        self.f.store.put("runs", &item);
    }

    async fn told(&self, id: &str) -> Vec<(String, Told)> {
        cloud::on_run(&dash::send_ctx(&self.state), TEAM, id, |_| false).await
    }

    async fn inbox(&self, person: &str) -> Inbox {
        let who = Extension(claims(person, "member", None));
        let (_, v) =
            read(dash::inbox(State(self.state.clone()), who, Default::default()).await).await;
        serde_json::from_value(v).unwrap()
    }

    async fn later(&self, person: &str) {
        notify_e2e::half_an_hour_later(&self.state, person).await;
    }

    /// The person's last email was hours ago.
    fn hours_after_the_last_email(&self, person: &str) {
        let table = &self.state.config.settings_table_name;
        let sk = format!("LOCAL_MAIL_DAY#{person}");
        let row = self.f.store.get(table, TEAM, &sk).expect("an email today");
        let mut day: Value = serde_json::from_str(row["data"].as_str().unwrap()).unwrap();
        day["last_at"] = json!(day["last_at"].as_i64().unwrap() - 5 * 3600);
        self.f.store.put(
            table,
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(sk)),
                ("data", json!(day.to_string())),
            ],
        );
    }

    fn subjects(&self) -> Vec<String> {
        self.f
            .store
            .emails()
            .iter()
            .map(|e| {
                e["Content"]["Simple"]["Subject"]["Data"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    fn emails_to(&self, address: &str) -> Vec<String> {
        self.f
            .store
            .emails()
            .iter()
            .filter(|e| e["Destination"]["ToAddresses"][0] == address)
            .map(|e| e["Content"]["Simple"]["Body"]["Text"]["Data"].to_string())
            .collect()
    }
}

fn question(q: &str) -> (&'static str, Value) {
    (
        "questions",
        json!(json!({"questions": [{"id": "q1", "question": q}]}).to_string()),
    )
}

fn waits(action: &str) -> (&'static str, Value) {
    (
        "waiting_on",
        json!(json!({"action": action, "detail": "", "url": "", "questions": 0, "since": "2026-12-14T10:00:00Z"}).to_string()),
    )
}

/// A run's id and status, what else its record says, the line's title, whether
/// an email waits.
type Case = (
    &'static str,
    &'static str,
    Vec<(&'static str, Value)>,
    &'static str,
    bool,
);

/// One replay per event: the bell line, its link, whether an email waits,
/// and the same message delivered again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_event_of_a_cloud_run_tells_the_person_who_started_it_once() {
    let w = World::new().await;
    let pr = ("pr_number", json!(18));
    let cases: Vec<Case> = vec![
        (
            "ASK",
            "needs_input",
            vec![question("Which currency?")],
            "SHOP-412 needs your answer",
            true,
        ),
        (
            "OK",
            "needs_input",
            vec![waits("Approve the plan on the run page")],
            "SHOP-412 needs your approval",
            true,
        ),
        (
            "STEP",
            "needs_input",
            vec![waits("Turn the repository on")],
            "SHOP-412 is waiting for you",
            true,
        ),
        (
            "FAIL",
            "failed",
            vec![("error_message", json!("The tests don't start."))],
            "SHOP-412 stopped",
            true,
        ),
        (
            "PR",
            "completed",
            vec![pr.clone()],
            "SHOP-412: pull request ready",
            false,
        ),
        (
            "REVIEW",
            "needs_input",
            vec![waits("Review pull request #18"), pr],
            "SHOP-412: pull request ready",
            false,
        ),
    ];
    for (id, status, more, title, mailed) in cases {
        w.run(id, status, &more);
        let told = w.told(id).await;
        assert_eq!(told.len(), 1, "{id}: {told:?}");
        let (who, t) = &told[0];
        assert_eq!(who, PRIYA);
        assert!(t.inbox && !t.duplicate, "{id}: {t:?}");
        assert_eq!(t.email, mailed, "{id}: {t:?}");
        assert!(!t.digest, "{id}: the digest is off until she turns it on");
        assert!(!t.desktop, "{id}: she has no machine to show it");

        let line = w.inbox(PRIYA).await.items.remove(0);
        assert_eq!(line.title, title);
        let link = if id == "ASK" {
            "/foryou/answer?run=ASK".to_string()
        } else {
            format!("/runs/detail?id={id}")
        };
        assert_eq!(line.link, link);

        // The same message again: nothing.
        let again = w.told(id).await;
        assert!(again[0].1.duplicate, "{id}: {again:?}");
    }
    assert!(w.f.store.emails().is_empty(), "nothing is emailed at once");
    // Later, all that still needs her is one email.
    for _ in 0..3 {
        w.later(PRIYA).await;
    }
    assert_eq!(w.subjects(), ["4 runs need you"]);
    let text = w.emails_to("priya@larkspur.example").remove(0);
    for id in ["run=ASK", "id=OK", "id=STEP", "id=FAIL"] {
        assert!(text.contains(id), "{id}: {text}");
    }
    assert!(
        !text.contains("id=PR") && !text.contains("Your team"),
        "{text}"
    );
    assert_eq!(w.inbox(PRIYA).await.items.len(), 6);
    assert!(w.inbox(SAM).await.items.is_empty(), "nobody else hears it");
}

/// The same moments of a run on her machine: the same bell and email, and the pull request is not told again once the cloud finishes
/// the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_events_of_a_run_on_a_machine_go_the_same_way_once() {
    let w = World::new().await;
    for (moment, kind, mailed) in [
        (Moment::NeedsAnswer, "needs_answer", true),
        (Moment::Failed, "failed", true),
        (Moment::PrReady, "finished", false),
    ] {
        let tell = || {
            dash::notify(
                &w.state, TEAM, PRIYA, moment, kind, "SHOP-412", "LOCAL", 1, 1,
            )
        };
        let t = tell().await;
        assert!(t.inbox && t.email == mailed && !t.digest, "{kind}: {t:?}");
        assert!(tell().await.duplicate, "{kind}");
    }
    w.run(
        "LOCAL",
        "completed",
        &[
            ("executor", json!("local")),
            ("local_landed", json!(true)),
            ("pr_number", json!(18)),
        ],
    );
    assert!(w.told("LOCAL").await.is_empty());
    assert_eq!(w.inbox(PRIYA).await.items.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_moved_on_or_goes_on_by_itself_tells_nobody() {
    let w = World::new().await;
    let pr = ("pr_number", json!(18));
    let mut held = common::run_wait::WaitingOn::fixed("Paused", "", "");
    held.pause = Some(
        serde_json::from_value(json!({"kind": "token_limit", "limit": "new tokens",
            "used": 100, "max": 100, "resumes_at": "2027-01-01T00:00:00Z"}))
        .unwrap(),
    );
    for (id, status, more) in [
        ("ANSWERED", "retried", vec![question("Which currency?")]),
        ("WORKING", "running", vec![question("Which currency?")]),
        ("CANCELLED", "cancelled", vec![]),
        (
            "MERGED",
            "completed",
            vec![pr.clone(), ("pr_outcome", json!("merged"))],
        ),
        (
            "DRAFT",
            "completed",
            vec![pr.clone(), ("draft_hold", json!("{}"))],
        ),
        (
            "COVERED",
            "completed",
            vec![pr, ("covered_by", json!("{}"))],
        ),
        ("NOTHING", "completed", vec![]),
    ] {
        w.run(id, status, &more);
        assert!(w.told(id).await.is_empty(), "{id}");
    }
    // A failure CoderHelm resumes by itself is no stop.
    w.run("RESUMES", "failed", &[("error_message", json!("503"))]);
    let ctx = dash::send_ctx(&w.state);
    assert!(cloud::on_run(&ctx, TEAM, "RESUMES", |_| true)
        .await
        .is_empty());
    let held = json!(serde_json::to_string(&held).unwrap());
    w.run("PAUSED", "needs_input", &[("waiting_on", held)]);
    assert!(w.told("PAUSED").await.is_empty());
    assert!(w.inbox(PRIYA).await.items.is_empty());

    // The next failure, after a retry, is news again.
    w.run(
        "AGAIN",
        "failed",
        &[("error_message", json!("x")), ("run_step", json!(1))],
    );
    assert!(!w.told("AGAIN").await[0].1.duplicate);
    w.run(
        "AGAIN",
        "failed",
        &[("error_message", json!("x")), ("run_step", json!(2))],
    );
    assert!(!w.told("AGAIN").await[0].1.duplicate);
}

/// Who: given to someone, that person alone; otherwise who started it and
/// the ticket's assignee.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_people_the_run_is_for_hear_it() {
    let w = World::new().await;
    let ask = question("Which currency?");
    let people = |told: Vec<(String, Told)>| told.into_iter().map(|(p, _)| p).collect::<Vec<_>>();

    w.run(
        "BOTH",
        "needs_input",
        &[ask.clone(), ("route_assignee", json!(SAM))],
    );
    assert_eq!(people(w.told("BOTH").await), [PRIYA, SAM]);
    w.later(SAM).await;
    assert_eq!(w.emails_to("sam@larkspur.example").len(), 1);
    // One person in both parts hears it once.
    w.run(
        "SELF",
        "needs_input",
        &[ask.clone(), ("route_assignee", json!(PRIYA))],
    );
    assert_eq!(people(w.told("SELF").await), [PRIYA]);

    // Her Jira account, linked; and one nobody linked.
    jira_rows_tests::link(&w.f, TEAM, PRIYA, PRIYA_JIRA, "code", PRIYA, "Priya Raman");
    for (id, account, want) in [
        ("LINKED", PRIYA_JIRA, vec![PRIYA]),
        ("UNLINKED", "712020:someone-else", vec![]),
    ] {
        w.run(
            id,
            "needs_input",
            &[
                ask.clone(),
                ("requester_key", json!(format!("jira:{account}"))),
                ("requester_name", json!("Priya Raman")),
            ],
        );
        assert_eq!(people(w.told(id).await), want, "{id}");
        w.run(
            &format!("{id}-ASSIGNEE"),
            "needs_input",
            &[
                ask.clone(),
                ("requester_key", json!("coderhelm:scheduled")),
                ("route_assignee_account", json!(account)),
            ],
        );
        assert_eq!(
            people(w.told(&format!("{id}-ASSIGNEE")).await),
            want,
            "{id}"
        );
    }

    // Given to Sam: his alone, whoever started it.
    let given = common::foryou::Given {
        ticket: "SHOP-500".into(),
        owner: SAM.into(),
        ..Default::default()
    };
    common::foryou::put_given(
        &w.state.dynamo,
        &w.state.config.settings_table_name,
        TEAM,
        &given,
    )
    .await
    .unwrap();
    w.run(
        "GIVEN",
        "needs_input",
        &[ask, ("ticket_id", json!("SHOP-500"))],
    );
    assert_eq!(people(w.told("GIVEN").await), [SAM]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_of_another_team_is_never_told() {
    let w = World::new().await;
    // The same GitHub login and email, on another team; and a person who
    // left this one.
    for (team, sub, login, status) in [
        (OTHER_TEAM, "USER#ravi", "ravi-m", "active"),
        (TEAM, "USER#invited", "new-hire", "invited"),
    ] {
        w.f.store.put(
            "users",
            &[
                ("pk", json!(team)),
                ("sk", json!(sub)),
                ("status", json!(status)),
                ("email", json!(format!("{login}@fernway.example"))),
                ("github_login", json!(login)),
            ],
        );
    }
    for (id, more) in [
        ("BY-LOGIN", vec![("requester_key", json!("github:ravi-m"))]),
        (
            "BY-EMAIL",
            vec![("requester_key", json!("email:ravi-m@fernway.example"))],
        ),
        (
            "BY-ID",
            vec![
                ("requester_key", json!("")),
                ("route_assignee", json!("USER#ravi")),
            ],
        ),
        ("INVITED", vec![("requester_key", json!("github:new-hire"))]),
    ] {
        let mut more = more;
        more.push(question("Which currency?"));
        w.run(id, "needs_input", &more);
        assert!(w.told(id).await.is_empty(), "{id}");
    }
    assert!(w.f.store.emails().is_empty());
    let rows =
        w.f.store
            .items(&w.state.config.settings_table_name, OTHER_TEAM);
    assert!(rows.is_empty(), "{rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_looking_at_the_run_is_told_nothing_about_it() {
    use tower::ServiceExt;
    let w = World::new().await;
    w.run("SEEN", "running", &[("route_assignee", json!(SAM))]);
    // Priya's page refreshes; Sam's API client reads the same run.
    let app = |who: crate::models::Claims| {
        axum::Router::new()
            .route(
                "/runs/:run_id",
                axum::routing::get(crate::routes::api::get_run),
            )
            .layer(Extension(who))
            .with_state(w.state.clone())
    };
    let get = |uri: &str| {
        axum::http::Request::get(uri.to_string())
            .body(axum::body::Body::empty())
            .unwrap()
    };
    let r = app(claims(PRIYA, "member", None))
        .oneshot(get("/runs/SEEN?watching=true"))
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = app(claims(SAM, "member", None))
        .oneshot(get("/runs/SEEN"))
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    w.run(
        "SEEN",
        "needs_input",
        &[question("Which currency?"), ("route_assignee", json!(SAM))],
    );
    let told = w.told("SEEN").await;
    assert!(told[0].1.looking && !told[0].1.inbox, "{told:?}");
    assert!(told[1].1.inbox && !told[1].1.looking, "{told:?}");
    // Sam opened the run before an email was due: none for him either.
    let r = app(claims(SAM, "member", None))
        .oneshot(get("/runs/SEEN?watching=true"))
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    for p in [PRIYA, SAM] {
        w.later(p).await;
    }
    assert!(w.f.store.emails().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quiet_hours_and_choices_apply_to_cloud_runs() {
    use chrono::Timelike;
    let w = World::new().await;
    let now = chrono::Utc::now();
    let hm = |h: u32| format!("{:02}:{:02}", h % 24, now.minute());
    w.save(PRIYA, |n| {
        n.quiet.on = true;
        n.quiet.from = hm(now.hour() + 23);
        n.quiet.to = hm(now.hour() + 2);
    })
    .await;
    // A question comes through (it waits on her); a stop waits for the
    // morning. Both are under the bell.
    let phone = |on: bool| {
        move |n: &mut LocalNotify| {
            n.quiet.urgent_through = on;
        }
    };
    w.run("FAIL", "failed", &[("error_message", json!("x"))]);
    let fail = w.told("FAIL").await;
    assert!(fail[0].1.later && fail[0].1.email, "{fail:?}");
    w.later(PRIYA).await;
    assert!(w.f.store.emails().is_empty(), "held by quiet hours");
    w.run("ASK", "needs_input", &[question("Which currency?")]);
    let ask = w.told("ASK").await;
    assert!(ask[0].1.email && !ask[0].1.later, "{ask:?}");
    assert_eq!(w.inbox(PRIYA).await.items.len(), 2);

    // Nothing let through: both wait for quiet hours to end, and what she
    // answered meanwhile is dropped.
    w.save(PRIYA, phone(false)).await;
    w.run("HELD", "needs_input", &[question("Which size?")]);
    assert!(w.told("HELD").await[0].1.later);
    w.later(PRIYA).await;
    assert!(w.f.store.emails().is_empty(), "held by quiet hours");
    w.run("HELD", "retried", &[question("Which size?")]);
    w.save(PRIYA, |n| n.quiet.on = false).await;
    w.later(PRIYA).await;
    assert_eq!(w.subjects(), ["2 runs need you"]);
    let text = w.emails_to("priya@larkspur.example").remove(0);
    assert!(
        text.contains("run=ASK") && !text.contains("run=HELD"),
        "{text}"
    );

    // Email off for questions: the bell only, whatever the desktop says.
    w.save(PRIYA, |n| {
        n.quiet.on = false;
        n.grid
            .get_mut(&Moment::NeedsAnswer)
            .unwrap()
            .insert(Channel::Email, false);
    })
    .await;
    w.run("OFF", "needs_input", &[question("Which colour?")]);
    let t = w.told("OFF").await;
    assert!(t[0].1.inbox && !t[0].1.email && !t[0].1.desktop, "{t:?}");
}

fn card(id: &str, status: &str) -> Approval {
    serde_json::from_value(json!({
        "id": id, "status": status, "agent": "coder", "kind": "command", "tool": "run_command",
        "command": "npm publish", "run_id": "RUN", "args": {}, "args_hash": "h",
        "asked_because": {"by": "unknown"}, "reason": "Publishing asks first.",
        "created_at": "2026-12-14T10:00:00Z", "expires_at": "2099-12-14T10:12:00Z",
    }))
    .unwrap()
}

/// The check the run queues when it asks for an approval.
fn queued(id: &str) -> NoticeMessage {
    NoticeMessage {
        team_id: TEAM.into(),
        person: String::new(),
        check: NoticeCheck::Approval {
            approval: id.into(),
        },
    }
}

/// A person closed or cancelled the run while its approval still waited:
/// nobody is told of it, and the email that waited isn't sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ended_run_asks_nobody_for_its_approval() {
    use common::agent_policy::store::{DynamoStore, PolicyStore};
    for ended in common::run_status::ENDED_BY_PERSON {
        let w = World::new().await;
        let store = DynamoStore::new(
            w.state.dynamo.clone(),
            w.state.config.settings_table_name.clone(),
        );
        let ctx = dash::send_ctx(&w.state);
        for id in ["ap_1", "ap_2"] {
            store
                .put_approval(TEAM, &card(id, "pending"))
                .await
                .unwrap();
        }
        w.run("RUN", "running", &[]);
        send::check(&ctx, &queued("ap_1")).await;
        assert_eq!(w.inbox(PRIYA).await.items.len(), 1, "{ended}");
        w.run("RUN", ended, &[]);
        send::check(&ctx, &queued("ap_2")).await;
        assert_eq!(w.inbox(PRIYA).await.items.len(), 1, "{ended}");
        w.later(PRIYA).await;
        assert!(w.subjects().is_empty(), "{ended}: {:?}", w.subjects());
    }
}

/// An approval is told while the run waits for it, and not again when the
/// run stops because nobody answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_approval_is_told_while_the_run_works_and_once() {
    use common::agent_policy::store::{DynamoStore, PolicyStore};
    let w = World::new().await;
    let store = DynamoStore::new(
        w.state.dynamo.clone(),
        w.state.config.settings_table_name.clone(),
    );
    w.run("RUN", "running", &[]);
    store
        .put_approval(TEAM, &card("ap_1", "pending"))
        .await
        .unwrap();
    store
        .put_approval(TEAM, &card("ap_2", "approved"))
        .await
        .unwrap();
    let ctx = dash::send_ctx(&w.state);
    for id in ["ap_1", "ap_1", "ap_2"] {
        send::check(&ctx, &queued(id)).await;
    }
    let items = w.inbox(PRIYA).await.items;
    assert_eq!(items.len(), 1, "{items:?}");
    assert_eq!(items[0].title, "SHOP-412 needs your approval");
    assert_eq!(items[0].link, "/runs/detail?id=RUN");

    w.run(
        "RUN",
        "needs_input",
        &[
            waits(common::run_wake::APPROVAL_ACTION),
            ("policy_approval", json!("ap_1")),
        ],
    );
    assert!(w.told("RUN").await[0].1.duplicate);
    // Sam, a member of the team, never heard of it.
    member(&w.f, SAM, "member", None, "active");
    assert!(w.inbox(SAM).await.items.is_empty());
}

/// Everything a run does when nobody is needed, on a machine and in the
/// cloud, and a question she answered in time: no email at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_normal_run_sends_no_email() {
    let w = World::new().await;
    w.run("LOCAL", "running", &[("executor", json!("local"))]);
    for (round, moment, kind) in [
        (1, Moment::Started, "started"),
        (1, Moment::PlanReady, "plan_ready"),
        (1, Moment::PrReady, "finished"),
        (2, Moment::CiFailed, "ci_failed_local"),
        (2, Moment::Failed, "check_failed"),
        (3, Moment::ReviewFindings, "review_findings_local"),
        (3, Moment::Fixed, "fixed"),
        (3, Moment::MachineOff, "machine_off"),
        (3, Moment::MovedToCloud, "moved_to_cloud"),
    ] {
        let t = dash::notify(
            &w.state, TEAM, PRIYA, moment, kind, "SHOP-412", "LOCAL", round, 1,
        )
        .await;
        assert!(t.inbox && !t.email, "{kind}: {t:?}");
        w.later(PRIYA).await;
    }
    w.run("CLOUD", "needs_input", &[question("Which currency?")]);
    assert!(w.told("CLOUD").await[0].1.email);
    w.run("CLOUD", "running", &[question("Which currency?")]);
    w.later(PRIYA).await;
    w.run("CLOUD", "completed", &[("pr_number", json!(18))]);
    assert!(!w.told("CLOUD").await[0].1.email);
    w.later(PRIYA).await;
    assert!(w.f.store.emails().is_empty(), "{:?}", w.subjects());
}

/// Left alone: one email that says what is needed and opens it, however
/// often the message or the check comes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_question_left_alone_sends_exactly_one_email() {
    let w = World::new().await;
    let cases = [
        (
            "ASK",
            "needs_input",
            question("Which currency?"),
            "SHOP-412 needs your answer",
            "/foryou/answer?run=ASK",
        ),
        (
            "OK",
            "needs_input",
            waits("Approve the plan on the run page"),
            "SHOP-412 needs your approval",
            "/runs/detail?id=OK",
        ),
        (
            "FAIL",
            "failed",
            ("error_message", json!("The tests don't start.")),
            "SHOP-412 stopped and needs you",
            "/runs/detail?id=FAIL",
        ),
    ];
    for (id, status, more, subject, link) in cases {
        // Each on a new day, so the cap doesn't join them.
        let before = w.subjects().len();
        w.f.store.put(
            &w.state.config.settings_table_name,
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(format!("LOCAL_MAIL_DAY#{PRIYA}"))),
                ("data", json!("{}")),
            ],
        );
        w.run(id, status, &[more]);
        for _ in 0..3 {
            w.told(id).await;
            w.later(PRIYA).await;
        }
        w.hours_after_the_last_email(PRIYA);
        w.told(id).await;
        w.later(PRIYA).await;
        let subjects = w.subjects();
        assert_eq!(subjects.len(), before + 1, "{id}: {subjects:?}");
        assert_eq!(subjects[before], subject);
        let text = w.emails_to("priya@larkspur.example").pop().unwrap();
        assert!(text.contains(link), "{id}: {text}");
    }
}

/// Ten events in an hour are at most one email, and a day never has more
/// than two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_events_are_one_email_and_a_day_has_two_at_most() {
    let w = World::new().await;
    for hour in 0..4 {
        for i in 0..10 {
            let id = format!("R{hour}-{i}");
            w.run(&id, "needs_input", &[question("Which currency?")]);
            w.told(&id).await;
            w.later(PRIYA).await;
        }
        let want = (hour + 1).min(2);
        assert_eq!(w.subjects().len(), want, "{:?}", w.subjects());
        w.hours_after_the_last_email(PRIYA);
    }
    // The second had all that came since the first.
    assert_eq!(w.subjects()[1], "10 runs need you");
}

/// She used CoderHelm since, in the dashboard: she has seen what waits. A
/// tab left open, or her API key, is not her.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_active_since_gets_no_email() {
    let w = World::new().await;
    let here = |active: bool, who: crate::models::Claims| {
        dash::inbox(
            State(w.state.clone()),
            Extension(who),
            axum::extract::Query(dash::Here { active }),
        )
    };
    w.run("ONE", "needs_input", &[question("Which currency?")]);
    assert!(w.told("ONE").await[0].1.email);
    here(true, claims(PRIYA, "member", None)).await;
    w.later(PRIYA).await;
    assert!(w.f.store.emails().is_empty());

    // Long ago by the time of the next question.
    w.f.store.put(
        &w.state.config.settings_table_name,
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(format!("PERSON_ACTIVE#{PRIYA}"))),
            ("seen_at", json!(0)),
        ],
    );
    w.run("TWO", "needs_input", &[question("Which size?")]);
    assert!(w.told("TWO").await[0].1.email);
    here(false, claims(PRIYA, "member", None)).await;
    w.later(PRIYA).await;
    assert_eq!(w.subjects(), ["SHOP-412 needs your answer"]);
}
