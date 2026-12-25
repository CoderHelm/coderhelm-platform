//! "Work on it in Claude Code" (`open_here`), against the AWS stand-in: a
//! window opens only on the presser's own machine, only when that machine
//! can do it now, and the press is told once, to that machine alone.
//! Invented data only.

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Extension;
use common::local_runs::store::Write;
use runner_api::handed::CAN_HAND_OVER;
use runner_api::machines::LocalState;
use runner_api::open_here::{
    CopyHere, CopyStep, NoWindow, CAN_GIVE_BACK_BY_BRANCH, CAN_OPEN_CLAUDE, CAN_OPEN_WITHOUT_COPY,
    OPEN_WITHIN_SECS,
};
use runner_api::poll::PollRequest;
use serde_json::{json, Value};

use super::handed_tests::claimed;
use super::tests::{beat, claims, enrol, poll, read, setup, ADMIN, PRIYA, SAM, TEAM};
use super::{dash, now, open_here, rfc, tables};

type State_ = std::sync::Arc<crate::AppState>;

/// A heartbeat of a runner that opens Claude.
fn able() -> PollRequest {
    let mut b = beat();
    b.can = vec![CAN_HAND_OVER.into(), CAN_OPEN_CLAUDE.into()];
    b
}

/// The same, with a copy of the run that was given back before.
fn had(run: &str) -> PollRequest {
    let mut b = able();
    b.handed = vec![run.into()];
    b
}

/// The same, with the run's copy kept for the person.
fn keeping(run: &str) -> PollRequest {
    let mut b = had(run);
    b.copies = vec![CopyHere {
        run_id: run.into(),
        ..Default::default()
    }];
    b
}

/// The poll's `open`, each press named, without its name.
fn opens(v: &Value) -> Value {
    let mut v = v["open"].clone();
    for o in v.as_array_mut().unwrap() {
        let o = o.as_object_mut().unwrap();
        let ask = o.remove("ask").unwrap();
        assert!(!ask.as_str().unwrap().is_empty());
    }
    v
}

async fn press_as(state: &State_, who: &str, role: &str, run: &str) -> (StatusCode, Value) {
    read(
        open_here::open(
            State(state.clone()),
            Extension(claims(who, role, None)),
            Path(run.into()),
        )
        .await,
    )
    .await
}

async fn press(state: &State_, run: &str) -> (StatusCode, Value) {
    press_as(state, PRIYA, "member", run).await
}

async fn page(state: &State_, who: &str, run: &str) -> Value {
    let c = claims(who, "member", None);
    match dash::run_view(state, &c, TEAM, run).await {
        Ok(v) => serde_json::to_value(v).unwrap(),
        Err(_) => panic!("the run page reads"),
    }
}

async fn state_of(state: &State_, run: &str) -> Option<LocalState> {
    let rec = tables(state).run_local(TEAM, run).await.unwrap().unwrap();
    rec.state
}

#[tokio::test]
async fn a_press_takes_the_run_and_asks_that_machine_once() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNO1").await;
    poll(&state, &tok, able()).await;
    let v = page(&state, PRIYA, "RUNO1").await;
    assert_eq!(v["claude"]["can_open"], true, "{v}");
    assert_eq!(v["claude"]["machine"], "Priya's MacBook");
    assert!(v["claude"].get("step").is_none(), "{v}");

    let (s, v) = press(&state, "RUNO1").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["machine"], "Priya's MacBook");
    assert_eq!(state_of(&state, "RUNO1").await, Some(LocalState::TakenOver));

    // A press read before the run was hers says so: its ask isn't in there.
    let on = super::session::On {
        open: Some(&device),
        ..Default::default()
    };
    let hers = claims(PRIYA, "member", None);
    let r = super::session::takeover_as(&state, &hers, "RUNO1", on).await;
    assert_eq!(read(r).await.0, StatusCode::CONFLICT);

    // The round is still stopping: nothing is asked until the copy is kept.
    let (_, v) = poll(&state, &tok, able()).await;
    assert!(v.get("open").is_none(), "{v}");
    let v = page(&state, PRIYA, "RUNO1").await;
    assert_eq!(v["claude"]["step"], "stopping", "{v}");

    // Nor with only a copy from an earlier time there: the press waits.
    let (_, v) = poll(&state, &tok, had("RUNO1")).await;
    assert!(v.get("open").is_none(), "{v}");
    let v = page(&state, PRIYA, "RUNO1").await;
    assert_eq!(v["claude"]["step"], "stopping", "{v}");

    // Another machine of hers that claims to keep the copy hears nothing.
    let (other, _, _) = enrol(&state, "Priya's Mac mini").await;
    let (_, v) = poll(&state, &other, keeping("RUNO1")).await;
    assert!(v.get("open").is_none(), "{v}");

    // Nor does a runner that never said it opens Claude.
    let mut old = keeping("RUNO1");
    old.can = vec![CAN_HAND_OVER.into()];
    let (_, v) = poll(&state, &tok, old).await;
    assert!(v.get("open").is_none(), "{v}");

    let (_, v) = poll(&state, &tok, keeping("RUNO1")).await;
    assert_eq!(opens(&v), json!([{"run_id": "RUNO1"}]), "the run only");
    let (_, v) = poll(&state, &tok, keeping("RUNO1")).await;
    assert!(v.get("open").is_none(), "told once: {v}");

    // The page says what the machine says.
    let mut b = keeping("RUNO1");
    b.copies = vec![CopyHere {
        run_id: "RUNO1".into(),
        step: CopyStep::NotOpened,
        why: Some(NoWindow::Locked),
        back_failed: "CoderHelm is being updated.".into(),
        back_again: true,
        ..Default::default()
    }];
    poll(&state, &tok, b.clone()).await;
    let v = page(&state, PRIYA, "RUNO1").await;
    assert_eq!(v["claude"]["step"], "not_opened", "{v}");
    assert_eq!(v["claude"]["why"], "locked", "{v}");
    assert_eq!(
        v["claude"]["back_failed"], "CoderHelm is being updated.",
        "{v}"
    );

    // Open Claude again, on the run that is hers already.
    let (s, v) = press(&state, "RUNO1").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let v = page(&state, PRIYA, "RUNO1").await;
    assert_eq!(v["claude"]["step"], "opening", "{v}");
    let (_, v) = poll(&state, &tok, b).await;
    assert_eq!(opens(&v), json!([{"run_id": "RUNO1"}]));

    let audit = f.store.items("settings", TEAM);
    assert!(
        audit
            .iter()
            .any(|i| i.to_string().contains(open_here::ASKED_TO_OPEN)
                && i.to_string().contains(&device)),
        "the press is in the audit log"
    );
}

#[tokio::test]
async fn nobody_else_opens_a_window_or_takes_the_run() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNO2").await;
    poll(&state, &tok, able()).await;
    let others = [
        (SAM, "member"),
        (ADMIN, "admin"),
        ("APIKEY#k_1", "member"),
        ("APIKEY#k_1", "owner"),
        (PRIYA, "viewer"),
    ];
    for (who, role) in others {
        let (s, v) = press_as(&state, who, role, "RUNO2").await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{who} {role}: {v}");
        assert_ne!(state_of(&state, "RUNO2").await, Some(LocalState::TakenOver));
    }
    // The ticket is Sam's now, and the run is still on Priya's machine.
    tables(&state)
        .set_run(
            TEAM,
            "RUNO2",
            &[("assignee_id", AttributeValue::S(SAM.into()))],
        )
        .await
        .unwrap();
    let (s, v) = press_as(&state, SAM, "member", "RUNO2").await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    assert_ne!(state_of(&state, "RUNO2").await, Some(LocalState::TakenOver));
    assert!(page(&state, SAM, "RUNO2").await.get("claude").is_none());

    // Once it is Priya's, nobody else opens it either.
    let (s, v) = press(&state, "RUNO2").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    poll(&state, &tok, keeping("RUNO2")).await;
    for (who, role) in others {
        let (s, v) = press_as(&state, who, role, "RUNO2").await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{who} {role}: {v}");
    }
    let (_, v) = poll(&state, &tok, keeping("RUNO2")).await;
    assert!(v.get("open").is_none(), "{v}");
    assert!(page(&state, SAM, "RUNO2").await.get("claude").is_none());
}

#[tokio::test]
async fn an_older_or_sleeping_machine_is_said_and_nothing_is_taken() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNO3").await;
    let mut old = beat();
    old.can = vec![CAN_HAND_OVER.into()];
    poll(&state, &tok, old).await;
    let v = page(&state, PRIYA, "RUNO3").await;
    assert_eq!(v["claude"]["cant_open"], "old_runner", "{v}");
    assert_eq!(v["claude"]["give_back"], "older", "{v}");
    let (s, v) = press(&state, "RUNO3").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_ne!(state_of(&state, "RUNO3").await, Some(LocalState::TakenOver));

    tables(&state)
        .beat(TEAM, &device, &able(), now() - 600)
        .await
        .unwrap();
    let v = page(&state, PRIYA, "RUNO3").await;
    assert_eq!(v["claude"]["cant_open"], "offline", "{v}");
    let (s, v) = press(&state, "RUNO3").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(
        v["message"].as_str().unwrap().contains("Priya's MacBook"),
        "{v}"
    );
    assert_ne!(state_of(&state, "RUNO3").await, Some(LocalState::TakenOver));
}

/// The Mac went to sleep after the press. It wakes to a word about it, never
/// to a window.
#[tokio::test]
async fn a_late_press_is_said_and_never_opens() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNO4").await;
    poll(&state, &tok, able()).await;
    assert_eq!(press(&state, "RUNO4").await.0, StatusCode::OK);
    let long_ago = AttributeValue::S(rfc(now() - 3600));
    tables(&state)
        .set_run(TEAM, "RUNO4", &[(open_here::OPEN_AT, long_ago)])
        .await
        .unwrap();
    let v = page(&state, PRIYA, "RUNO4").await;
    assert_eq!(v["claude"]["step"], "not_opened", "{v}");
    assert_eq!(v["claude"]["why"], "late", "{v}");
    let (_, v) = poll(&state, &tok, keeping("RUNO4")).await;
    assert_eq!(opens(&v), json!([{"run_id": "RUNO4", "late": true}]));
}

/// A run with no copy on its machine: the press waits on the machine's own
/// record, and is told once.
#[tokio::test]
async fn a_machine_with_no_copy_is_asked_once_and_says_why_it_couldnt() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNO12").await;
    let mut b = able();
    b.can.push(CAN_OPEN_WITHOUT_COPY.into());
    poll(&state, &tok, b.clone()).await;
    assert_eq!(press(&state, "RUNO12").await.0, StatusCode::OK);
    // Taken over just now: its copy comes by itself.
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert!(v.get("open").is_none(), "{v}");

    let step = || async {
        let v = page(&state, PRIYA, "RUNO12").await["claude"].clone();
        (v["step"].as_str().unwrap_or("").to_string(), v)
    };
    let put = |k: &'static str, v: String| {
        let t = tables(&state);
        async move {
            let v = AttributeValue::S(v);
            t.set_run(TEAM, "RUNO12", &[(k, v)]).await.unwrap()
        }
    };
    put("local_taken_over_at", rfc(now() - 3600)).await;
    assert_eq!(press(&state, "RUNO12").await.0, StatusCode::OK);
    assert_eq!(press(&state, "RUNO12").await.0, StatusCode::OK);
    assert_eq!(step().await.0, "opening");
    // Another machine of hers hears nothing of it.
    let (other, _, _) = enrol(&state, "Priya's Mac mini").await;
    let (_, v) = poll(&state, &other, b.clone()).await;
    assert!(v.get("open").is_none(), "{v}");
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert_eq!(opens(&v), json!([{"run_id": "RUNO12"}]));
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert!(v.get("open").is_none(), "told once: {v}");
    assert_eq!(step().await.0, "opening", "until the machine says more");
    put("local_open_told", rfc(now() - 60)).await;
    assert_eq!(step().await.0, "not_opened");

    // Why, in the machine's words.
    let mut failed = b.clone();
    failed.copies = vec![CopyHere {
        run_id: "RUNO12".into(),
        step: CopyStep::NotOpened,
        why: Some(NoWindow::Failed),
        failed: "GitHub didn't let you in.".into(),
        ..Default::default()
    }];
    poll(&state, &tok, failed).await;
    let (s, v) = step().await;
    assert_eq!(s, "not_opened");
    assert_eq!(v["failed"], "GitHub didn't let you in.");

    // The machine slept past the press: it is dropped, and nothing opens.
    let asks = |secs: i64| json!([{"run": "RUNO12", "at": now() - secs}]).to_string();
    let t = tables(&state);
    let write = |to: String| {
        let (t, device) = (tables(&state), device.clone());
        async move {
            let was = t.device(TEAM, &device).await.unwrap().unwrap().open_asks;
            t.swap_open_asks(TEAM, &device, &was, &to).await.unwrap()
        }
    };
    poll(&state, &tok, b.clone()).await;
    put(open_here::OPEN_AT, rfc(now() - OPEN_WITHIN_SECS - 5)).await;
    assert_eq!(write(asks(OPEN_WITHIN_SECS + 5)).await, Write::Done);
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert!(v.get("open").is_none(), "{v}");
    let left = t.device(TEAM, &device).await.unwrap().unwrap().open_asks;
    assert_eq!(left, "");
    assert_eq!(step().await.1["why"], "late");

    // No longer hers when the machine asks.
    put(open_here::OPEN_AT, rfc(now())).await;
    assert_eq!(write(asks(1)).await, Write::Done);
    put("local_state", "queued".into()).await;
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert!(v.get("open").is_none(), "{v}");
}

/// Two runs pressed at once are both asked for, and a runner that doesn't
/// know it is asked for neither.
#[tokio::test]
async fn presses_for_runs_without_a_copy_keep_each_other() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNO13").await;
    let mut b = able();
    b.can.push(CAN_OPEN_WITHOUT_COPY.into());
    poll(&state, &tok, able()).await;
    assert_eq!(press(&state, "RUNO13").await.0, StatusCode::OK);
    assert_eq!(press(&state, "RUNO13").await.0, StatusCode::OK);
    let t = tables(&state);
    let asks = || async {
        let d = tables(&state).device(TEAM, &device).await.unwrap();
        d.unwrap().open_asks
    };
    assert_eq!(asks().await, "", "it couldn't do anything with it");
    poll(&state, &tok, b).await;
    let other = json!([{"run": "RUNO99", "at": now()}]).to_string();
    let r = t.swap_open_asks(TEAM, &device, "", &other).await.unwrap();
    assert_eq!(r, Write::Done);
    let r = t.swap_open_asks(TEAM, &device, "", "[]").await.unwrap();
    assert_eq!(r, Write::Refused, "somebody else's press is never lost");
    assert_eq!(press(&state, "RUNO13").await.0, StatusCode::OK);
    let now = asks().await;
    assert!(now.contains("RUNO99") && now.contains("RUNO13"), "{now}");
}

/// Theirs, nothing asked to open, and the machine names no copy: the page
/// says so after a while, with what the person can do.
#[tokio::test]
async fn a_copy_that_never_comes_leaves_a_way_on() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNO9").await;
    poll(&state, &tok, able()).await;
    let hers = claims(PRIYA, "member", None);
    let on = super::session::On::default();
    let r = super::session::takeover_as(&state, &hers, "RUNO9", on).await;
    assert_eq!(read(r).await.0, StatusCode::OK);
    let v = page(&state, PRIYA, "RUNO9").await;
    assert_eq!(v["claude"]["step"], "stopping", "{v}");
    let before = AttributeValue::S(rfc(now() - OPEN_WITHIN_SECS - 5));
    tables(&state)
        .set_run(TEAM, "RUNO9", &[("local_taken_over_at", before)])
        .await
        .unwrap();
    let v = page(&state, PRIYA, "RUNO9").await;
    assert_eq!(v["claude"]["step"], "not_opened", "{v}");
    assert_eq!(v["claude"]["why"], "failed", "{v}");
    assert_eq!(v["claude"]["can_open"], true, "{v}");
    // Once it is there after all, the page says how it is.
    poll(&state, &tok, keeping("RUNO9")).await;
    let v = page(&state, PRIYA, "RUNO9").await;
    assert_eq!(v["claude"]["step"], "kept", "{v}");
}

#[tokio::test]
async fn a_run_that_ended_after_the_press_opens_no_window() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNO10").await;
    poll(&state, &tok, able()).await;
    assert_eq!(press(&state, "RUNO10").await.0, StatusCode::OK);
    let ended = AttributeValue::S(common::run_status::CANCELLED.into());
    tables(&state)
        .set_run(TEAM, "RUNO10", &[("status", ended)])
        .await
        .unwrap();
    let (_, v) = poll(&state, &tok, keeping("RUNO10")).await;
    assert!(v.get("open").is_none(), "{v}");
}

/// The ask is written only on a run that is still theirs, on that machine.
#[tokio::test]
async fn a_press_is_kept_only_while_the_run_is_theirs() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNO11").await;
    poll(&state, &tok, able()).await;
    let t = tables(&state);
    let ask = |who: &'static str, on: String| {
        let t = tables(&state);
        async move {
            t.set_while_theirs(TEAM, "RUNO11", who, &on, open_here::OPEN_AT, "asked")
                .await
                .unwrap()
        }
    };
    assert_eq!(ask(PRIYA, device.clone()).await, Write::Refused, "not yet");
    assert_eq!(press(&state, "RUNO11").await.0, StatusCode::OK);
    assert_eq!(ask(SAM, device.clone()).await, Write::Refused);
    assert_eq!(ask(PRIYA, "dev_other".into()).await, Write::Refused);
    assert_eq!(ask(PRIYA, device.clone()).await, Write::Done);
    // Given back meanwhile.
    let queued = AttributeValue::S("queued".into());
    t.set_run(TEAM, "RUNO11", &[("local_state", queued)])
        .await
        .unwrap();
    assert_eq!(ask(PRIYA, device).await, Write::Refused);
}

#[tokio::test]
async fn presses_are_limited() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNO5").await;
    poll(&state, &tok, able()).await;
    let mut limited = 0;
    for _ in 0..25 {
        if press(&state, "RUNO5").await.0 == StatusCode::TOO_MANY_REQUESTS {
            limited += 1;
        }
    }
    // Two minutes' worth at the most, however the clock falls.
    assert!(limited >= 5, "{limited}");
}

#[tokio::test]
async fn give_it_back_is_offered_only_when_the_branch_can_take_the_work() {
    let (f, mut state) = setup().await;
    std::sync::Arc::get_mut(&mut state)
        .expect("nobody else has the state")
        .config
        .worker_function_name = "worker".into();
    let (tok, _) = claimed(&f, &state, "RUNO6").await;
    poll(&state, &tok, able()).await;
    let (s, v) = press(&state, "RUNO6").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let mut b = keeping("RUNO6");
    b.can.push(CAN_GIVE_BACK_BY_BRANCH.into());
    poll(&state, &tok, b).await;
    let way = |v: Value| v["claude"]["give_back"].as_str().unwrap_or("").to_string();

    // No branch the server could take it from.
    assert_eq!(way(page(&state, PRIYA, "RUNO6").await), "not");

    tables(&state)
        .set_run(
            TEAM,
            "RUNO6",
            &[
                ("local_branch", AttributeValue::S("shop-500-runo6".into())),
                ("base_branch", AttributeValue::S("main".into())),
            ],
        )
        .await
        .unwrap();
    let key = common::local_runs::store::Tables::blob_key(TEAM, "RUNO6", 0, "ticket");
    tables(&state)
        .put_blob(&key, &json!({"ticket_id": "SHOP-500"}))
        .await
        .unwrap();
    // The worker that runs now doesn't go on from such a branch.
    let v = page(&state, PRIYA, "RUNO6").await;
    assert_eq!(v["claude"]["no_push"]["code"], "updating", "{v}");
    assert_eq!(way(v), "not");
    f.store
        .set_worker_takes(&[common::local_runs::given::TAKES]);
    let v = page(&state, PRIYA, "RUNO6").await;
    assert!(v["claude"].get("no_push").is_none(), "{v}");
    assert!(v["claude"].get("waiting").is_none(), "{v}");
    for (kept, waits) in [
        (r#"[{"ids":["resume"],"message":{}}]"#, false),
        (r#"[{"ids":["c1"],"message":{}}]"#, true),
    ] {
        let kept = AttributeValue::S(kept.into());
        tables(&state)
            .set_run(TEAM, "RUNO6", &[("local_follow_next", kept)])
            .await
            .unwrap();
        let v = page(&state, PRIYA, "RUNO6").await;
        assert_eq!(v["claude"]["waiting"] == true, waits, "{v}");
    }
    let v = page(&state, PRIYA, "RUNO6").await;
    assert_eq!(way(v), "branch");

    // A runner that can't do it keeps the page honest too.
    poll(&state, &tok, keeping("RUNO6")).await;
    assert_eq!(way(page(&state, PRIYA, "RUNO6").await), "not");
}

#[tokio::test]
async fn work_that_is_being_checked_is_not_taken_over() {
    let (f, state) = setup().await;
    let (tok, _) = claimed(&f, &state, "RUNO7").await;
    poll(&state, &tok, able()).await;
    let pushed = AttributeValue::S("pushed".into());
    tables(&state)
        .set_run(TEAM, "RUNO7", &[("local_state", pushed)])
        .await
        .unwrap();
    let (s, v) = press(&state, "RUNO7").await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let said = v["message"].as_str().unwrap();
    assert!(said.contains("once that's done"), "{v}");
    assert_ne!(state_of(&state, "RUNO7").await, Some(LocalState::TakenOver));
}

#[tokio::test]
async fn give_it_back_on_the_page_always_comes_to_an_end() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNO8").await;
    poll(&state, &tok, able()).await;
    let (s, v) = press(&state, "RUNO8").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    poll(&state, &tok, keeping("RUNO8")).await;
    let step = || async {
        let v = page(&state, PRIYA, "RUNO8").await;
        v["claude"]["step"].as_str().unwrap_or("").to_string()
    };
    let put = |k: &'static str, ago: i64| {
        let at = AttributeValue::S(rfc(now() - ago));
        let t = tables(&state);
        async move { t.set_run(TEAM, "RUNO8", &[(k, at)]).await.unwrap() }
    };
    let c = claims(PRIYA, "member", None);
    let (s, v) = read(
        super::handed::give_back(State(state.clone()), Extension(c), Path("RUNO8".into())).await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(step().await, "back_pressed");

    // Nothing heard for minutes.
    put("local_give_back_at", 600).await;
    assert_eq!(step().await, "no_answer");

    // Told, and not a word since: what it said before is no answer.
    let (_, v) = poll(&state, &tok, keeping("RUNO8")).await;
    assert_eq!(v["give_back"], json!(["RUNO8"]), "{v}");
    assert_eq!(step().await, "back_pressed");
    put(super::handed::TOLD, 600).await;
    tables(&state)
        .beat(TEAM, &device, &keeping("RUNO8"), now() - 700)
        .await
        .unwrap();
    assert_eq!(step().await, "no_answer");

    // Its next word is the answer: why it didn't go back.
    let mut b = keeping("RUNO8");
    b.copies = vec![CopyHere {
        run_id: "RUNO8".into(),
        back_failed: "GitHub refused the push.".into(),
        ..Default::default()
    }];
    poll(&state, &tok, b).await;
    let v = page(&state, PRIYA, "RUNO8").await;
    assert_eq!(v["claude"]["step"], "kept", "{v}");
    assert_eq!(v["claude"]["back_failed"], "GitHub refused the push.");
}
