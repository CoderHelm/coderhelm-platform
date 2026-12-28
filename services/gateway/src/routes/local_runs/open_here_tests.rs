//! "Work on it in Claude Code" (`open_here`), against the AWS stand-in: a
//! window opens only on the presser's own machine, only when that machine
//! can do it now, and the press is told once, to that machine alone.
//! Invented data only.

use crate::behind::on_heap;
use crate::fake_aws;
use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Extension;
use common::local_runs::store::{Work, Write};
use runner_api::handed::CAN_HAND_OVER;
use runner_api::machines::LocalState;
use runner_api::open_here::{
    CopyHere, CopyStep, NoWindow, CAN_GIVE_BACK_BY_BRANCH, CAN_OPEN_CLAUDE, CAN_OPEN_WITHOUT_COPY,
    OPEN_WITHIN_SECS,
};
use runner_api::poll::PollRequest;
use runner_api::tickets::TicketState;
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
        on_heap(|| {
            open_here::open(
                State(state.clone()),
                Extension(claims(who, role, None)),
                Path(run.into()),
            )
        })
        .await,
    )
    .await
}

async fn press(state: &State_, run: &str) -> (StatusCode, Value) {
    press_as(state, PRIYA, "member", run).await
}

async fn page(state: &State_, who: &str, run: &str) -> Value {
    let c = claims(who, "member", None);
    match on_heap(|| dash::run_view(state, &c, TEAM, run)).await {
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
    poll(&state, &tok, failed.clone()).await;
    let (s, v) = step().await;
    assert_eq!(s, "not_opened");
    assert_eq!(v["failed"], "GitHub didn't let you in.");

    // Pressed while it named the run, which its next poll doesn't.
    assert_eq!(press(&state, "RUNO12").await.0, StatusCode::OK);
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert_eq!(opens(&v), json!([{"run_id": "RUNO12"}]));
    // Named in both: told once, not by the name and by the press.
    poll(&state, &tok, failed.clone()).await;
    assert_eq!(press(&state, "RUNO12").await.0, StatusCode::OK);
    let (_, v) = poll(&state, &tok, failed.clone()).await;
    assert_eq!(opens(&v), json!([{"run_id": "RUNO12"}]));
    for next in [failed, b.clone()] {
        let (_, v) = poll(&state, &tok, next).await;
        assert!(v.get("open").is_none(), "told once: {v}");
    }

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
}

/// Given back, ended, a teammate's or on another machine before the next
/// poll: the press is dropped for good, so no window opens then, nor when
/// the run is hers there again.
#[tokio::test]
async fn a_press_is_dropped_once_the_run_isnt_hers_there() {
    let (f, state) = setup().await;
    let (tok, device) = claimed(&f, &state, "RUNO17").await;
    let mut b = able();
    b.can.push(CAN_OPEN_WITHOUT_COPY.into());
    poll(&state, &tok, b.clone()).await;
    assert_eq!(press(&state, "RUNO17").await.0, StatusCode::OK);
    let t = tables(&state);
    let put = |k: &'static str, v: &str| {
        let (t, v) = (tables(&state), AttributeValue::S(v.into()));
        async move { t.set_run(TEAM, "RUNO17", &[(k, v)]).await.unwrap() }
    };
    let run = super::handed_tests::run_item(&state, "RUNO17").await;
    for (field, now_is) in [
        ("local_state", "queued"),
        ("status", common::run_status::CANCELLED),
        ("local_taken_over_by", SAM),
        ("local_handed_device", "dev_other"),
    ] {
        let was = run[field].as_str().unwrap();
        for look in [false, true] {
            let at = rfc(now());
            put(open_here::OPEN_AT, if look { "" } else { &at }).await;
            put("local_give_back_at", if look { &at } else { "" }).await;
            let ask = json!([{"run": "RUNO17", "at": now(), "look": look}]).to_string();
            let w = t.swap_open_asks(TEAM, &device, "", &ask).await.unwrap();
            assert_eq!(w, Write::Done);
            put(field, now_is).await;
            let (_, v) = poll(&state, &tok, b.clone()).await;
            assert!(v.get("open").is_none(), "{field}, {look}: {v}");
            put(field, was).await;
            let (_, v) = poll(&state, &tok, b.clone()).await;
            assert!(v.get("open").is_none(), "{field}, {look}, again: {v}");
        }
    }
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
    let d = t.device(TEAM, &device).await.unwrap().unwrap();
    open_here::look_there(&t, &d, "RUNO13").await.unwrap();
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

/// `run` as its machine left it: finished work waits for the check of what
/// lands, and the machine has five minutes to take that round.
async fn asked_to_check(f: &fake_aws::Fake, state: &State_, run: &str) -> Work {
    use common::local_runs::{check_again::FIRST_LANDING, store::Tables};
    let (_, device) = claimed(f, state, run).await;
    let t = tables(state);
    let text = |v: &str| AttributeValue::S(v.into());
    let sets = [
        ("lease_holder", text("")),
        ("local_state", text("queued")),
        (common::local_runs::route::FIELD_ASSIGNEE, text(PRIYA)),
        // The note written with the offer leaves it: the list goes by it.
        ("updated_at", text(&chrono::Utc::now().to_rfc3339())),
    ];
    t.set_run(TEAM, run, &sets).await.unwrap();
    let round = t.run_local(TEAM, run).await.unwrap().unwrap().round;
    let mut work = t.work(TEAM, PRIYA, run).await.unwrap().unwrap();
    work.round = round + 1;
    work.state = "queued".into();
    work.device = String::new();
    work.follow_up = true;
    work.target_device = device;
    work.fallback_at = now() + 300;
    t.put_work(&work).await.unwrap();
    let key = Tables::blob_key(TEAM, run, round + 1, FIRST_LANDING);
    let first = json!({"upload_key": "upload-1"});
    t.put_blob(&key, &first).await.unwrap();
    work
}

/// What her list of tickets says about `run`, which stands at `state` there
/// and by its row alone is hers to take.
async fn listed(state: &State_, run: &str, stands: TicketState) -> String {
    let row = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(TEAM.into()))
        .key("run_id", AttributeValue::S(run.into()))
        .send()
        .await;
    let runs = [row.unwrap().item.unwrap()];
    let mut at = super::tickets::standing(&runs, PRIYA, chrono::Utc::now());
    let says = (at.state, at.instead.as_str());
    assert_eq!(says, (stands, ""), "the row alone offers the takeover");
    super::tickets::look_closer(state, TEAM, &runs, &mut at).await;
    at.instead
}

/// The machine is asked to check what lands, and hasn't taken that round yet:
/// its finished work is neither on the branch nor in a copy. The run is at
/// the round before, and only the queue names the one that waits.
#[tokio::test]
async fn work_that_waits_for_its_machines_check_is_not_taken_over() {
    use common::local_runs::{check_again::FIRST_LANDING, store::Tables, Tick, TickMessage};
    use common::messages::WorkerMessage;
    let (f, state) = setup().await;
    let mut work = asked_to_check(&f, &state, "RUNO14").await;
    let round = work.round - 1;
    let t = tables(&state);
    let key = Tables::blob_key(TEAM, "RUNO14", round + 1, FIRST_LANDING);

    let hers = claims(PRIYA, "member", None);
    let take = || async {
        let on = super::session::On::default();
        read(super::session::takeover_as(&state, &hers, "RUNO14", on).await).await
    };
    let listed = || listed(&state, "RUNO14", TicketState::CoderHelm);
    let moves = || {
        let sent = f.store.sent();
        let ticks = sent.iter().filter_map(|b| match serde_json::from_str(b) {
            Ok(WorkerMessage::LocalTick(m)) => Some(m),
            _ => None,
        });
        ticks.collect::<Vec<TickMessage>>()
    };
    let before = moves().len();
    let (s, v) = take().await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let said = v["message"].as_str().unwrap();
    assert!(said.contains("waits up to 5 minutes"), "{v}");
    assert!(said.contains("\"Run in cloud now\""), "{v}");
    assert_eq!(v["message"], json!(listed().await));
    let at = state_of(&state, "RUNO14").await;
    assert_ne!(at, Some(LocalState::TakenOver));
    assert_eq!(moves().len(), before, "the machine has its time");

    // Somebody chose to wait longer: that holds here too.
    work.fallback_at = now() + 6 * 3600;
    t.put_work(&work).await.unwrap();
    let (s, v) = take().await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let said = v["message"].as_str().unwrap();
    assert!(said.contains("waits up to 6 hours"), "{v}");
    assert_eq!(moves().len(), before, "{v}");

    // Past that time the cloud is asked for it, for the run as it is now:
    // the look that was to do it may be gone.
    let epoch = t
        .run_local(TEAM, "RUNO14")
        .await
        .unwrap()
        .unwrap()
        .lease
        .epoch;
    work.fallback_at = now() - 1;
    t.put_work(&work).await.unwrap();
    // Only the takeover asks for it, so the list offers that.
    assert_eq!(listed().await, "");
    let (s, v) = take().await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(
        v["message"].as_str().unwrap().contains("checks it now"),
        "{v}"
    );
    let sent = moves();
    assert_eq!(sent.len(), before + 1, "{sent:?}");
    let last = sent.last().unwrap();
    assert_eq!((last.run_id.as_str(), last.round), ("RUNO14", round + 1));
    assert!(
        matches!(last.tick, Tick::ToCloud { epoch: Some(e), .. } if e == epoch),
        "{last:?}"
    );

    // Once it is over, the run is theirs to take.
    t.delete_blob(&key).await;
    assert_eq!(listed().await, "");
    let (s, v) = take().await;
    assert_eq!(s, StatusCode::OK, "{v}");
}

/// The same while the run waits for an answer: the list says what the
/// takeover would.
#[tokio::test]
async fn a_run_that_waits_for_an_answer_is_listed_as_the_takeover_sees_it() {
    let (f, state) = setup().await;
    asked_to_check(&f, &state, "RUNO16").await;
    let asks = common::run_status::NEEDS_INPUT;
    let sets = [("status", AttributeValue::S(asks.into()))];
    let t = tables(&state);
    t.set_run(TEAM, "RUNO16", &sets).await.unwrap();

    let hers = claims(PRIYA, "member", None);
    let on = super::session::On::default();
    let took = super::session::takeover_as(&state, &hers, "RUNO16", on).await;
    let (s, v) = read(took).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    let said = v["message"].as_str().unwrap();
    assert!(said.contains("waits up to 5 minutes"), "{v}");
    let list = listed(&state, "RUNO16", TicketState::NeedsAnswer).await;
    assert_eq!(list, said);
}

/// Both of a waiting follow-up's ways to the cloud ask for the run as it was
/// read, so the second of two presses moves nothing more (the worker's
/// `a_move_asked_for_twice_lands_finished_work_once`).
#[tokio::test]
async fn a_follow_up_is_sent_to_the_cloud_as_the_run_was_read() {
    use common::local_runs::Tick;
    use common::messages::WorkerMessage;
    use runner_api::machines::{FollowAction, FollowRequest};
    let (f, state) = setup().await;
    claimed(&f, &state, "RUNO15").await;
    let t = tables(&state);
    let free = [("lease_holder", AttributeValue::S(String::new()))];
    t.set_run(TEAM, "RUNO15", &free).await.unwrap();
    let mut work = t.work(TEAM, PRIYA, "RUNO15").await.unwrap().unwrap();
    work.state = "queued".into();
    work.follow_up = true;
    t.put_work(&work).await.unwrap();
    let rec = t.run_local(TEAM, "RUNO15").await.unwrap().unwrap();
    let before = f.store.sent().len();
    for action in [
        FollowAction::CloudNow,
        FollowAction::FollowUpsToCloud,
        FollowAction::FollowUpsToCloud,
    ] {
        let sent = super::follow::run_follow_up(
            State(state.clone()),
            Extension(claims(PRIYA, "member", None)),
            Path("RUNO15".into()),
            axum::Json(FollowRequest { action }),
        );
        let (s, v) = read(sent.await).await;
        assert_eq!(s, StatusCode::OK, "{v}");
    }
    let sent = f.store.sent();
    let epochs = sent[before..]
        .iter()
        .filter_map(|b| match serde_json::from_str(b) {
            Ok(WorkerMessage::LocalTick(m)) => match m.tick {
                Tick::ToCloud { epoch, .. } => Some(epoch),
                _ => None,
            },
            _ => None,
        });
    let epochs: Vec<_> = epochs.collect();
    assert_eq!(epochs, [Some(rec.lease.epoch); 3], "{sent:?}");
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
