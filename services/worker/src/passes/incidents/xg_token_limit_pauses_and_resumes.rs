//! xg. Several runs on one install planned, then stopped at the start of
//! building with "CoderHelm met an error it doesn't know how to repair, and
//! stopped without trying again: Monthly new tokens limit reached ... ",
//! headed "Look at what stopped the run, put it right, then press Retry"
//! and "Needs a person". The month turned at 00:00 UTC and nothing resumed
//! them: a person pressed Retry hours later. The classifier knew only the
//! older wording of the limit ("limit exceeded"), so the refusal every model
//! call now gives ("limit reached") read as an error nobody knew. No warning
//! came before the limit, and new runs kept starting into it. The same
//! night a run stopped with the same frame because the ticket's branch held
//! a teammate's commits with no pull request.
//!
//! Guarantees (replayed on the acme bookstore):
//! - a refused model call is a typed pause (`token_room::Pause`), never an
//!   unknown error and never a person's step; it keeps the run's
//!   continuation and resumes in place, from that step, when the month
//!   turns or the limit is raised;
//! - a new run waits for token room when what is left is less than a run
//!   of its kind takes; runs in progress come first on what is left;
//! - admins are warned at 80% and 95%, once each a month, with the day the
//!   limit runs out at this month's pace;
//! - the month's turn wakes the paused runs at 00:00 UTC on the 1st;
//! - a teammate's branch is left as it is and the run works on the next
//!   free `<branch>-N`;
//! - "an error it doesn't know how to repair ... put it right, then press
//!   Retry" is unreachable: an error nobody classified is CoderHelm's own
//!   problem (an internal alert, one plain line, retries with backoff);
//! - runs an older release stopped this way are found by their stored words
//!   and go on by themselves after the deploy.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::{DateTime, Utc};
use common::run_fail::{update, Cause, RunFailure};
use common::run_recovery::{self as rr, Kind};
use common::run_wait::WaitingOn;
use common::token_limits::{Limit, LimitKind, LimitUse, TokenLimits};
use common::token_room::{self as tr, Pause, PauseKind, RunUse, Waiting};
use common::usage::UsageTotals;

use crate::clients::github::{alternate_branch, LeftBranch};
use crate::passes::recover::{resend_for, Resend};

const MOD: &str = include_str!("../mod.rs");
const RECOVER: &str = include_str!("../recover.rs");
const RUN_WAKE: &str = include_str!("../run_wake.rs");
const TOKEN_ROOM: &str = include_str!("../token_room.rs");
const GITHUB: &str = include_str!("../../clients/github.rs");
const API_STACK: &str = include_str!("../../../../../infra/lib/api-stack.ts");
const GATEWAY_WAKE: &str = include_str!("../../../../gateway/src/routes/run_wake.rs");
const GATEWAY_API: &str = include_str!("../../../../gateway/src/routes/api.rs");

/// The refusal a model call gave on the bookstore's install.
const REFUSED: &str = "Implement failed: Monthly new tokens limit reached (40.3M of 40M). New \
    model calls are stopped until the month turns or an admin raises the limit in Settings, \
    Token Limit.";

/// The words an older release stored on a run it stopped this way.
const OLD_STOP: &str = "CoderHelm met an error it doesn't know how to repair, and stopped \
    without trying again: Monthly new tokens limit reached (40.3M of 40M). New model calls are \
    stopped until the month turns or an admin raises the limit in Settings, Token limits.";

fn at(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn sv(u: &common::run_fail::Update, k: &str) -> String {
    u.values[k].as_s().unwrap().clone()
}

fn limit(max: u64) -> TokenLimits {
    TokenLimits {
        limits: vec![Limit {
            kind: LimitKind::NewTokens,
            max,
        }],
        legacy: false,
    }
}

fn new_tokens(n: u64) -> UsageTotals {
    UsageTotals {
        tokens_in_uncached: n / 4,
        tokens_out: n - n / 4,
        ..Default::default()
    }
}

/// The bookstore's finished runs: a Jira run takes about 3M new tokens.
fn history() -> Vec<RunUse> {
    (1..=5)
        .map(|i| RunUse {
            run_id: format!("01DONE{i}"),
            kind: "jira".into(),
            status: "completed".into(),
            updated_at: format!("2026-11-0{i}T10:00:00Z"),
            used: new_tokens(3_000_000),
            paused_mid_run: false,
        })
        .collect()
}

fn item(pairs: &[(&str, &str)]) -> HashMap<String, AttributeValue> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), AttributeValue::S(v.to_string())))
        .collect()
}

#[test]
fn a_refused_call_mid_run_is_a_typed_pause_that_resumes_from_its_step_after_the_month_turns() {
    // Classified as the limit, never as an unknown error.
    let c = rr::classify(REFUSED);
    assert_eq!(c.kind, Kind::TokenLimit);
    let needs = match rr::next(&c, &rr::Ledger::default(), "implement|abc") {
        rr::Next::NeedsYou(n) => n,
        other => panic!("{other:?}"),
    };
    assert!(needs.pause.is_some(), "typed");

    // The ending at 21:10 UTC on Nov 30: waiting on the limit, the pause on
    // the record, the one line said, no person's step.
    let needs = rr::usage_limit_at(REFUSED, at("2026-11-30T21:10:00Z"));
    let u = update(
        "01BOOK",
        &RunFailure {
            cause: Cause::NeedsYou {
                reason: &needs.detail,
                needs: &needs,
            },
            ..Default::default()
        },
        "now",
    );
    assert_eq!(sv(&u, ":failed"), common::run_status::NEEDS_INPUT);
    let wait: WaitingOn = serde_json::from_str(&sv(&u, ":wo")).unwrap();
    let p = wait.pause.clone().expect("a typed pause");
    assert_eq!(
        p,
        Pause {
            kind: PauseKind::TokenLimit,
            limit: "new tokens".into(),
            used: 40_300_000,
            max: 40_000_000,
            room: 0,
            need: 0,
            in_progress: false,
            resumes_at: "2026-12-01T00:00:00+00:00".into(),
            line: "Paused: this month's token limit is used up (40.3M of 40M). Resumes by itself \
                   on Dec 1, 00:00 UTC when the month turns, or as soon as an admin raises the \
                   limit."
                .into(),
            settings_path: "/settings/budget".into(),
            model: String::new(),
        }
    );
    assert_eq!(wait.action, p.line);
    assert_eq!(u.said, p.line);
    for text in [&wait.action, &u.said, &sv(&u, ":err")] {
        assert!(!text.contains("Retry"), "{text}");
        assert!(!text.contains("doesn't know how to repair"), "{text}");
        assert_eq!(common::rendered::person_text(text), None, "{text}");
    }

    // The run keeps its continuation: the same run, one step on, from its
    // checkpoint. Not a held draft.
    let stop = fn_body(RECOVER, "\npub async fn stop_for_person(");
    assert!(
        stop.find("needs.pause.is_some()").unwrap() < stop.find("keep_resume_message(").unwrap()
    );
    assert!(MOD.contains(
        "let goes_on = parked || needs_you.as_ref().is_some_and(|n| n.pause.is_some());"
    ));
    assert!(MOD.contains("let salvaged = if continued || guard_ended || goes_on {"));
    let mut rec = item(&[
        ("team_id", "TEAM#acme"),
        ("run_id", "01BOOK"),
        ("status", "needs_input"),
        ("repo", "acme/bookstore-web"),
        ("ticket_source", "jira"),
        ("ticket_id", "BOOK-12"),
        ("updated_at", "2026-11-30T21:10:00Z"),
    ]);
    rec.insert(common::run_wait::FIELD_WAITING_ON.into(), wait.to_attr());
    rec.insert("run_step".into(), AttributeValue::N("3".into()));
    match resend_for(&rec) {
        Some(Resend::Ticket(t)) => {
            assert_eq!(t.continuation_run_id.as_deref(), Some("01BOOK"));
            assert_eq!(t.continuation, 4, "one step on, from where it stopped");
        }
        other => panic!("{other:?}"),
    }

    // Before the month turns: still at the limit, nothing wakes. After:
    // the new month's counters are empty, and it goes on.
    let waiting = [Waiting {
        run_id: "01BOOK".into(),
        kind: "jira".into(),
        mid_run: true,
        room_wait: false,
        since: "2026-11-30T21:10:00Z".into(),
        used: new_tokens(1_200_000),
    }];
    assert!(tr::plan_wakes(
        &limit(40_000_000),
        &new_tokens(40_300_000),
        &history(),
        &waiting,
        50
    )
    .is_empty());
    assert!(!p.month_turned(at("2026-11-30T23:59:59Z")));
    assert!(p.month_turned(at("2026-12-01T00:00:30Z")));
    assert_eq!(
        tr::plan_wakes(
            &limit(40_000_000),
            &UsageTotals::default(),
            &history(),
            &waiting,
            50
        ),
        vec!["01BOOK".to_string()]
    );
    // It resumes in place, from its checkpoint: never superseded by a new
    // run, and never by the gateway's retry-style wake.
    let wake = fn_body(TOKEN_ROOM, "\npub async fn resume_in_place(");
    assert!(wake.contains("super::recover::resend_for(item)"));
    assert!(!wake.contains("superseded"));
    assert!(
        GATEWAY_WAKE.contains("!(wake == Wake::Limit && common::token_room::waits_on_limit(i))")
    );
}

#[test]
fn a_new_run_waits_for_token_room_instead_of_starting_into_the_wall() {
    let h = history();
    let need = tr::estimate(&h, "jira").unwrap();
    assert_eq!(need.uncached_total(), 3_000_000);
    // 1.2M left for a run that takes about 3M.
    let p = tr::start_room(
        &limit(40_000_000),
        &new_tokens(38_800_000),
        &UsageTotals::default(),
        &need,
        at("2026-11-28T09:00:00Z"),
    )
    .expect("waits");
    assert_eq!(p.kind, PauseKind::TokenRoom);
    assert_eq!((p.room, p.need), (1_200_000, 3_000_000));
    assert!(p.line.starts_with(
        "Waiting for token room: this month's token limit has 1.2M left and a run like this \
         takes about 3M. Starts by itself on Dec 1, 00:00 UTC"
    ));
    assert_eq!(common::rendered::person_text(&p.line), None);
    let needs = rr::paused(p.clone());
    assert_eq!(
        (needs.kind, needs.pause.as_ref()),
        (Kind::TokenLimit, Some(&p))
    );
    // Plenty of room: it starts.
    assert!(tr::start_room(
        &limit(40_000_000),
        &new_tokens(20_000_000),
        &UsageTotals::default(),
        &need,
        at("2026-11-28T09:00:00Z"),
    )
    .is_none());

    // The pipeline asks before a new run's first pass, after the limit's
    // own check, and ends the run once (never returned as an error to end
    // again).
    let rp = fn_body(MOD, "\nasync fn run_passes(");
    let budget = rp.find("over_limit(state, &msg.team_id, run_id)").unwrap();
    let room = rp
        .find("token_room::start_room(state, msg, run_id)")
        .unwrap();
    let first_pass = rp.find("update_pass(").unwrap();
    assert!(budget < room && room < first_pass);
    assert!(rp[room - 200..room].contains("if !msg.same_run()"));
    let after = &rp[room..first_pass];
    assert!(after.contains("token_room::pause(state, msg, run_id, &needs, usage, duration)"));
    assert!(after.contains("return Ok(());"));

    // A run under way waits before its costly step (building) when the
    // rest of it wouldn't fit, and goes first when woken.
    let p = tr::step_room(
        &limit(40_000_000),
        &new_tokens(38_500_000),
        &need,
        &new_tokens(1_000_000),
        at("2026-11-28T09:00:00Z"),
    )
    .expect("waits before building");
    assert!(p.mid_run());
    let step = MOD
        .find("token_room::step_room(state, msg, run_id)")
        .unwrap();
    let build = MOD[step..]
        .find("update_pass(state, &msg.team_id, run_id, \"implement\")")
        .unwrap();
    assert!(build < 600, "checked right before the implement pass");
}

#[test]
fn runs_in_progress_come_first_on_the_room_left() {
    let mut h = history();
    // Half way through, 1M used of the 3M a run takes.
    h.push(RunUse {
        run_id: "01LIVE".into(),
        kind: "jira".into(),
        status: "running".into(),
        updated_at: "2026-11-28T08:00:00Z".into(),
        used: new_tokens(1_000_000),
        paused_mid_run: false,
    });
    let need = tr::estimate(&h, "jira").unwrap();
    let reserve = tr::reserved(&h, &["01NEW"]);
    assert_eq!(reserve.uncached_total(), 2_000_000);
    // 4M left: enough for the new run alone, not before the live run's 2M.
    let month = new_tokens(36_000_000);
    let now = at("2026-11-28T09:00:00Z");
    assert!(tr::start_room(
        &limit(40_000_000),
        &month,
        &UsageTotals::default(),
        &need,
        now
    )
    .is_none());
    assert!(tr::start_room(&limit(40_000_000), &month, &reserve, &need, now).is_some());

    // The wake: a run paused half way goes before new runs that queued
    // earlier, and new runs only take what is left after it.
    let w = |id: &str, mid: bool, since: &str| Waiting {
        run_id: id.into(),
        kind: "jira".into(),
        mid_run: mid,
        room_wait: !mid,
        since: since.into(),
        used: if mid {
            new_tokens(1_000_000)
        } else {
            UsageTotals::default()
        },
    };
    let waiting = vec![
        w("01NEW-A", false, "2026-11-20T10:00:00Z"),
        w("01HALF", true, "2026-11-25T10:00:00Z"),
        w("01NEW-B", false, "2026-11-21T10:00:00Z"),
    ];
    assert_eq!(
        tr::plan_wakes(
            &limit(40_000_000),
            &new_tokens(35_000_000),
            &history(),
            &waiting,
            50
        ),
        vec!["01HALF".to_string(), "01NEW-A".to_string()]
    );
}

#[test]
fn admins_are_warned_at_80_and_95_once_each_with_the_day_it_runs_out() {
    let u = |used| LimitUse {
        kind: LimitKind::NewTokens,
        max: 40_000_000,
        used,
    };
    let levels: Vec<Option<u8>> = [31_000_000, 32_000_000, 37_900_000, 38_000_000, 40_000_000]
        .iter()
        .map(|n| common::token_limits::warning_level(&u(*n)))
        .collect();
    assert_eq!(levels, vec![None, Some(80), Some(80), Some(95), Some(100)]);
    // Each level its own once-a-month key.
    let keys: std::collections::HashSet<String> = [80, 95, 100]
        .iter()
        .map(|l| common::token_limits::warning_sk("2026-11", LimitKind::NewTokens, *l))
        .collect();
    assert_eq!(keys.len(), 3);
    assert_ne!(
        common::token_limits::warning_sk("2026-11", LimitKind::NewTokens, 95),
        common::token_limits::warning_sk("2026-12", LimitKind::NewTokens, 95)
    );
    // The send reads the key first and writes it with the send: once.
    let send = fn_body(MOD, "\nasync fn check_token_usage_warning(");
    let read = send.find("let already_sent").unwrap();
    let skip = send.find("if already_sent {").unwrap();
    let mail = send.find("email::send_notification(").unwrap();
    assert!(read < skip && skip < mail);
    // With the day the limit runs out at this pace.
    let pace = tr::pace_line(32_000_000, 40_000_000, at("2026-11-21T00:00:00Z"));
    assert!(pace.contains("runs out on Nov 26, 00:00 UTC"), "{pace}");
    // The dashboard's banner reads the same level and day.
    assert!(
        GATEWAY_API.contains("warn_level: common::token_limits::warning_level(u).unwrap_or(0),")
    );
    assert!(GATEWAY_API.contains(".then(|| common::token_room::projected_out(u.used, u.max, now))"));
}

#[test]
fn the_months_turn_wakes_the_paused_runs() {
    assert_eq!(
        tr::month_turn(at("2026-11-30T21:10:00Z")),
        at("2026-12-01T00:00:00Z")
    );
    assert_eq!(
        tr::month_turn(at("2026-12-31T23:00:00Z")),
        at("2027-01-01T00:00:00Z")
    );
    // A schedule at 00:00 and 00:01 UTC on the 1st sends the sweep.
    let rule = &API_STACK[API_STACK.find("\"TokenMonthTurnSchedule\"").unwrap()..];
    let rule = &rule[..rule.find("});").unwrap()];
    assert!(rule.contains("events.Schedule.cron({ minute: \"0,1\", hour: \"0\", day: \"1\" })"));
    assert!(rule.contains("type: \"self_heal_sweep\""));
    // The sweep wakes the limit's waits, and those go to the token wake.
    let sweep = fn_body(RECOVER, "\npub async fn self_heal_sweep(");
    assert!(sweep.contains("super::run_wake::wake_limit_waits(state).await"));
    let limit_wake = fn_body(RUN_WAKE, "\npub async fn wake_limit_waits(");
    assert!(limit_wake.contains("super::token_room::wake_team(state, &team, &token).await"));
    // A saved limit sends the sweep at once too.
    let saved = fn_body(GATEWAY_API, "\nasync fn wake_after_limit(");
    assert!(saved.contains("\"type\": \"self_heal_sweep\""));
    // The run page says which woke it.
    let p = Pause::limit_reached(
        &tr::Refusal {
            limit: "new tokens".into(),
            used: 40_300_000,
            max: 40_000_000,
        },
        at("2026-11-30T21:10:00Z"),
    );
    let mut rec = item(&[("status", "needs_input")]);
    rec.insert(
        common::run_wait::FIELD_WAITING_ON.into(),
        WaitingOn {
            action: p.line.clone(),
            pause: Some(p),
            ..Default::default()
        }
        .to_attr(),
    );
    assert_eq!(
        crate::passes::token_room::wake_reason_by(&[&rec], at("2026-12-01T00:00:30Z"), false),
        "the month turned and the token limit started again"
    );
}

#[test]
fn a_teammates_branch_is_left_as_it_is_and_the_run_starts_on_a_new_one() {
    assert_eq!(
        alternate_branch("coderhelm/book-12-cover-image", 2),
        "coderhelm/book-12-cover-image-2"
    );
    let left = LeftBranch {
        left: "coderhelm/book-12-cover-image".into(),
        who: vec!["Riley Reader".into()],
        used: "coderhelm/book-12-cover-image-2".into(),
        first: true,
    };
    let line = left.line();
    assert_eq!(
        line,
        "`coderhelm/book-12-cover-image` holds Riley Reader's commits with no pull request, so it \
         was left as it is; this run works on `coderhelm/book-12-cover-image-2`."
    );
    assert_eq!(common::rendered::person_text(&line), None);
    // Not a hand-off: no wait, no retry, no stop.
    assert!(!line.contains("Retry") && !line.contains("Open a pull request"));

    // The ticket's branch is resolved clear of a teammate's work before any
    // branch is started, and the run says so, in each place a run picks a
    // branch: a one-repository run, a run that moved to the repository its
    // files are in, and each repository of a run with several.
    let resolve = fn_body(MOD, "\nasync fn resolve_run_branch(");
    assert!(resolve.contains(".branch_clear_of_others(owner, name, &branch, base)"));
    assert_eq!(MOD.matches("left.filter(|l| l.first)").count(), 3);
    let say = fn_body(MOD, "\nasync fn say_left_branch(");
    assert!(say.contains("add_progress_note(") && say.contains("post_ticket_notice("));
    // Only a branch that is free or CoderHelm's own is taken.
    let clear = fn_body(GITHUB, "\n    pub async fn branch_clear_of_others(");
    assert!(clear.contains(".held_by_others(owner, repo, &alt, &base)"));
    let held = fn_body(GITHUB, "\n    pub(crate) async fn held_by_others(");
    assert!(held.contains("ResetDecision::NotOurs(who) => Some(who)"));
}

#[test]
fn the_generic_frame_is_unreachable() {
    // Every kind of error, ended through the one ending write: none says
    // the frame, and none waits on a person to "put it right".
    for reason in [
        REFUSED,
        OLD_STOP,
        "Monthly token limit exceeded (5 / 4 tokens). Increase your limit in Settings under Token Limit.",
        "The frobnicator answered something nobody expected",
        "Multi-repo pipeline produced no PRs",
        "HTTP status client error (422 Unprocessable Entity) for url (https://api.github.com/repos/acme/bookstore-web/pulls): {\"message\":\"Validation Failed\"}",
        "HTTP status server error (502 Bad Gateway) for url (https://api.github.com/repos/acme/bookstore-web/pulls)",
        "",
    ] {
        let u = update("01X", &RunFailure { cause: Cause::Error(reason), ..Default::default() }, "now");
        let mut texts = vec![sv(&u, ":err"), u.said.clone()];
        if let Some(AttributeValue::S(wo)) = u.values.get(":wo") {
            let w: WaitingOn = serde_json::from_str(wo).unwrap();
            texts.push(w.action);
        }
        for t in texts {
            assert!(!t.contains("doesn't know how to repair"), "{reason}: {t}");
            assert!(!t.to_lowercase().contains("put it right"), "{reason}: {t}");
        }
    }
    // An error nobody classified: CoderHelm's own, retried with backoff,
    // then parked for the self-heal sweep with an internal alert.
    let c = rr::classify("The frobnicator answered something nobody expected");
    assert_eq!(c.kind, Kind::Unknown);
    assert!(c.kind.parks() && !c.kind.resumable());
    // The sweep brings back only what this release parked as its own.
    let parked = item(&[
        ("status", "failed"),
        (
            "error_detail",
            "The frobnicator answered something nobody expected",
        ),
        ("error_kind", "unknown"),
    ]);
    assert!(crate::passes::recover::sweep_wants(&parked, "v9"));
    let older = item(&[
        ("status", "failed"),
        (
            "error_message",
            "The frobnicator answered something nobody expected",
        ),
    ]);
    assert!(!crate::passes::recover::sweep_wants(&older, "v9"));
    let mut l = rr::Ledger::default();
    for want in [30, 60, 120] {
        assert_eq!(rr::next(&c, &l, "m"), rr::Next::Retry { delay_secs: want });
        l.record(&c, "retry", "m", "t");
    }
    assert_eq!(rr::next(&c, &l, "m"), rr::Next::Park);
    let end = fn_body(MOD, "\nasync fn end_with(");
    assert!(end.contains(
        "own_problems::alert(state, &msg.team_id, run_id, \"unclassified_error\", &c.plain)"
    ));

    // The guard fails the phrase anywhere a person reads it.
    assert!(common::rendered::person_text(OLD_STOP).is_some());
    assert!(common::rendered::person_text(
        "Look at what stopped the run, put it right, then press Retry"
    )
    .is_some());

    // No producer is left in the services' code (comments and tests aside).
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut found = Vec::new();
    let mut stack = vec![
        root.join("common/src"),
        root.join("worker/src"),
        root.join("gateway/src"),
    ];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                if !p.ends_with("incidents") {
                    stack.push(p);
                }
                continue;
            }
            if p.extension().is_none_or(|x| x != "rs") || p.ends_with("rendered.rs") {
                continue;
            }
            let text = std::fs::read_to_string(&p).unwrap_or_default();
            let code = text
                .find("#[cfg(test)]")
                .map_or(text.as_str(), |i| &text[..i]);
            for (i, line) in code.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                if line.contains("know how to repair")
                    || line.contains("put it right, then press Retry")
                {
                    found.push(format!("{}:{}", p.display(), i + 1));
                }
            }
        }
    }
    assert!(
        found.is_empty(),
        "the generic frame is still produced at {found:?}"
    );
}

#[test]
fn runs_stopped_this_way_before_the_deploy_go_on_by_themselves() {
    // The stuck run as an older release left it: waiting on a person, the
    // refusal only in its stored words, no pause, no kept continuation.
    let old_wait = WaitingOn {
        action: "Look at what stopped the run, put it right, then press Retry".into(),
        detail: OLD_STOP.into(),
        handback: "unrepaired".into(),
        ..Default::default()
    };
    let mut rec = item(&[
        ("team_id", "TEAM#acme"),
        ("run_id", "01STUCK"),
        ("status", "needs_input"),
        ("repo", "acme/bookstore-web"),
        ("ticket_source", "jira"),
        ("ticket_id", "BOOK-14"),
        ("error_message", OLD_STOP),
        ("updated_at", "2026-11-30T21:20:00Z"),
    ]);
    rec.insert(
        common::run_wait::FIELD_WAITING_ON.into(),
        old_wait.to_attr(),
    );
    assert!(tr::waits_on_limit(&rec));
    // The limit's wake reads it as a wait on the limit, paused half way.
    let items = vec![rec.clone()];
    let by_team = crate::passes::run_wake::limit_waits(&items);
    assert_eq!(by_team["TEAM#acme"].len(), 1);
    assert!(crate::passes::token_room::waiting_of(&rec).mid_run);
    // It goes on as the same run, one step on, from its checkpoint.
    match resend_for(&rec) {
        Some(Resend::Ticket(t)) => {
            assert_eq!(t.continuation_run_id.as_deref(), Some("01STUCK"));
            assert_eq!(t.continuation, 2, "the step after its first");
        }
        other => panic!("{other:?}"),
    }
    // A wait on something else is left alone.
    let mut other = rec.clone();
    other.insert(
        "error_message".into(),
        AttributeValue::S("Review pull request #8".into()),
    );
    other.insert(
        common::run_wait::FIELD_WAITING_ON.into(),
        WaitingOn {
            action: "Review pull request #8".into(),
            handback: "person_action".into(),
            ..Default::default()
        }
        .to_attr(),
    );
    assert!(!tr::waits_on_limit(&other));
    // The deploy's first sweep runs the limit's wake.
    assert!(RECOVER.contains("report.woken = super::run_wake::wake_limit_waits(state).await;"));
}

/// The body of the function that starts at `head` in `src`.
fn fn_body<'a>(src: &'a str, head: &str) -> &'a str {
    let start = src.find(head).unwrap_or_else(|| panic!("{head} not found"));
    let rest = &src[start..];
    let end = rest
        .find("\n}\n")
        .or_else(|| rest.find("\n    }\n"))
        .unwrap_or(rest.len());
    &rest[..end]
}
