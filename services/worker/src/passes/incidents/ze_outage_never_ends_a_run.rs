//! ze. A run had built every planned task and its pull request was open.
//! The service that hands CoderHelm its GitHub tokens on a hybrid install
//! (the hosted token broker) stopped answering: server errors, then a bare
//! `404` from the gateway in front of it, then nothing at all.
//!
//! - The bare 404 carried no reason of CoderHelm's own, and was read as a
//!   refusal of the install: held for minutes and handed to every caller.
//! - The pass that needed GitHub got the held error. Recovery sent the same
//!   pass again inside the hold, where each try got the held error back at
//!   once and the broker was never asked.
//! - The run guard counted those retries as continuations that closed
//!   nothing, and stopped the run as "converged".
//! - The stop's ending went to open the pull request, met the same held
//!   error, read it as "no branch held the work", and ended the run failed:
//!   "no pull request was opened ... Its plan is kept: a comment on the
//!   ticket or Retry goes on from it". The pull request was open with every
//!   task done, and Retry planned from nothing: the word "plan" in that
//!   sentence was read as "the plan failed".
//! - Another run, with no pull request yet, went the same way through the
//!   guard's other count while it was still writing its first file.
//!
//! Guarantees: an answer without CoderHelm's own reason is an outage
//! whatever its status, and its error says when the broker is asked again;
//! a retry never starts before that; a retry of an error that passes by
//! itself is its own kind of step and the run guard never counts it; the
//! stop's pull request step says why it opened nothing, and only "no
//! branch" and "no work" end a run as stopped; an unreachable service never
//! ends a run and asks no person (with its pull request on the record it
//! waits on it and is resumed to read it; without one it is parked at its
//! step, looks again by itself, from any step, and goes on when GitHub can
//! be reached, with the stop's own ending when its guard had stopped it);
//! the stopped run's words never deny a pull request its record holds and
//! promise nothing about a later run; and Retry of a run the guard stopped
//! takes up its plan and branch.
//!
//! The pipeline's own decisions run here in the pipeline's order, against a
//! token broker that plays recorded answers on the case's own clock.

use std::collections::VecDeque;
use std::sync::Mutex;

use super::fixture::fn_src;
use crate::models::TicketMessage;
use crate::passes::recover::fakes::{FakeHost, FakeRun};
use crate::passes::recover::{self, At, Recovered};
use crate::passes::run_guard::{self, GuardState, NextStep, Target, Waited};
use crate::passes::stop_pr::OpenError;
use common::ci_watch::{self, WaitState};
use common::github_wait;
use common::handback::HumanOnly;
use common::hybrid::client::{self, CallError};
use common::run_recovery::{self as rr, Kind};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// When the case starts (2030-03-04 10:00:00 UTC).
const T0: i64 = 1_898_935_200;

const TEAM: &str = "TEAM#acme";
const RUN: &str = "01HZX3M5Q8R2T4V6W7Y9A1B2C3";

/// Words the run never says during the outage.
const NEVER_SAID: [&str; 4] = [
    "no pull request was opened",
    "shipped",
    "Its plan is kept",
    "Stopped for a person",
];

/// A DynamoDB client that sends nothing: a request is only built.
fn offline() -> aws_sdk_dynamodb::Client {
    let conf = aws_sdk_dynamodb::Config::builder()
        .behavior_version(aws_sdk_dynamodb::config::BehaviorVersion::latest())
        .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
        .build();
    aws_sdk_dynamodb::Client::from_conf(conf)
}

/// The broker: what it answers to each ask while it is down, in order (then
/// silence), and when it answers again.
struct Broker {
    while_down: Mutex<VecDeque<u16>>,
    back_at: i64,
    /// When it was asked.
    asked: Mutex<Vec<i64>>,
}

impl Broker {
    fn down(statuses: &[u16], back_at: i64) -> Broker {
        Broker {
            while_down: Mutex::new(statuses.iter().copied().collect()),
            back_at,
            asked: Mutex::new(Vec::new()),
        }
    }

    /// The token as a pass gets it: the real client (its cache, its hold of
    /// the last error, what the error carries), asking this broker.
    async fn token(&self, installation: u64, now: i64) -> Result<String, CallError> {
        client::github_token_with(installation, now, || async {
            self.asked.lock().unwrap().push(now);
            if now >= self.back_at {
                return Ok(serde_json::json!({
                    "token": "ghs_invented",
                    "expires_at": "2099-01-01T00:00:00Z",
                }));
            }
            match self.while_down.lock().unwrap().pop_front() {
                // The gateway in front of the broker answers for it.
                Some(status) => Err(client::answer_error(
                    status,
                    &serde_json::json!({ "message": "no reason of CoderHelm's own" }),
                )),
                // Nothing answers.
                None => Err(CallError {
                    status: None,
                    code: client::UNREACHABLE.into(),
                    message: "CoderHelm's servers didn't answer: error sending request".into(),
                    retry_at: None,
                }),
            }
        })
        .await
    }

    fn asks(&self) -> usize {
        self.asked.lock().unwrap().len()
    }
}

/// What sits in the queue for the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Queued {
    /// The same pass again, sent by recovery.
    Retry,
    /// A parked run's look.
    Look,
}

/// A run as its record holds it, its queue, and the clock.
struct Run {
    installation: u64,
    now: i64,
    status: &'static str,
    pr: u64,
    /// The pass the run is in.
    pass: &'static str,
    guard: GuardState,
    /// The message its next delivery carries.
    msg: TicketMessage,
    /// The run page's own lines (the orchestrator's).
    notes: Vec<String>,
    host: FakeHost,
    /// The recovery path's record of the run (its ledger, its notes).
    store: FakeRun,
    queue: Option<(i64, Queued)>,
    /// The pass wraps the error it met in its own words, as the coder's
    /// write path does.
    wraps: bool,
    retries: u32,
    looks: u32,
    /// The pass got its token and went on.
    went_on: bool,
    /// Every status the run had.
    statuses: Vec<&'static str>,
}

impl Run {
    fn new(installation: u64, pr: u64, pass: &'static str, guard: GuardState) -> Run {
        Run {
            installation,
            now: T0,
            status: "running",
            pr,
            pass,
            guard,
            msg: TicketMessage {
                team_id: TEAM.into(),
                installation_id: installation,
                ticket_id: "GH-41".into(),
                repo_owner: "acme".into(),
                repo_name: "site".into(),
                base_branch: "main".into(),
                continuation: 3,
                continuation_run_id: Some(RUN.into()),
                ..Default::default()
            },
            notes: Vec::new(),
            host: FakeHost::default(),
            store: FakeRun::default(),
            queue: None,
            wraps: false,
            retries: 0,
            looks: 0,
            went_on: false,
            statuses: vec!["running"],
        }
    }

    fn set_status(&mut self, s: &'static str) {
        self.status = s;
        self.statuses.push(s);
    }

    /// Parks the run at its step, as `park_unreachable` does: its next look
    /// no sooner than the broker is asked again, in the message it sends.
    fn park(&mut self, why: &str) {
        let retry_in = recover::retry_not_before(
            client::token_backoff_at(self.installation, self.now).as_ref(),
            self.now,
        ) as u64;
        let wait = github_wait::look(&self.msg.github_wait, self.pass, retry_in, self.now as u64)
            .expect("a look is left");
        if self.msg.github_wait.looks == 0 {
            self.notes.push(run_guard::unreachable_line(why, 0));
        }
        let next = crate::passes::look_message(&self.msg, RUN, wait);
        assert!(next.same_run(), "a look read as a new ticket is dropped");
        assert_eq!(
            next.continuation, self.msg.continuation,
            "a look took a step"
        );
        self.queue = Some((next.github_wait.until as i64, Queued::Look));
        self.msg = next;
    }

    /// One delivery of the run's message, in the order `orchestrate_ticket`
    /// takes it: a parked run's look, the pass, and what the error arm does
    /// with the pass's error.
    async fn deliver(&mut self, broker: &Broker) {
        // A parked run looks before any step starts.
        if self.msg.github_wait.looks > 0 {
            if let Err(e) = broker.token(self.installation, self.now).await {
                if e.parks() {
                    self.looks += 1;
                    self.park(&e.message);
                    return;
                }
            }
        }
        // The pass needs GitHub.
        let e: BoxError = match broker.token(self.installation, self.now).await {
            Ok(_) => {
                self.went_on = true;
                return;
            }
            Err(e) if self.wraps => format!(
                "GitHub rejected the coder's writes to the branch: src/orders/export.ts: {e}"
            )
            .into(),
            Err(e) => Box::new(e),
        };
        // The broker's outage is not GitHub's own rate limit or 5xx: the
        // wait for those is not what takes it.
        assert!(crate::passes::github_pause_of(&*e, self.installation).is_none());
        // The one recovery path (`recover::after_error`).
        let c = rr::classify(&common::run_fail::error_text(&*e));
        assert_eq!(c.kind, Kind::Transient, "{}", c.plain);
        let hold = recover::broker_hold(&*e, self.installation, self.now);
        let mark = rr::progress_mark(self.pass, "a1b2c3d|pr");
        let at = At {
            owner: "acme",
            repo: "site",
            base: "main",
            mark: &mark,
            now: "2030-03-04T10:00:00Z",
            not_before_secs: recover::retry_not_before(hold.as_ref(), self.now),
            unreachable: hold.as_ref().is_some_and(|h| h.parks()),
        };
        let mut needs_you = None;
        match recover::recover(&self.host, &self.store, &c, &at).await {
            Recovered::Resume { delay_secs, .. } => {
                // `send_next_step` with `NextStep::Retry`: the guard is told.
                let before = self.guard.clone();
                self.guard
                    .on_next_step(NextStep::Retry, 0.0, &Target::default());
                assert_eq!(self.guard, before, "a retry moved the guard's counts");
                assert_eq!(self.guard.trip(), None);
                let at = self.now + i64::from(delay_secs.min(900));
                // Never before the broker is asked again.
                let asked_again = hold.as_ref().and_then(|h| h.retry_at).expect("a hold");
                assert!(at > asked_again, "queued for {at}, asked at {asked_again}");
                self.retries += 1;
                self.queue = Some((at, Queued::Retry));
                // The next step's message, as `try_auto_continue` sends it.
                self.msg = crate::passes::steps::next_message(&self.msg, RUN, 1);
                return;
            }
            Recovered::NeedsYou(n) => needs_you = Some(n),
            Recovered::Park => {}
        }
        // Recovery is out of tries. The service is unreachable, by type:
        // nothing ends here (the error arm, before any ending is written).
        let no_other_reason = needs_you
            .as_ref()
            .is_none_or(|n| n.pause.is_none() && n.why == HumanOnly::Unrepaired);
        if let Some(outage) =
            recover::unreachable(&*e, self.installation, self.now).filter(|_| no_other_reason)
        {
            match Waited::on(self.pr) {
                Waited::OnPullRequest(pr) => {
                    self.notes
                        .push(run_guard::unreachable_line(&outage.message, pr));
                    self.set_status("awaiting_ci");
                }
                _ => self.park(&outage.message),
            }
            return;
        }
        self.set_status(if needs_you.is_some() {
            "needs_input"
        } else {
            "failed"
        });
    }

    /// Delivers what is queued until nothing is, the pass goes on, or
    /// `until` passes.
    async fn work(&mut self, broker: &Broker, until: i64) {
        while let Some((at, kind)) = self.queue.take() {
            if at > until {
                self.queue = Some((at, kind));
                break;
            }
            self.now = at;
            self.deliver(broker).await;
            if self.went_on {
                break;
            }
        }
    }

    /// Every line the run page shows: the orchestrator's and recovery's.
    fn all_notes(&self) -> String {
        let mut all = self.notes.clone();
        all.extend(self.store.notes.lock().unwrap().iter().cloned());
        all.join("\n")
    }

    fn never_failed_and_never_a_persons(&self) {
        for s in &self.statuses {
            assert!(
                !matches!(*s, "failed" | "needs_input"),
                "{:?}",
                self.statuses
            );
        }
        let notes = self.all_notes();
        for old in NEVER_SAID {
            assert!(!notes.contains(old), "{old}: {notes}");
        }
    }
}

/// A run with every task done and its pull request open, in its review
/// pass when the broker goes down for six hours.
#[tokio::test]
async fn a_run_with_its_pull_request_waits_on_it_through_the_outage() {
    let down_for = 6 * 3600;
    let broker = Broker::down(&[503, 502, 404], T0 + down_for);
    let guard = GuardState {
        work_done: true,
        pr_open: true,
        tasks_done: 4,
        after_work: 2,
        ..Default::default()
    };
    let mut run = Run::new(9_200_001, 87, "review", guard.clone());
    run.deliver(&broker).await;
    run.work(&broker, T0 + down_for).await;

    // It tried again while recovery had tries, each time after the broker
    // was asked again, so every try asked the broker itself.
    assert!(run.retries >= 3, "{} retries", run.retries);
    assert!(run.retries as usize <= 2 * rr::MAX_TRANSIENT_TRIES);
    assert_eq!(broker.asks(), run.retries as usize + 1);
    // The guard heard of nothing: the same counts, and no stop.
    assert_eq!(run.guard, guard);
    assert_eq!(run.guard.trip(), None);
    // Out of tries, it waits on its pull request: never failed, never a
    // person's step, and no word about a pull request that wasn't opened.
    assert_eq!(run.status, "awaiting_ci");
    assert!(run.queue.is_none());
    run.never_failed_and_never_a_persons();
    let note = run.notes.last().expect("the wait is said");
    assert!(note.contains("waits on pull request #87"), "{note}");
    assert!(note.contains("goes on from it by itself"), "{note}");

    // Where it waits: the write `wait_on_pr_checks` sends, as DynamoDB
    // reads it. It waits on its checks and carries no GitHub wait, so the
    // parked-wait sweep is free to pick it up.
    let waited_at = run.now;
    let update = run_guard::pr_wait_update(&offline(), "runs", (TEAM, RUN), "t");
    assert_eq!(common::run_ending::placeholders(update.request()), Ok(()));
    let values = update
        .request()
        .get_expression_attribute_values()
        .clone()
        .unwrap_or_default();
    assert_eq!(
        values
            .get(":s")
            .and_then(|v| v.as_s().ok())
            .map(String::as_str),
        Some(common::run_status::AWAITING_CI)
    );
    let expr = update
        .request()
        .get_update_expression()
        .clone()
        .unwrap_or_default();
    assert!(!expr.contains("github_wait"), "{expr}");
    // Its resume is queued no sooner than the broker is asked again; a
    // resume reads a check it can't reach as still pending, and looks
    // again. Lost, the parked-wait sweep sends one within the hour.
    let resume = include_str!("../resume.rs");
    assert!(resume.contains("treating CI as pending"));
    let left = WaitState {
        updated: waited_at,
        ..Default::default()
    };
    assert!(!ci_watch::parked(&left, waited_at + 600));
    assert!(ci_watch::parked(
        &left,
        waited_at + ci_watch::PARKED_AFTER_SECS
    ));

    // Each look at the pull request asks for a token at the broker's pace;
    // while it is down the run stays waiting, and the first look after it
    // answers has its token: the run goes on from its pull request.
    let mut t = waited_at;
    let resumed_at = loop {
        t += github_wait::MAX_HOP_SECS as i64;
        if broker.token(run.installation, t).await.is_ok() {
            break t;
        }
        assert_eq!(run.status, "awaiting_ci");
        assert!(t < T0 + down_for + 1_800, "it never resumed");
    };
    assert!(resumed_at >= T0 + down_for);
    assert!(resumed_at < T0 + down_for + github_wait::MAX_HOP_SECS as i64 + 1);
}

/// A run with no pull request and no task done, writing its first file
/// when the broker stops answering for five hours. The coder's write path
/// wraps the error in its own words.
#[tokio::test]
async fn a_run_without_a_pull_request_is_parked_and_goes_on_by_itself() {
    let down_for = 5 * 3600;
    let broker = Broker::down(&[], T0 + down_for);
    // Two steps of planning came before: two continuations with no task.
    let guard = GuardState {
        continuations: 2,
        ..Default::default()
    };
    let mut run = Run::new(9_200_002, 0, "implement", guard.clone());
    run.wraps = true;
    run.deliver(&broker).await;
    // Recovery's retries: counted as continuations with no task done, they
    // would have taken the run over the guard's limit.
    run.work(&broker, T0 + 3_600).await;
    assert_eq!(run.retries as usize, rr::MAX_TRANSIENT_TRIES);
    assert!(
        guard.continuations + run.retries > run_guard::MAX_CONTINUATIONS_WITHOUT_PROGRESS,
        "the case would not have tripped the old count"
    );
    assert_eq!(run.guard, guard, "a retry moved the guard's counts");
    // Out of tries with no pull request: parked at its step.
    assert_eq!(run.status, "running");
    assert!(matches!(run.queue, Some((_, Queued::Look))));
    assert!(run.msg.github_wait.looks >= 1);
    assert_eq!(run.msg.github_wait.pass, "implement");
    let tried = run.store.ledger.lock().unwrap().attempts.len();
    let said = run.notes.clone();
    assert_eq!(said.len(), 1, "one note for the whole wait: {said:?}");
    assert!(
        said[0].contains("looks again every few minutes"),
        "{said:?}"
    );
    run.never_failed_and_never_a_persons();
    let step = run.msg.continuation;

    // It looks again through the outage. A look is not a step: no retry, no
    // recovery try, no guard count, no GitHub wait, and no second note.
    run.work(&broker, T0 + down_for - 1).await;
    assert!(!run.went_on);
    assert!(run.looks > 10, "{} looks in hours of outage", run.looks);
    assert!(run.looks < github_wait::MAX_LOOKS);
    assert_eq!(run.retries as usize, rr::MAX_TRANSIENT_TRIES);
    assert_eq!(run.store.ledger.lock().unwrap().attempts.len(), tried);
    assert_eq!(run.guard, guard);
    assert_eq!(run.msg.github_wait.waits, 0);
    assert_eq!(run.msg.continuation, step);
    assert_eq!(run.notes, said);
    // A look inside the client's hold asks nobody: the broker was asked at
    // most once per look and per retry.
    assert!(broker.asks() <= (run.looks + run.retries + 1) as usize);

    // The broker answers: the next look goes on with the pass it was in,
    // within one SQS delay of the answer.
    run.work(&broker, T0 + down_for + 900).await;
    assert!(run.went_on, "it never went on");
    assert!(run.now >= T0 + down_for && run.now <= T0 + down_for + 900);
    assert_eq!(run.msg.github_wait.pass, "implement");
    assert_eq!(run.status, "running");
    run.never_failed_and_never_a_persons();
}

/// A run parked in the step it started with (a first step's write, the
/// held draft of a stop, the time limit) looks again as the same run: read
/// as a new ticket, its look was dropped as a duplicate of the run itself,
/// and the run was left running with nothing to go on with.
#[test]
fn a_look_is_the_same_run_from_any_step() {
    let first = TicketMessage {
        team_id: TEAM.into(),
        installation_id: 9_200_005,
        ticket_id: "GH-41".into(),
        repo_owner: "acme".into(),
        repo_name: "site".into(),
        ..Default::default()
    };
    assert!(!first.same_run(), "a ticket's first message is a new run");
    let wait = github_wait::look(&first.github_wait, "implement", 30, T0 as u64).unwrap();
    let look = crate::passes::look_message(&first, RUN, wait);
    assert!(look.same_run());
    assert_eq!(look.continuation, 0, "a look is not a step");
    assert_eq!(look.continuation_run_id.as_deref(), Some(RUN));
    // It goes on with the run it belongs to: the run's ceiling reads it.
    let wrapped = crate::models::WorkerMessage::Ticket(look.clone());
    assert_eq!(wrapped.run_ref(), Some((TEAM, RUN)));
    // And it says so in the message it is sent as.
    let sent: TicketMessage = serde_json::from_str(&serde_json::to_string(&look).unwrap()).unwrap();
    assert!(sent.same_run());
    assert_eq!(sent.github_wait.looks, 1);
}

/// The stop's ending: what `stop_pr` says decides, and only "no branch"
/// and "no work" end a run as stopped.
#[test]
fn only_no_branch_and_no_work_end_a_stopped_run() {
    let iid = 9_200_003;
    let outage = client::answer_error(404, &serde_json::Value::Null);
    let cases: Vec<(BoxError, bool)> = vec![
        (Box::new(outage.clone()), true),
        (
            Box::new(CallError {
                status: None,
                code: client::UNREACHABLE.into(),
                message: "CoderHelm's servers didn't answer: error sending request".into(),
                retry_at: None,
            }),
            true,
        ),
        (
            "HTTP status server error (502 Bad Gateway) for url \
             (https://api.github.com/repos/acme/site/compare/main...coderhelm/gh-41-card-block)"
                .into(),
            true,
        ),
        (
            "HTTP status client error (422 Unprocessable Entity) for url \
             (https://api.github.com/repos/acme/site/pulls): Validation Failed"
                .into(),
            false,
        ),
    ];
    for (e, unreachable) in cases {
        let text = e.to_string();
        let read = OpenError::of(e, iid);
        assert!(!read.nothing_to_open(), "{text}");
        assert_eq!(
            matches!(read, OpenError::Unreachable(_)),
            unreachable,
            "{text}"
        );
    }
    assert!(OpenError::of(Box::new(OpenError::NoWork), iid).nothing_to_open());
    assert!(OpenError::NoBranch.nothing_to_open());
    // Unreachable: a pull request on the record is waited on, else parked.
    assert_eq!(Waited::on(87), Waited::OnPullRequest(87));
    assert_eq!(Waited::on(0), Waited::Parked);

    let guard = include_str!("../run_guard.rs");
    let end = fn_src(guard, "\npub async fn end_if_stopped(");
    let nothing = end
        .find("Err(e) if e.nothing_to_open() =>")
        .expect("the nothing-to-open arm");
    let stopped = end
        .find("mark_run_stopped_by_guard(")
        .expect("the stopped ending");
    let unreachable = end
        .find("Err(super::stop_pr::OpenError::Unreachable(why)) =>")
        .expect("the unreachable arm");
    let waits = end
        .find("wait_out_unreachable(state, msg, run_id, &why)")
        .expect("the wait");
    let refused = end.find("wait_refused(").expect("the refusal's wait");
    assert!(nothing < stopped && stopped < unreachable && unreachable < waits && waits < refused);
    let wait = fn_src(guard, "\npub(crate) async fn wait_out_unreachable(");
    assert!(wait.contains("match Waited::on(pr) {"));
    let checks = wait
        .find("wait_on_pr_checks(state, &msg.team_id, run_id)")
        .expect("the wait on its checks");
    let resumed = wait
        .find("send_pr_resume(state, msg, run_id)")
        .expect("its resume");
    assert!(checks < resumed);
    assert!(wait.contains("park_unreachable(state, msg, run_id, why)"));
    // The resume waits for the broker's hold, as a retry does.
    let resume = fn_src(guard, "\nasync fn send_pr_resume(");
    assert!(resume.contains("retry_not_before(hold.as_ref(), now)"));
    assert!(resume.contains("\"type\": \"resume\""));
}

/// The stopped run's words: never "shipped", never a pull request denied
/// that the record holds, the count that stopped it, and no promise about
/// a later run.
#[test]
fn the_stopped_runs_words_are_true_of_its_record() {
    // Converged after the work: two stale continuations, nine steps since
    // the work.
    let g = GuardState {
        work_done: true,
        tasks_done: 4,
        after_work: 9,
        stale: 2,
        ..Default::default()
    };
    let with_pr = run_guard::unshipped_reason(run_guard::CONVERGED, &g, &OpenError::NoWork, 87);
    assert!(with_pr.contains("pull request #87"), "{with_pr}");
    assert!(!with_pr.contains("no pull request was opened"), "{with_pr}");
    assert!(
        with_pr.contains("last 2 continuation(s) closed nothing"),
        "{with_pr}"
    );
    assert!(
        !with_pr.contains('9'),
        "the steps since the work: {with_pr}"
    );
    let without = run_guard::unshipped_reason(run_guard::CONVERGED, &g, &OpenError::NoBranch, 0);
    assert!(
        without.contains("no pull request was opened because the run has no branch"),
        "{without}"
    );
    // A run with no pull request that had nowhere left to wait (its queue
    // refused the park): the stop says what kept the pull request closed.
    let down = OpenError::Unreachable("CoderHelm's servers didn't answer".into());
    let unreached = run_guard::unshipped_reason(run_guard::CONVERGED, &g, &down, 0);
    assert!(
        unreached.contains("no pull request was opened because CoderHelm's servers didn't answer"),
        "{unreached}"
    );
    let guard = include_str!("../run_guard.rs");
    let end = fn_src(guard, "\npub async fn end_if_stopped(");
    let nowhere = end.find("== Waited::No {").expect("nowhere left to wait");
    assert!(end[nowhere..].contains("&super::stop_pr::OpenError::Unreachable(why.clone()),"));
    // Still building, one continuation over the guard's limit.
    let over = run_guard::MAX_CONTINUATIONS_WITHOUT_PROGRESS + 1;
    let building = GuardState {
        continuations: over,
        tasks_done: 3,
        ..Default::default()
    };
    let stuck =
        run_guard::unshipped_reason(run_guard::CONTINUATIONS, &building, &OpenError::NoWork, 0);
    assert!(
        stuck.contains(&format!("{over} continuation(s) in a row")),
        "{stuck}"
    );
    assert!(stuck.contains("3 task(s) done at best"), "{stuck}");
    for said in [&with_pr, &without, &unreached, &stuck] {
        assert!(!said.contains("shipped"), "{said}");
        assert!(!said.contains("Its plan is kept"), "{said}");
        assert!(!said.contains("goes on from it"), "{said}");
        // Read by its words, as an older Retry does, it still takes up the
        // run: nothing in it says the plan failed.
        assert!(
            common::run_status::retry_resumes("implement", said),
            "{said}"
        );
    }
    // The line a waiting run shows names what it waits on.
    let line = run_guard::unreachable_line("CoderHelm's servers failed to answer (HTTP 404).", 0);
    assert!(line.starts_with("GitHub can't be reached right now (CoderHelm's servers"));
    assert!(line.contains("goes on by itself"), "{line}");
    assert!(!line.contains(".)"), "{line}");
}

/// A run this left failed, as its record stands: its error is the guard's
/// old sentence, written as a guard's stop. A comment on its ticket or the
/// sweep's wake builds the message a person's Retry builds, and the new
/// run's first step takes up the earlier run's plan and branch. (The Retry
/// handler itself is replayed against the gateway's AWS stand-in,
/// `gateway/src/routes/retry_flows.rs`.)
#[test]
fn a_run_left_failed_is_taken_up_by_its_retry_not_planned_again() {
    use aws_sdk_dynamodb::types::AttributeValue as V;
    let old = "CoderHelm stopped this run: 4 continuation(s) in a row finished no further \
               planned task (4 task(s) done at best), and no pull request was opened because no \
               branch held the work (CoderHelm's servers refused the request (HTTP 404) without \
               saying why. (broker_refused)). Its plan is kept: a comment on the ticket or Retry \
               goes on from it.";
    // Its words alone started every Retry over.
    assert!(!common::run_status::retry_resumes("review", old));
    assert!(common::run_status::retry_resumes_stop(
        "review",
        common::run_ending::GUARD_STOP,
        old
    ));
    let s = |v: &str| V::S(v.to_string());
    let item = std::collections::HashMap::from([
        ("team_id".to_string(), s(TEAM)),
        ("run_id".to_string(), s(RUN)),
        ("status".to_string(), s("failed")),
        ("ticket_id".to_string(), s("GH-41")),
        ("ticket_source".to_string(), s("github")),
        ("repo".to_string(), s("acme/site")),
        ("current_pass".to_string(), s("review")),
        ("error_message".to_string(), s(old)),
        (
            rr::FIELD_ERROR_KIND.to_string(),
            s(common::run_ending::GUARD_STOP),
        ),
        ("installation_id".to_string(), V::N("4242".into())),
    ]);
    let woken = crate::passes::run_wake::retry_ticket(&item).expect("a message");
    assert_eq!(woken.resume_from.as_deref(), Some(RUN));
    // The new run's first step: the earlier run worked in this repository,
    // so its plan is loaded and its branch kept, and nothing plans again.
    assert_eq!(
        crate::passes::repo_pick::retry_start("acme/site", "acme/site", None),
        crate::passes::repo_pick::RetryStart::TakeUp
    );
    let src = include_str!("../mod.rs");
    let taken = src
        .find("let taken = load_run_plan(state, msg, prev).await;")
        .expect("the earlier run's plan is loaded");
    let own = src[taken..]
        .find("own_plan = taken;")
        .expect("the earlier run's plan becomes this run's");
    assert!(src[taken..taken + own].contains("Retry: taking up the earlier run's plan"));
    assert!(src.contains("let retry_keeps_branch = retried_from.is_some() && resumed_plan;"));
    // Every place that starts a run from an ended one reads the stop's
    // kind, never the guard's words.
    for (file, text) in [
        ("run_wake.rs", include_str!("../run_wake.rs")),
        (
            "gateway api.rs",
            include_str!("../../../../gateway/src/routes/api.rs"),
        ),
        (
            "gateway run_wake.rs",
            include_str!("../../../../gateway/src/routes/run_wake.rs"),
        ),
    ] {
        assert!(text.contains("retry_resumes_stop("), "{file}");
        assert!(!text.contains("run_status::retry_resumes("), "{file}");
    }
}

/// The pipeline calls each decision where the case ran it.
#[test]
fn the_pipeline_takes_these_decisions_at_these_places() {
    let src = include_str!("../mod.rs");
    // A parked run looks before any step starts.
    let ticket = &src[src
        .find("\npub async fn orchestrate_ticket(")
        .expect("orchestrate_ticket")..];
    let look = ticket
        .find("if msg.github_wait.looks > 0 {")
        .expect("the look");
    let start = ticket
        .find("resume_run_to_running(state, &msg.team_id, &run_id)")
        .expect("the step's start");
    assert!(look < start);
    let looked = &ticket[look..start];
    assert!(looked.contains("recover::unreachable_now(state, msg.installation_id)"));
    assert!(looked.contains("park_unreachable(state, &msg, &run_id, &outage.message)"));
    // Reachable again, a run its guard stopped takes the stop's ending (its
    // pull request) before any pass: the guard refuses the pass itself.
    let ended = looked
        .find("run_guard::end_if_stopped(")
        .expect("the stop's ending on a look");
    assert!(looked[..ended].contains("None => {"));
    assert!(src.contains("AND attribute_not_exists(guard_open) AND"));
    // The error arm: recovery first, then the unreachable service, and only
    // then an ending.
    let arm = &src[src.find("Ok(Err(e)) => {").expect("the error arm")..];
    let recovery = arm.find("recover::after_error(").unwrap();
    let unreachable = arm.find("match recover::unreachable(").unwrap();
    let person = arm.find("recover::stop_for_person(").unwrap();
    let failed = arm
        .find("fail_run(state, &msg, &run_id, &sanitized")
        .unwrap();
    assert!(recovery < unreachable && unreachable < person && unreachable < failed);
    assert!(arm[unreachable..person]
        .contains("if !continued && !salvaged && !guard_ended && !waited_out {"));
    // The park is a look, never a step: no guard, no ceiling.
    let park = fn_src(src, "\npub(crate) async fn park_unreachable(");
    assert!(park.contains("common::github_wait::look(&msg.github_wait, &current, retry_in, now)"));
    assert!(park.contains("let next = look_message(msg, run_id, wait);"));
    assert!(park.contains("recover::keep_resume_message(state, msg, run_id)"));
    assert!(!park.contains("run_guard::on_continuation("));
    assert!(!park.contains("steps::next_message("));
    // Recovery's retry: its own kind of step, never before the hold ends,
    // and an outage that outlasts its tries is no person's step.
    let recover = include_str!("../recover.rs");
    let after = fn_src(recover, "\npub async fn after_error(");
    assert!(after.contains("super::run_guard::NextStep::Retry,"));
    assert!(after.contains("not_before_secs: retry_not_before(hold.as_ref(), clock.timestamp()),"));
    assert!(after.contains("unreachable: hold.as_ref().is_some_and(|h| h.parks()),"));
    let cont = fn_src(src, "\nasync fn try_auto_continue(");
    assert!(cont.contains("run_guard::on_continuation(state, &msg.team_id, run_id, &scope, step)"));
}

/// What the retry waits for, and what the guard counts.
#[test]
fn a_retry_waits_for_the_broker_and_the_guard_never_counts_it() {
    let now = T0;
    let held = CallError {
        retry_at: Some(now + 300),
        ..client::answer_error(503, &serde_json::Value::Null)
    };
    // Until the broker is asked again and a moment more; never more than
    // one SQS delay; nothing when nothing is held.
    assert_eq!(recover::retry_not_before(Some(&held), now), 305);
    assert_eq!(recover::retry_not_before(Some(&held), now + 300), 0);
    assert_eq!(recover::retry_not_before(None, now), 0);
    let long = CallError {
        retry_at: Some(now + 3_600),
        ..held.clone()
    };
    assert_eq!(recover::retry_not_before(Some(&long), now), 900);
    // The error keeps its type through a pass that returns it as it is.
    let boxed: BoxError = Box::new(held.clone());
    assert_eq!(recover::broker_error(&*boxed), Some(&held));
    assert!(recover::unreachable(&*boxed, 9_200_004, now).is_some());
    // A refusal the broker gave with its reason is no outage.
    let refusal: BoxError = Box::new(CallError {
        retry_at: Some(now + 300),
        ..client::answer_error(
            403,
            &serde_json::json!({"code": "broker_not_linked", "error": "Not linked."}),
        )
    });
    assert!(recover::unreachable(&*refusal, 9_200_004, now).is_none());

    // After the work, three retries in a row: no stale step, no stop.
    let mut g = GuardState::default();
    g.apply(&run_guard::Progress::WorkDone);
    g.on_next_step(
        NextStep::Work,
        0.0,
        &Target {
            owed: false,
            unrun: 0,
            open: vec!["a gap".into()],
        },
    );
    let before = g.clone();
    for _ in 0..3 {
        g.on_next_step(NextStep::Retry, 0.25, &Target::default());
    }
    assert_eq!((g.stale, g.after_work), (before.stale, before.after_work));
    assert_eq!(g.trip(), None);
    assert!(g.spend_usd > before.spend_usd, "what a retry spent counts");
    // The same three as work would have stopped it.
    let mut counted = before.clone();
    for _ in 0..3 {
        counted.on_next_step(
            NextStep::Work,
            0.0,
            &Target {
                owed: false,
                unrun: 0,
                open: vec!["a gap".into()],
            },
        );
    }
    assert_eq!(counted.trip(), Some(run_guard::Trip::Converged));
    // An owed step is still never counted.
    let mut owed = before.clone();
    owed.on_next_step(NextStep::Owed, 0.0, &Target::default());
    assert_eq!(
        (owed.stale, owed.after_work),
        (before.stale, before.after_work)
    );
}

/// Relay billing (task 3): an install whose CoderHelm relay isn't paid gets
/// 402 `relay_unpaid` from the broker. That is "held": the run parks at its
/// step like an outage (never ended, never a person's step while it waits)
/// and the broker is asked again at the refusal's pace.
#[test]
fn an_unpaid_relay_parks_the_run_like_an_outage() {
    let now = T0;
    let held = CallError {
        retry_at: Some(now + 300),
        ..client::answer_error(
            402,
            &serde_json::json!({"code": "relay_unpaid", "error": "paused"}),
        )
    };
    assert!(held.is_held() && !held.is_outage());
    let boxed: BoxError = Box::new(held.clone());
    assert_eq!(
        recover::unreachable(&*boxed, 9_200_004, now).map(|e| e.code),
        Some("relay_unpaid".to_string())
    );
    assert_eq!(recover::retry_not_before(Some(&held), now), 305);
    // Refusal pace: 5 minutes first, up to an hour.
    assert_eq!(client::retry_after_secs(&held, 1), 300);
    assert_eq!(client::retry_after_secs(&held, 8), 3600);
    // The run page's line says why it waits.
    let line = crate::passes::run_guard::unreachable_line(&held.message, 0);
    assert!(line.contains("relay isn't paid"), "{line}");
}
