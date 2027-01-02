//! The UI proof of an Expo app's pull request on a hosted simulator
//! (`common::ui_proof::expo` has the rules), on the same check, block and
//! run page as the web's (`passes::ui_proof`).
//!
//! - [`queue_due`]: the pull request watch finds a head with no proof yet
//!   and queues one, so the minutes it takes are never the sweep's. A label
//!   being added queues one at once (the gateway's webhook).
//! - [`run`]: reads the pull request, waits for its other checks (one of them
//!   publishes the update the proof opens), claims the head, has the model
//!   write the steps and runs CoderHelm's driver in the sandbox. A head is
//!   proved once; adding the label again proves it again. Where a merge
//!   waits for the proof, an hour of waiting is followed by one early try
//!   ([`claim_early`]), and the head's check keeps holding. One proof runs at a
//!   time on a pull request ([`claim`]), and a head whose update isn't
//!   published yet is tried again ([`missing_again`]).
//! - A pull request a person opened has no run: its label or a push to it
//!   queues the proof, the check carries the frames and one comment says how
//!   it went ([`tell_person`]).

use std::collections::HashMap;

use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::AttributeValue;
use common::e2e_proof::Criterion;
use common::messages::{ExpoProofMessage, WorkerMessage};
use common::ui_proof::driver as drv;
use common::ui_proof::expo::{self, ExpoProof, Secrets};
use common::ui_proof::scenario::Written;
use common::ui_proof::{self as ui, How, Side, State};
use tracing::{info, warn};

use super::attr_s;
use super::pr_watch::{self, Candidate};
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The driver run in the sandbox, beside the web's (its redaction).
pub const DRIVER: &str = include_str!("../../ui_proof/expo.mjs");
/// The diff given to the scenario writer, in characters at most.
const MAX_DIFF: usize = 24_000;
/// How long an ask waits for the head's checks, and how many times.
const WAIT_SECS: i32 = 5 * 60;
const MAX_WAITS: u32 = 12;
/// How many more times a head is tried when its update isn't there yet.
const MAX_MISSES: u32 = 3;
/// What the sandbox keeps, after the driver, to send its files back.
const UPLOAD_SECS: u64 = 20;
/// How long a person's pull request keeps which head was proved.
const CLAIM_DAYS: i64 = 90;
/// The comment kept on a person's pull request.
const SLOT: &str = "ui-proof";
/// The proof's share of the worker's 15 minutes.
const DEADLINE_SECS: u64 = 14 * 60;

async fn record(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
) -> Result<Option<(ExpoProof, HashMap<String, AttributeValue>)>, String> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&expo::sk(repo)))
        .send()
        .await
        .map_err(|e| {
            warn!(repo, error = %e, "Could not read the simulator proof's settings");
            e.to_string()
        })?
        .item;
    Ok(item.and_then(|i| Some((ExpoProof::from_item(&i)?, i))))
}

/// Whether the repository's proofs run on a simulator; an error when that
/// couldn't be read.
pub(crate) async fn connected(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
) -> Result<bool, String> {
    Ok(record(state, team_id, repo)
        .await?
        .is_some_and(|(e, _)| e.when != expo::When::Off))
}

async fn secrets(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
    item: &HashMap<String, AttributeValue>,
) -> Result<Secrets, String> {
    let sealed = item
        .get(expo::SECRET_ATTR)
        .and_then(|v| v.as_s().ok())
        .ok_or("no Expo access token is saved for the repository")?;
    let kms = common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: &state.config.secrets_key_id,
    };
    expo::open(&kms, team_id, repo, sealed).await.map_err(|e| {
        warn!(repo, error = %e, "Could not open the simulator proof's secrets");
        "the saved Expo access token couldn't be opened".to_string()
    })
}

/// Queues the proof of `head` for a repository whose proofs run on a
/// simulator when none of this head is kept (`stored`).
pub(crate) async fn queue_due(state: &WorkerState, c: &Candidate, stored: &str, head: &str) {
    if head.is_empty() || State::from_json(stored).is_some_and(|s| s.settled_on_simulator(head)) {
        return;
    }
    let msg = ExpoProofMessage {
        team_id: c.team_id.clone(),
        run_id: c.run_id.clone(),
        asked: false,
        waited: 0,
        missed: 0,
        person: None,
    };
    send(state, msg, 0).await;
}

async fn send(state: &WorkerState, msg: ExpoProofMessage, delay: i32) {
    let run_id = msg.run_id.clone();
    let Ok(body) = serde_json::to_string(&WorkerMessage::ExpoProof(msg)) else {
        return;
    };
    if let Err(e) = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay)
        .send()
        .await
    {
        warn!(run_id = %run_id, error = %e, "Could not queue the simulator proof");
    }
}

/// The ask to send again when the head's checks are still running: a
/// person's, or one of a pull request the watch doesn't follow; an hour at
/// most.
fn wait_again(msg: &ExpoProofMessage) -> Option<ExpoProofMessage> {
    ((msg.asked || msg.person.is_some()) && msg.waited < MAX_WAITS).then(|| ExpoProofMessage {
        waited: msg.waited + 1,
        ..msg.clone()
    })
}

/// The ask to send again when another proof of the pull request is running.
/// It is no longer an ask to prove the same head twice: once that proof
/// ends, only a head pushed since is left to prove.
fn after_running(msg: &ExpoProofMessage) -> Option<ExpoProofMessage> {
    wait_again(msg).map(|m| ExpoProofMessage { asked: false, ..m })
}

/// The ask to send again when the head's update wasn't published yet.
fn missing_again(msg: &ExpoProofMessage) -> Option<ExpoProofMessage> {
    (msg.missed < MAX_MISSES).then(|| ExpoProofMessage {
        missed: msg.missed + 1,
        ..msg.clone()
    })
}

/// What a claim answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Claim {
    /// This proof runs, its lease held until then.
    Taken(i64),
    /// Another proof of the pull request is running.
    Running,
    /// The head has its proof.
    Proved,
}

/// The claim's value for a head whose update wasn't published.
fn missing_mark(head: &str) -> String {
    format!("{head}@missing")
}

/// The claim's value for a head tried while its other checks still ran.
fn early_mark(head: &str) -> String {
    format!("{head}@early")
}

/// What a claim writes, the value it compares the one kept with (`:c`), and
/// how. A lease that ran out is a proof that was cut off, so its head is
/// free whatever is kept. So is a head tried before whose run still keeps no
/// settled proof of it (`open`): the change couldn't be read then, or the
/// proof is required since. Not while it waits for its update, which has its
/// own tries.
fn claim_rule(
    msg: &ExpoProofMessage,
    head: &str,
    minute: i64,
    open: Option<&str>,
) -> (String, String, String) {
    let (value, compared, free) = if msg.missed > 0 {
        // Only while the head still waits for its update: a proof asked for
        // since may have found it.
        (head.to_string(), missing_mark(head), "#f = :c")
    } else if msg.asked {
        // One ask a minute: a label's event delivered twice is one ask.
        let v = format!("{head}@{minute}");
        (v.clone(), v, "(attribute_not_exists(#f) OR #f <> :c)")
    } else {
        (
            head.to_string(),
            head.to_string(),
            "(attribute_not_exists(#f) OR NOT begins_with(#f, :c) OR #f = :early)",
        )
    };
    let free = match open {
        Some(open) if msg.missed == 0 && !msg.asked => {
            format!("({free} OR (#f <> :missing AND {open}))")
        }
        _ => free.to_string(),
    };
    let cond = format!("(attribute_not_exists(#l) AND {free}) OR #l < :now");
    (value, compared, cond)
}

/// What a claim compares to take a head again that its run keeps no settled
/// proof of: the run's proof is still the one read, so a proof made since
/// isn't made twice. `None` for a settled head, and for a person's pull
/// request, which has no run that keeps one.
fn still_open(c: &Candidate, head: &str) -> Option<&'static str> {
    if c.run_id.is_empty()
        || State::from_json(&c.ui_proof).is_some_and(|s| s.settled_on_simulator(head))
    {
        return None;
    }
    Some(if c.ui_proof.is_empty() {
        "attribute_not_exists(#u)"
    } else {
        "#u = :u"
    })
}

/// An update of the record that keeps the pull request's claim: the run's,
/// or one of its own for a person's.
fn claim_record(
    state: &WorkerState,
    c: &Candidate,
) -> aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder {
    let update = state.dynamo.update_item();
    if c.run_id.is_empty() {
        update
            .table_name(&state.config.settings_table_name)
            .key("pk", attr_s(&c.team_id))
            .key(
                "sk",
                attr_s(&expo::person_sk(&format!("{}/{}", c.owner, c.repo), c.pr)),
            )
    } else {
        update
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(&c.team_id))
            .key("run_id", attr_s(&c.run_id))
    }
}

/// Claims `head` for one proof, one at a time on a pull request, so two
/// messages never have two simulators running.
async fn claim(state: &WorkerState, c: &Candidate, head: &str, msg: &ExpoProofMessage) -> Claim {
    let now = chrono::Utc::now().timestamp();
    let (value, compared, cond) = claim_rule(msg, head, now / 60, still_open(c, head));
    let mut update = claim_record(state, c);
    // Given only where the rule reads them: one nothing reads is refused.
    if cond.contains("#u") {
        update = update.expression_attribute_names("#u", ui::FIELD);
    }
    for (name, v) in [
        (":early", early_mark(head)),
        (":missing", missing_mark(head)),
        (":u", c.ui_proof.clone()),
    ] {
        if cond.contains(name) {
            update = update.expression_attribute_values(name, attr_s(&v));
        }
    }
    write_claim(c, update, (value, compared, cond), now).await
}

/// Claims `head` for the one try made before its checks are done: none was
/// made on it, and nothing runs on the pull request.
async fn claim_early(state: &WorkerState, c: &Candidate, head: &str) -> Claim {
    let now = chrono::Utc::now().timestamp();
    let cond = "(attribute_not_exists(#l) OR #l < :now) AND (attribute_not_exists(#f) OR NOT begins_with(#f, :c))";
    let rule = (early_mark(head), head.to_string(), cond.to_string());
    write_claim(c, claim_record(state, c), rule, now).await
}

async fn write_claim(
    c: &Candidate,
    update: aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder,
    (value, compared, cond): (String, String, String),
    now: i64,
) -> Claim {
    let until = now + expo::LEASE_SECS;
    let n = |v: i64| AttributeValue::N(v.to_string());
    let mut update = update
        .condition_expression(cond)
        .expression_attribute_names("#f", expo::CLAIM_FIELD)
        .expression_attribute_names("#l", expo::LEASE_FIELD)
        .expression_attribute_values(":v", attr_s(&value))
        .expression_attribute_values(":c", attr_s(&compared))
        .expression_attribute_values(":l", n(until))
        .expression_attribute_values(":now", n(now));
    update = if c.run_id.is_empty() {
        update
            .update_expression("SET #f = :v, #l = :l, #t = :t")
            .expression_attribute_names("#t", "ttl")
            .expression_attribute_values(":t", n(now + CLAIM_DAYS * 86_400))
    } else {
        update.update_expression("SET #f = :v, #l = :l")
    };
    let sent = update
        .return_values_on_condition_check_failure(
            aws_sdk_dynamodb::types::ReturnValuesOnConditionCheckFailure::AllOld,
        )
        .send()
        .await;
    let Err(e) = sent else {
        return Claim::Taken(until);
    };
    match e.as_service_error() {
        Some(UpdateItemError::ConditionalCheckFailedException(kept))
            if kept
                .item()
                .is_some_and(|i| i.contains_key(expo::LEASE_FIELD)) =>
        {
            Claim::Running
        }
        Some(UpdateItemError::ConditionalCheckFailedException(_)) => Claim::Proved,
        _ => {
            warn!(run_id = %c.run_id, pr = c.pr, error = %e, "Simulator proof: could not claim the head");
            Claim::Proved
        }
    }
}

/// Ends the lease taken until `until`; `mark` is the claim's value kept for
/// a head that still waits for its update.
async fn release(state: &WorkerState, c: &Candidate, until: i64, mark: Option<String>) {
    let mut update = claim_record(state, c)
        .condition_expression("#l = :mine")
        .expression_attribute_names("#l", expo::LEASE_FIELD)
        .expression_attribute_values(":mine", AttributeValue::N(until.to_string()));
    update = if let Some(mark) = mark {
        update
            .update_expression("SET #f = :m REMOVE #l")
            .expression_attribute_names("#f", expo::CLAIM_FIELD)
            .expression_attribute_values(":m", attr_s(&mark))
    } else {
        update.update_expression("REMOVE #l")
    };
    if let Err(e) = update.send().await {
        warn!(run_id = %c.run_id, pr = c.pr, error = %e, "Simulator proof: could not end the lease");
    }
}

/// A person's pull request as the passes read a run's: the same record with
/// no run in it.
fn person_candidate(team_id: &str, p: &common::messages::PersonPr) -> Option<Candidate> {
    let (owner, repo) = p.repo.split_once('/')?;
    (p.pr > 0 && p.installation_id > 0 && !team_id.is_empty()).then(|| Candidate {
        team_id: team_id.to_string(),
        owner: owner.to_string(),
        repo: repo.to_string(),
        pr: p.pr,
        installation_id: p.installation_id,
        ..Default::default()
    })
}

async fn candidate(state: &WorkerState, msg: &ExpoProofMessage) -> Option<Candidate> {
    if let Some(p) = &msg.person {
        return person_candidate(&msg.team_id, p);
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    pr_watch::candidate_of(&item)
}

/// Proves the run's pull request on a simulator, when it is due.
pub async fn run(state: &WorkerState, msg: &ExpoProofMessage) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(DEADLINE_SECS);
    let Some(c) = candidate(state, msg).await else {
        return;
    };
    let repo = format!("{}/{}", c.owner, c.repo);
    let Ok(Some((e, item))) = record(state, &c.team_id, &repo).await else {
        return;
    };
    let Some(github) = pr_watch::client(state, c.installation_id) else {
        return;
    };
    let Ok(pr) = github.get_pull_request(&c.owner, &c.repo, c.pr).await else {
        return;
    };
    let head = pr["head"]["sha"].as_str().unwrap_or("").to_string();
    if head.is_empty() || pr["state"].as_str() != Some("open") {
        return;
    }
    let proved = State::from_json(&c.ui_proof).is_some_and(|s| s.settled_on_simulator(&head));
    if proved && !msg.asked && msg.missed == 0 {
        return;
    }
    // A push since has a message of its own.
    if msg.person.as_ref().is_some_and(|p| p.head != head) {
        return;
    }
    let labels: Vec<String> = pr["labels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| l["name"].as_str().map(str::to_string))
        .collect();
    let mut st = State {
        head: head.clone(),
        base_ref: pr["base"]["ref"].as_str().unwrap_or("main").to_string(),
        at: chrono::Utc::now().to_rfc3339(),
        reader: ui::READER,
        app: true,
        ..Default::default()
    };
    // Not read is not "no": the watch asks again.
    let Ok(access) = super::preview::load_setting(state, &c.team_id, &repo).await else {
        return;
    };
    st.required = e.when != expo::When::Off && access.is_some_and(|a| a.ui_proof_required);
    let kept = State::from_json(&c.ui_proof);
    let url = if msg.person.is_some() {
        String::new()
    } else {
        super::ui_proof::run_url(state, &c.run_id)
    };
    let run = super::preview::Pr {
        team_id: &c.team_id,
        run_id: &c.run_id,
        owner: &c.owner,
        repo: &c.repo,
        number: c.pr,
    };
    let go = if msg.person.is_some() {
        let Some(go) = e.wants_from_person(&labels) else {
            return;
        };
        if pr["head"]["repo"]["full_name"] != pr["base"]["repo"]["full_name"] {
            st.why = "it comes from a fork, and the test account is only used on the \
                      repository's own branches"
                .into();
            hold_person(&github, &c, &mut st).await;
            return;
        }
        go
    } else {
        match e.wants(&labels) {
            Ok(go) => go,
            Err(why) => {
                // Said on the run page and settled: a label added later asks
                // again. Where the proof is required, its check says so too.
                st.why = why;
                if st.required {
                    // A change with no screen needs no label.
                    match change(state, &github, &c, &st).await {
                        Ok((_, reach)) if !reach.any() => st.why = reach.line(),
                        Ok(_) => st.screen = true,
                        Err(_) => return,
                    }
                }
                let made =
                    super::ui_proof::end(state, &github, &run, &c.ui_head, kept.as_ref(), st).await;
                if made.fresh {
                    super::ui_proof::say_kept(state, &github, &run, &head).await;
                }
                return;
            }
        }
    };
    let checks = github
        .list_check_runs_for_ref(&c.owner, &c.repo, &head)
        .await
        .ok()
        .and_then(|v| v["check_runs"].as_array().cloned());
    let wait = ui::Wait::from_json(&c.ui_wait).filter(|w| w.head == head);
    let done = checks.as_deref().is_some_and(expo::checks_done);
    // An hour went by and a merge waits for the proof: it is tried once with
    // what there is, whatever the checks still do.
    let stands = kept.as_ref().is_some_and(|k| k.finished(&head));
    let early = !done
        && checks.is_some()
        && msg.person.is_none()
        && st.required
        && !stands
        && wait
            .as_ref()
            .is_some_and(|w| w.past(chrono::Utc::now().timestamp()));
    let claimed = if early {
        Some(claim_early(state, &c, &head).await)
    } else {
        None
    };
    if !done && !matches!(claimed, Some(Claim::Taken(_) | Claim::Running)) {
        info!(run_id = %c.run_id, pr = c.pr, "Simulator proof: the head's checks are still running");
        if let Some(again) = wait_again(msg) {
            send(state, again, WAIT_SECS).await;
        } else if msg.person.is_some() {
            st.why = "it had no finished checks after an hour, and one of them publishes the \
                      update; add the label again once they finish"
                .into();
            hold_person(&github, &c, &mut st).await;
        }
        if let (None, Some(runs)) = (&msg.person, &checks) {
            super::ui_proof::hold(
                state,
                &github,
                &run,
                &c.ui_head,
                (kept.as_ref(), wait.as_ref()),
                (&head, &expo::waits(runs)),
                st.required,
            )
            .await;
        }
        return;
    }
    let claimed = match claimed {
        Some(c) => c,
        None => claim(state, &c, &head, msg).await,
    };
    let until = match claimed {
        Claim::Taken(until) => until,
        Claim::Running => {
            info!(run_id = %c.run_id, pr = c.pr, "Simulator proof: another one is running");
            if let Some(again) = after_running(msg) {
                send(state, again, WAIT_SECS).await;
            }
            return;
        }
        Claim::Proved => return,
    };
    super::ui_proof::say_it_starts(&github, &run, kept.as_ref(), &st, &url).await;
    let s = |v: &serde_json::Value| v.as_str().unwrap_or("").to_string();
    let (merge, head_ref) = (s(&pr["merge_commit_sha"]), s(&pr["head"]["ref"]));
    let base_ref = st.base_ref.clone();
    let pull = expo::Pull {
        number: c.pr,
        head: &head,
        merge: &merge,
        head_ref: &head_ref,
        base_ref: &base_ref,
    };
    if msg.person.is_some() {
        let criteria = person_criteria(state, &c.team_id, &pr).await;
        let went = prove(
            &go, state, &github, &c, &e, &item, criteria, &mut st, deadline, pull,
        )
        .await;
        let missing = went != Went::Settled;
        if missing && try_again(state, &c, &head, until, msg).await {
            return;
        }
        let check = super::ui_proof::check(&github, &c.owner, &c.repo, &st, "").await;
        tell_person(&github, &c, &st, check).await;
        release(state, &c, until, missing.then(|| missing_mark(&head))).await;
        return;
    }
    let criteria = super::e2e_proof::criteria_of(state, &c.team_id, &c.run_id).await;
    let went = prove(
        &go, state, &github, &c, &e, &item, criteria, &mut st, deadline, pull,
    )
    .await;
    if went == Went::Unread {
        // Nothing is settled on it: the watch asks again.
        release(state, &c, until, None).await;
        return;
    }
    let missing = went == Went::Missing;
    if missing && early {
        // It holds on with its reason, and is made once the checks are done.
        let waits = checks.as_deref().map(expo::waits).unwrap_or_default();
        // Said again: the check says since that it starts.
        let wait = wait.map(|w| ui::Wait {
            waits: ui::Waits::default(),
            ..w
        });
        super::ui_proof::hold(
            state,
            &github,
            &run,
            &c.ui_head,
            (kept.as_ref(), wait.as_ref()),
            (&head, &waits),
            st.required,
        )
        .await;
        release(state, &c, until, None).await;
        return;
    }
    if missing && try_again(state, &c, &head, until, msg).await {
        return;
    }
    // It took minutes: what follows is decided under the setting as it is now.
    let st = under_the_setting(state, &c.team_id, &repo, st).await;
    let made = super::ui_proof::end(state, &github, &run, &c.ui_head, kept.as_ref(), st).await;
    if let (Some(st), true) = (made.st, made.fresh) {
        report(state, &github, &c, &st).await;
    }
    release(state, &c, until, missing.then(|| missing_mark(&head))).await;
}

/// Reads the repository's setting again and puts `st` under it, as the web's
/// is (`ui_proof::as_set_now`). Not read, it is taken as it was.
async fn under_the_setting(state: &WorkerState, team_id: &str, repo: &str, st: State) -> State {
    let (Ok(now), Ok(access)) = (
        record(state, team_id, repo).await,
        super::preview::load_setting(state, team_id, repo).await,
    ) else {
        return st;
    };
    if !now.is_some_and(|(e, _)| e.when != expo::When::Off) {
        return super::ui_proof::turned_off(st);
    }
    State {
        required: access.is_some_and(|a| a.ui_proof_required),
        ..st
    }
}

/// Says why nothing runs on a person's pull request, and holds it there
/// where the proof is required.
async fn hold_person(github: &GitHubClient, c: &Candidate, st: &mut State) {
    st.screen = st.required;
    let check = if st.required {
        super::ui_proof::check(github, &c.owner, &c.repo, st, "").await
    } else {
        None
    };
    tell_person(github, c, st, check).await;
}

/// Leaves a head whose update isn't published for another try, and whether
/// one is left. Nothing is said until the last.
async fn try_again(
    state: &WorkerState,
    c: &Candidate,
    head: &str,
    until: i64,
    msg: &ExpoProofMessage,
) -> bool {
    let Some(again) = missing_again(msg) else {
        return false;
    };
    info!(run_id = %c.run_id, pr = c.pr, missed = again.missed, "Simulator proof: the head's update isn't published yet");
    release(state, c, until, Some(missing_mark(head))).await;
    send(state, again, WAIT_SECS).await;
    true
}

/// What a person's pull request is to show, its ticket read only when the
/// description lists nothing.
async fn person_criteria(
    state: &WorkerState,
    team_id: &str,
    pr: &serde_json::Value,
) -> Vec<Criterion> {
    let s = |v: &serde_json::Value| v.as_str().unwrap_or("").to_string();
    let (title, body, branch) = (s(&pr["title"]), s(&pr["body"]), s(&pr["head"]["ref"]));
    if !expo::person_criteria("", &body, None).is_empty() {
        return expo::person_criteria(&title, &body, None);
    }
    let keys = super::release_notes::jira_keys(&[&title, &branch, &body]);
    let ticket = match keys.first() {
        Some(k) => super::release_notes::jira_ticket(state, team_id, k).await,
        None => None,
    };
    expo::person_criteria(
        &title,
        &body,
        ticket.as_ref().map(|(s, d)| (s.as_str(), d.as_str())),
    )
}

/// Says on a person's pull request how the proof went, in the one comment
/// kept there.
async fn tell_person(github: &GitHubClient, c: &Candidate, st: &State, check: Option<u64>) {
    let url = check
        // Never the check's own address: its id has 12 digits, which
        // `outbound_text` takes out of a comment, link and all.
        .map(|_| {
            format!(
                "https://github.com/{}/{}/pull/{}/checks",
                c.owner, c.repo, c.pr
            )
        })
        .unwrap_or_default();
    let said =
        super::conversation::edit_own(github, &c.owner, &c.repo, c.pr, SLOT, &expo::note(st, &url))
            .await;
    if let Err(e) = said {
        warn!(pr = c.pr, error = %e, "Simulator proof: could not say how it went");
    }
}

/// Puts the proof on the pull request, and hands what fails on it back to
/// the coder, as the web's.
async fn report(state: &WorkerState, github: &GitHubClient, c: &Candidate, st: &State) {
    super::description::rebuild_run(
        state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
    )
    .await;
    let run = super::preview::Pr {
        team_id: &c.team_id,
        run_id: &c.run_id,
        owner: &c.owner,
        repo: &c.repo,
        number: c.pr,
    };
    super::ui_proof::say_kept(state, github, &run, &st.head).await;
    let follows = ui::Decision::of(st);
    let items = follows.coder();
    if !items.is_empty() {
        super::resume::queue_own_review_round(
            state, github, &c.team_id, &c.run_id, &st.head, items,
        )
        .await;
    }
}

/// Why it isn't known what a pull request touches.
enum Unread {
    /// GitHub didn't give the change, and why.
    Change(String),
    /// The app map couldn't be read, and a merge waits for the proof.
    Map,
}

/// The files the pull request changes, `(path, status, patch)` each, and the
/// screens they reach.
async fn change(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    st: &State,
) -> Result<(Vec<(String, String, String)>, ui::screens::Reach), Unread> {
    let changed = github
        .compare_files_with_patches(&c.owner, &c.repo, &st.base_ref, &st.head)
        .await
        .map_err(|e| {
            warn!(run_id = %c.run_id, pr = c.pr, error = %e, "Simulator proof: the change couldn't be read");
            Unread::Change(e.to_string())
        })?;
    let map = common::app_map::read_graph(&state.s3, &state.config.bucket_name, &c.team_id).await;
    let graph = match map {
        Ok(g) => g.map(|(g, _)| g),
        Err(e) => {
            warn!(run_id = %c.run_id, pr = c.pr, error = %e, "Simulator proof: the app map couldn't be read");
            if st.required {
                return Err(Unread::Map);
            }
            None
        }
    };
    let repo = format!("{}/{}", c.owner, c.repo);
    let reach = ui::screens::reach_of(graph.as_ref(), &repo, &changed);
    Ok((changed, reach))
}

/// How a proof went.
#[derive(Debug, PartialEq, Eq)]
enum Went {
    /// It is made, or what stopped it is in `st.why`.
    Settled,
    /// The head's update isn't published yet.
    Missing,
    /// What the change touches couldn't be read ([`Unread::Map`]).
    Unread,
}

/// Fills `st` with the proof; whatever stops it is said in `st.why`.
#[allow(clippy::too_many_arguments)]
async fn prove(
    go: &ui::Allowed,
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    e: &ExpoProof,
    item: &HashMap<String, AttributeValue>,
    criteria: Vec<Criterion>,
    st: &mut State,
    deadline: std::time::Instant,
    pull: expo::Pull<'_>,
) -> Went {
    let repo = format!("{}/{}", c.owner, c.repo);
    let head = st.head.clone();
    let (changed, reach) = match change(state, github, c, st).await {
        Ok(f) => f,
        Err(Unread::Map) => {
            st.screen = true;
            st.why = "the app map couldn't be read, so it isn't known which screens the change \
                      touches"
                .into();
            return Went::Unread;
        }
        Err(Unread::Change(e)) => {
            st.screen = true;
            st.why = format!(
                "the change couldn't be read from GitHub ({})",
                common::truncate_str(&e, 120)
            );
            return Went::Settled;
        }
    };
    if !reach.any() {
        st.why = reach.line();
        return Went::Settled;
    }
    st.screen = true;
    if criteria.is_empty() {
        st.why = "the ticket and the plan name no criterion a person sees to show".into();
        return Went::Settled;
    }
    let secrets = match secrets(state, &c.team_id, &repo, item).await {
        Ok(s) => s,
        Err(why) => {
            st.why = why;
            return Went::Settled;
        }
    };
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        st.why = "this install has no sandbox to run the driver in".into();
        return Went::Settled;
    }
    // The steps, written by the model.
    let design = if c.run_id.is_empty() {
        String::new()
    } else {
        super::e2e_proof::design_of(state, &c.team_id, &c.run_id, &c.owner, &c.repo).await
    };
    let map = common::e2e_proof::parse_map(&design);
    let diff: String = changed
        .iter()
        .filter(|(p, _, _)| reach.visible.contains(p) || reach.screens.iter().any(|t| &t.by == p))
        .map(|(p, _, patch)| format!("--- {p}\n{patch}\n"))
        .collect();
    let prompt = expo::prompt(&criteria, &map, common::truncate_str(&diff, MAX_DIFF), e);
    let mut usage = crate::models::TokenUsage::default();
    let answer = super::ui_proof::write_scenarios(
        go,
        state,
        &c.team_id,
        expo::SYSTEM,
        &prompt,
        true,
        &mut usage,
    )
    .await;
    st.tokens = usage.total_tokens();
    let answer = match answer {
        Ok(v) => v,
        Err(why) => {
            st.why = why;
            return Went::Settled;
        }
    };
    let (written, cuts) = expo::read(&answer, &criteria);
    st.cut.extend(cuts);
    let mut scenarios = Vec::new();
    let mut none: Vec<(String, String, String)> = Vec::new();
    for (w, criterion) in written.into_iter().zip(criteria.iter()) {
        match w {
            Written::Ok(s) => scenarios.push(s),
            Written::No(why) => none.push((criterion.text.clone(), String::new(), why)),
        }
    }
    let mut code = common::ui_proof::scenario::Code {
        patches: &diff,
        ..Default::default()
    };
    let touched = changed.iter().map(|(p, _, _)| p.clone()).collect();
    let looked: Vec<Written> = scenarios.iter().cloned().map(Written::Ok).collect();
    code.elsewhere = super::ui_proof::Rest::of(github, (&c.owner, &c.repo, &head), &touched)
        .search(&code, &looked)
        .await;
    common::ui_proof::scenario::ground(&mut scenarios, &code);
    st.criteria = drv::proofs(&[], &drv::Results::default(), &none);
    if scenarios.is_empty() {
        st.head_side = Side {
            how: How::None,
            why: "no criterion could be written as steps on a simulator".into(),
            ..Default::default()
        };
        return Went::Settled;
    }
    // The driver, in the sandbox.
    let cfg = expo::config(e, scenarios.clone(), &st.base_ref);
    let stops =
        crate::clients::sandbox::poll_until(crate::clients::sandbox::step_deadline(Some(deadline)));
    let left = stops
        .saturating_duration_since(std::time::Instant::now())
        .saturating_sub(std::time::Duration::from_secs(UPLOAD_SECS));
    let ends_at = chrono::Utc::now().timestamp_millis() + left.as_millis() as i64;
    let config = match expo::config_json(&cfg, e, &pull, ends_at) {
        Ok(v) => v,
        Err(why) => {
            st.why = why;
            return Went::Settled;
        }
    };
    let source = match super::skill_run::pack(&[
        ("expo.mjs".to_string(), DRIVER.to_string()),
        (
            "driver.mjs".to_string(),
            super::ui_proof::DRIVER.to_string(),
        ),
        ("config.json".to_string(), config),
    ]) {
        Ok(b) => b,
        Err(e) => {
            st.why = format!("the driver couldn't be packed ({e})");
            return Went::Settled;
        }
    };
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, &c.team_id).await)
    .with_setup(expo::setup_command(go));
    let key = format!(
        "{}-expo-proof-{}",
        if c.run_id.is_empty() {
            format!("{}-{}-pr-{}", c.owner, c.repo, c.pr)
        } else {
            c.run_id.clone()
        },
        head.get(..12).unwrap_or(&head)
    );
    let bundle = secrets.bundle();
    let out = sandbox
        .run_script(
            crate::clients::sandbox::ScriptRun {
                key: &key,
                source,
                cmd: expo::COMMAND,
                secret: Some(bundle.as_str()),
                hosts: expo::HOSTS.iter().map(|h| h.to_string()).collect(),
                max_files: crate::clients::sandbox::MAX_SCRIPT_FILES,
            },
            Some(deadline),
        )
        .await;
    let hide = |t: &str| {
        secrets
            .held()
            .iter()
            .fold(t.to_string(), |t, h| t.replace(h.as_str(), "***"))
    };
    let out = match out {
        Ok(o) if o.ran => o,
        Ok(o) => {
            st.why = format!(
                "the driver didn't run in the sandbox ({})",
                common::truncate_str(&hide(o.output.lines().last().unwrap_or("")), 160)
            );
            return Went::Settled;
        }
        Err(e) => {
            st.why = format!(
                "the sandbox couldn't run the driver ({})",
                hide(&e.to_string())
            );
            return Went::Settled;
        }
    };
    let results: serde_json::Value = out
        .files
        .iter()
        .find(|(n, _)| n.ends_with("results.json"))
        .and_then(|(_, b)| serde_json::from_str(b).ok())
        .unwrap_or_else(|| serde_json::json!({"error": "the driver wrote no results"}));
    let r = drv::read(&results, &cfg);
    if !r.error.is_empty() {
        st.why = format!("the driver stopped: {}", hide(&r.error));
    }
    st.head_side = r.head.clone();
    st.base_side = r.base.clone();
    st.cut.extend(r.cut.clone());
    st.dropped.extend(r.dropped.clone());
    st.secs = r.secs;
    st.session = r.session.clone();
    st.criteria = drv::proofs(&scenarios, &r, &none);
    let missing = results["missing"].as_bool() == Some(true);
    if missing {
        st.why = hide(&r.head.why);
    }
    keep_frames(go, github, c, st, &out.files).await;
    info!(run_id = %c.run_id, pr = c.pr, criteria = st.criteria.len(), secs = st.secs, "Simulator proof made");
    if missing {
        Went::Missing
    } else {
        Went::Settled
    }
}

/// Keeps the frames on CoderHelm's own screenshots ref and links them.
async fn keep_frames(
    _go: &ui::Allowed,
    github: &GitHubClient,
    c: &Candidate,
    st: &mut State,
    files: &[(String, String)],
) {
    let media = match super::ui_proof::unpack_media(files) {
        Ok(m) => m,
        Err(e) => {
            st.cut
                .push(format!("the frames couldn't be brought back ({e})"));
            Vec::new()
        }
    };
    let wanted = st.criteria.media(None);
    let short = st.head.get(..12).unwrap_or(&st.head).to_string();
    let dir = format!("pr-{}/{short}/ui-proof/", c.pr);
    let kept: Vec<(String, Vec<u8>)> = media
        .into_iter()
        .filter(|(p, _)| wanted.contains(p))
        .map(|(p, b)| (format!("{dir}{p}"), b))
        .collect();
    let mut linked: HashMap<String, String> = HashMap::new();
    if !kept.is_empty() {
        let title = format!("UI proof of #{} at {short}", c.pr);
        match super::preview::keep_on_ref(github, &c.owner, &c.repo, &title, &kept).await {
            Ok(commit) => {
                for (p, _) in &kept {
                    linked.insert(
                        p.trim_start_matches(&dir).to_string(),
                        super::preview::image_url(&c.owner, &c.repo, &commit, p),
                    );
                }
            }
            Err(e) => st.cut.push(format!(
                "the frames couldn't be kept on the repository ({})",
                common::truncate_str(&e.to_string(), 120)
            )),
        }
    }
    st.criteria.link(&|p| linked.get(p).cloned());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_driver_takes_steps_as_data_and_reads_its_secret_once() {
        assert!(DRIVER.contains("delete process.env.GH_TOKEN"));
        assert!(!DRIVER.contains("eval("));
        assert!(!DRIVER.contains("new Function"));
        assert!(!DRIVER.contains("shell: true"));
        // Every way out of the session's block stops it.
        let end = DRIVER.split("} finally {").nth(1).unwrap();
        assert!(end[..200].contains("await stopSession(env);"));
    }

    #[test]
    fn an_ask_waits_for_the_checks_an_hour_and_the_watch_never_does() {
        let mut m = ExpoProofMessage {
            asked: true,
            ..Default::default()
        };
        for _ in 0..MAX_WAITS {
            m = wait_again(&m).unwrap();
        }
        assert_eq!((m.asked, m.waited), (true, MAX_WAITS));
        assert_eq!(wait_again(&m), None);
        assert_eq!(wait_again(&ExpoProofMessage::default()), None);
        // A push to a person's pull request waits too: nothing else looks.
        let push = ExpoProofMessage {
            person: Some(Default::default()),
            ..Default::default()
        };
        assert!(wait_again(&push).is_some());
        assert_eq!(MAX_WAITS as i32 * WAIT_SECS, 3600);
    }

    #[test]
    fn a_label_added_again_while_a_proof_runs_never_proves_the_head_twice() {
        let label = ExpoProofMessage {
            asked: true,
            person: Some(Default::default()),
            ..Default::default()
        };
        let again = after_running(&label).unwrap();
        assert_eq!((again.asked, again.waited), (false, 1));
        // Every claim waits for the one running, unless it was cut off.
        for m in [&label, &again, &missing_again(&label).unwrap()] {
            let (_, _, cond) = claim_rule(m, "abc", 5, None);
            assert!(cond.starts_with("(attribute_not_exists(#l) AND "), "{cond}");
            assert!(cond.ends_with(") OR #l < :now"), "{cond}");
        }
        let (value, compared, cond) = claim_rule(&label, "abc", 5, None);
        assert_eq!((value.as_str(), compared.as_str()), ("abc@5", "abc@5"));
        assert!(cond.contains("#f <> :c"));
        let (_, compared, cond) = claim_rule(&again, "abc", 6, None);
        assert!(compared == "abc" && cond.contains("NOT begins_with(#f, :c)"));
        // One early try stands in no one's way once the checks are done.
        assert!(cond.contains("#f = :early") && early_mark("abc").starts_with("abc"));
        const { assert!(expo::LEASE_SECS as u64 > DEADLINE_SECS + 60) };
    }

    /// "Required" turned on after the change was read as touching no screen,
    /// or a map that couldn't be read: the watch's next message makes the
    /// proof, though the head was claimed before.
    #[test]
    fn a_head_tried_before_is_claimed_again_while_its_run_keeps_no_proof_of_it() {
        let mut c = Candidate {
            run_id: "r1".into(),
            ..Default::default()
        };
        assert_eq!(still_open(&c, "abc"), Some("attribute_not_exists(#u)"));
        let mut st = State {
            head: "abc".into(),
            reader: ui::READER,
            app: true,
            why: "no screen changed".into(),
            ..Default::default()
        };
        c.ui_proof = st.to_json();
        assert_eq!(still_open(&c, "abc"), None);
        assert_eq!(still_open(&c, "def"), Some("#u = :u"));
        // As the setting turned on leaves it.
        st.required = false;
        let now_required = st.resettled(true, 5).expect("read again");
        assert!(
            !now_required.settled_on_simulator("abc"),
            "{now_required:?}"
        );
        c.ui_proof = now_required.to_json();
        let open = still_open(&c, "abc");
        assert_eq!(open, Some("#u = :u"));
        let watch = ExpoProofMessage::default();
        let (_, _, cond) = claim_rule(&watch, "abc", 5, open);
        assert!(cond.contains("OR (#f <> :missing AND #u = :u)"), "{cond}");
        // One at a time still, and the other messages keep their own rule.
        assert!(cond.starts_with("(attribute_not_exists(#l) AND ("));
        let asked = ExpoProofMessage {
            asked: true,
            ..Default::default()
        };
        for m in [&asked, &missing_again(&watch).unwrap()] {
            assert_eq!(claim_rule(m, "abc", 5, open), claim_rule(m, "abc", 5, None));
        }
        // No run keeps a person's.
        c.run_id.clear();
        assert_eq!(still_open(&c, "abc"), None);
    }

    #[test]
    fn a_head_with_no_update_yet_is_tried_again_a_few_times() {
        let mut m = ExpoProofMessage::default();
        for _ in 0..MAX_MISSES {
            m = missing_again(&m).unwrap();
        }
        assert_eq!(missing_again(&m), None);
        // Only while it still waits: not over a proof made since, and the
        // watch never starts one beside it.
        let (value, compared, cond) = claim_rule(&m, "abc", 5, None);
        assert_eq!((value.as_str(), compared.as_str()), ("abc", "abc@missing"));
        assert!(cond.contains("#f = :c"));
        assert!(missing_mark("abc").starts_with("abc"));
    }

    #[test]
    fn a_persons_pull_request_reads_as_one_with_no_run() {
        let p = common::messages::PersonPr {
            installation_id: 5,
            repo: "acme/shop-app".into(),
            pr: 7,
            head: "abc".into(),
        };
        let c = person_candidate("team-1", &p).unwrap();
        assert_eq!((c.owner.as_str(), c.repo.as_str()), ("acme", "shop-app"));
        assert_eq!((c.pr, c.installation_id), (7, 5));
        assert!(c.run_id.is_empty() && c.ui_proof.is_empty());
    }

    #[test]
    fn the_drivers_pinned_client_is_the_one_installed() {
        let pin = DRIVER
            .split("const DEVICE_VERSION = '")
            .nth(1)
            .and_then(|r| r.split('\'').next())
            .unwrap();
        assert!(expo::PACKAGES.contains(&format!("agent-device@{pin}").as_str()));
    }
}
