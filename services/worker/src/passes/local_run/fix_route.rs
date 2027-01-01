//! Where each code round on an open pull request runs: the assignee's
//! machine or the cloud (`common::local_runs::fix_router`, then the
//! assignee rule read at the time of the round).
//!
//! Mechanical rounds (a flaky rerun, a merge code can make alone, a rebase)
//! never come here: they stay on the server. A round sent to a machine gets a brief the
//! server built (tasks from the findings and comments; people's words and
//! the scrubbed CI log as fenced data), and lands through `round::land`
//! when it comes back (`super::land`). A round the machine doesn't take
//! goes back to the cloud with the message that started it.

use common::local_runs::api::machines::{Executor, LocalState, RouteReason};
use common::local_runs::api::run::{Brief, RoundKind};
use common::local_runs::fix_router::{FixInput, Round};
use common::local_runs::follow::{self, FollowInput, Merge, Origin, Place, RunChoice, Step};
use common::local_runs::landing;
use common::local_runs::route::Decision;
use common::local_runs::store::{RunRecord, Tables, Write};
use common::local_runs::LandMessage;
use tracing::{info, warn};

use super::fix_brief::{self, FixSource};
use super::{n, s, tables};
use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, WorkerMessage};
use crate::passes::comes_back::NotKept;
use crate::WorkerState;

/// The longest CI log a brief carries.
pub(crate) const CI_LOG_MAX: usize = 15_000;

/// What the router decided for a round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Routed {
    /// The cloud runs it now, as today.
    Cloud,
    /// The person's machine takes it: the step ends.
    Local,
    /// A machine is working on this run's round now: this one waits.
    Busy,
}

/// Today, for the daily caps (UTC).
fn today() -> String {
    chrono::Utc::now().format("%Y-%m-%d").to_string()
}

async fn person_rounds_today(state: &WorkerState, team: &str, person: &str) -> u32 {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&format!("LOCAL_FIXCOUNT#{person}#{}", today())))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| {
            i.get("n")
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

async fn count_round(state: &WorkerState, team: &str, run: &str, person: &str, pr_today: u32) {
    let day = today();
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&format!("LOCAL_FIXCOUNT#{person}#{day}")))
        .update_expression("ADD n :one SET #t = :ttl")
        .expression_attribute_names("#t", "ttl")
        .expression_attribute_values(":one", n(1))
        .expression_attribute_values(":ttl", n(super::now() + 3 * 86_400))
        .send()
        .await;
    let _ = tables(state)
        .set_run(
            team,
            run,
            &[
                ("local_fix_day", s(&day)),
                ("local_fix_today", n(pr_today + 1)),
            ],
        )
        .await;
}

/// A day's count, when it is today's; 0 when the day has turned.
pub(crate) fn today_count(day: &str, today: &str, n: u32) -> u32 {
    if day == today {
        n
    } else {
        0
    }
}

/// A round that counts toward the pull request's daily cap: a fix round,
/// wherever it runs (an answer or a carry-on is the same round going on).
pub(crate) fn counts_toward_cap(kind: RoundKind) -> bool {
    matches!(
        kind,
        RoundKind::CiFix | RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::Conflict
    )
}

/// A fix round the cloud runs instead of a machine, counted on the run so
/// the daily cap follows the run across executors.
async fn count_cloud_round(
    state: &WorkerState,
    team: &str,
    run: &str,
    kind: RoundKind,
    today_n: u32,
) {
    if !counts_toward_cap(kind) {
        return;
    }
    let _ = tables(state)
        .set_run(
            team,
            run,
            &[
                ("cloud_fix_day", s(&today())),
                ("cloud_fix_today", n(today_n + 1)),
            ],
        )
        .await;
}

/// The round kind a fix round is on the wire.
pub(crate) fn kind_of(k: common::run_round::Kind, person_asked: bool) -> Option<RoundKind> {
    use common::run_round::Kind;
    match k {
        Kind::CiFix => Some(RoundKind::CiFix),
        Kind::ReviewFix => Some(RoundKind::ReviewFix),
        Kind::Feedback if person_asked => Some(RoundKind::HumanReview),
        Kind::Feedback => Some(RoundKind::CiFix),
        _ => None,
    }
}

/// A part of a fix round: its kind and its text.
type Fix = (RoundKind, String);

/// What a follow-up round is: the parts joined into it, and the messages
/// the cloud goes on from if no machine takes it.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Parts {
    pub sources: Vec<(RoundKind, FixSource)>,
    /// Each a `WorkerMessage`, as JSON.
    pub messages: Vec<serde_json::Value>,
}

/// A trigger kept for the round after the one working now.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct Next {
    pub ids: Vec<String>,
    /// A `WorkerMessage`, as JSON.
    pub message: serde_json::Value,
    /// When a look began to send it, in seconds: another one leaves it alone
    /// for [`SENDING_SECS`]. 0 while none does.
    #[serde(default)]
    pub sending: i64,
    /// What a `Resume` of a round that the run ended with goes on with: that
    /// round's fix. The run may have ended or lost its own note of it by
    /// then, so it is put back first ([`waits_for`]), once nothing works.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix: Option<Fix>,
}

/// What a look sends of what waits on a run.
#[derive(Clone, Copy, PartialEq)]
enum Steps {
    All,
    /// Only what has a parked fix go on.
    Resumes,
    /// Only the next steps of a comment's round that began.
    Comments,
}

impl Next {
    fn is(&self, what: Steps) -> bool {
        let message = || serde_json::from_value(self.message.clone());
        match what {
            Steps::All => true,
            Steps::Resumes => {
                self.fix.is_none() && matches!(message(), Ok(WorkerMessage::Resume(_)))
            }
            Steps::Comments => {
                matches!(message(), Ok(WorkerMessage::Feedback(m)) if m.round_attempt > 0)
            }
        }
    }
}

/// The run record's field for triggers that wait for the working round.
pub(crate) const NEXT_FIELD: &str = "local_follow_next";
/// What the waiting round is for, in the server's words.
pub(crate) const WHAT_FIELD: &str = "local_follow_what";

/// A one-off machine for the next round (`local_fix_pending` holds the
/// route `team_route::machine_route` made), as the CI row it stands in for.
pub(crate) fn chosen_machine(pending: &str) -> Option<super::team::CiRow> {
    common::local_runs::team_route::machine_of(pending).map(|(device, by)| super::team::CiRow {
        device: device.to_string(),
        by: by.to_string(),
        by_id: String::new(),
    })
}

/// Decide a code round of run `run_id` on its pull request (branch
/// `pr_branch`) by sticky follow-through (`common::local_runs::follow`):
/// it goes where the run started, by the order there. A trigger a waiting
/// round already covers adds nothing; one that arrives while a round waits
/// joins it; one that arrives while a round works waits for the round after
/// it (never sent again on a timer). A round its run ended with takes nothing
/// more: a new one takes its place and what it was for. `asker`: the login
/// whose words asked for it ("" for CoderHelm's reviewer and CI). `again`:
/// the message that runs it in the cloud if no machine does.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn route_round(
    state: &WorkerState,
    github: &GitHubClient,
    ticket: &TicketMessage,
    run_id: &str,
    pr_branch: &str,
    kind: RoundKind,
    src: FixSource,
    scope: Vec<String>,
    asker: &str,
    again: &WorkerMessage,
) -> Routed {
    let t = tables(state);
    let team = &ticket.team_id;
    // One trigger of the run at a time: of two that come together, the
    // second finds the round the first one made.
    let mine = match lock_rounds(&t, team, run_id).await {
        Ok(mine) => mine,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: another trigger of the run is being placed; this comes again");
            return waits_on(state, (team, run_id), again, PLACED_FIRST).await;
        }
    };
    let now = (kind, src.text.clone());
    let mut ended = None;
    let mut looked = false;
    let routed = place_round(
        state,
        github,
        ticket,
        run_id,
        pr_branch,
        kind,
        src,
        scope,
        asker,
        again,
        &mut ended,
        &mut looked,
    )
    .await;
    if looked && matches!(routed, Routed::Cloud) {
        ended_to_the_cloud(state, &t, (team, run_id), ended.as_ref(), again, &now).await;
    }
    if !matches!(routed, Routed::Busy) {
        chosen_is_over(state, &t, (team, run_id), looked && routed == Routed::Cloud).await;
    }
    if let Err(e) = t.unlock_rounds(team, run_id, &mine).await {
        warn!(run_id, error = %e, "Local runs: the run's rounds stay locked for a few minutes");
    }
    routed
}

/// The round is placed: the one machine chosen for it (`local_fix_pending`)
/// is no later round's, and neither is "Run the next round on my machine"
/// when the cloud took this one (`cloud`). What it waited for is over.
async fn chosen_is_over(
    state: &WorkerState,
    t: &Tables,
    (team, run_id): (&str, &str),
    cloud: bool,
) {
    let mut sets = Vec::new();
    let pending = super::land::rec_text(state, team, run_id, "local_fix_pending").await;
    if chosen_machine(&pending).is_some() {
        sets.push(("local_fix_pending", s("")));
    }
    for field in [UNREAD_FIELD, WAITS_FIELD] {
        if !super::land::rec_text(state, team, run_id, field)
            .await
            .is_empty()
        {
            sets.push((field, s("")));
        }
    }
    let choice = super::land::rec_text(state, team, run_id, "local_follow_choice").await;
    if cloud && choice == RunChoice::LocalOnce.as_str() {
        sets.push(("local_follow_choice", s("")));
    }
    if sets.is_empty() {
        return;
    }
    if let Err(e) = t.set_run(team, run_id, &sets).await {
        warn!(run_id, error = %e, "Local runs: a choice for one round stays on the run");
    }
}

/// How long placing one trigger may take before another may begin, in
/// seconds, and how often another looks whether it can.
const PLACING_SECS: i64 = 300;
const LOOKS: usize = 40;
const LOOK_EVERY_MS: u64 = 500;

async fn lock_rounds(t: &Tables, team: &str, run_id: &str) -> Result<String, String> {
    for look in 0..LOOKS {
        if look > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(LOOK_EVERY_MS)).await;
        }
        if let Some(mine) = t
            .lock_rounds(team, run_id, super::now(), PLACING_SECS)
            .await?
        {
            return Ok(mine);
        }
    }
    Err("it takes long".into())
}

/// Has the message come again in a minute.
async fn later(state: &WorkerState, run_id: &str, again: &WorkerMessage) {
    if let Err(e) = comes_again(state, again, 60).await {
        warn!(run_id, error = %e, "Local runs: this message comes again");
    }
}

/// Since when a round's place can't be read, and when that was last tried
/// (`<since> <last>`, Unix seconds).
const UNREAD_FIELD: &str = "local_place_unread";
/// How long it is tried before the cloud takes the round, and how long
/// without a try means that it was read meanwhile.
const UNREAD_SECS: i64 = 600;
const UNREAD_APART_SECS: i64 = 300;

/// Since when a round waits because it isn't known whether a machine has one of
/// the run, and when that was last tried (`<since> <last>`, and [`SAID`] once
/// the run says so).
const WAITS_FIELD: &str = "local_place_waits";
const SAID: &str = "said";
/// What such a round waits for, in the run's words.
const ROUNDS_READ: &str =
    "can't read yet whether a machine already has a round of this run, so this one waits until it can";
const PLACED_FIRST: &str =
    "is still placing another round of this run, so this one waits until that is done";

/// It isn't known whether a machine has a round of the run: nothing begins
/// beside it, however long that takes, and the message comes again. After
/// about ten minutes the run says once `what` it waits for.
async fn waits_on(
    state: &WorkerState,
    (team, run_id): (&str, &str),
    again: &WorkerMessage,
    what: &str,
) -> Routed {
    let now = super::now();
    let kept = super::land::rec_text(state, team, run_id, WAITS_FIELD).await;
    let since = unread_since(&kept, now);
    let mut note = format!("{since} {now}");
    if now - since >= UNREAD_SECS {
        if !kept.ends_with(SAID) {
            let line = format!("CoderHelm {what}.");
            crate::passes::add_progress_note(state, team, run_id, &line).await;
        }
        note = format!("{note} {SAID}");
    }
    let kept = tables(state)
        .set_run(team, run_id, &[(WAITS_FIELD, s(&note))])
        .await;
    if let Err(e) = kept {
        warn!(run_id, error = %e, "Local runs: since when the round waits wasn't kept");
    }
    later(state, run_id, again).await;
    Routed::Busy
}

/// Since when the place can't be read, from what the run says.
fn unread_since(kept: &str, now: i64) -> i64 {
    let mut times = kept.split(' ').map(|t| t.parse::<i64>().ok());
    match times.next().flatten().zip(times.next().flatten()) {
        Some((since, last)) if now - last <= UNREAD_APART_SECS => since,
        _ => now,
    }
}

/// Something the round's place depends on couldn't be read: that decides
/// nothing, and the message comes again. After about ten minutes the cloud
/// takes the round, and the run says so.
async fn unread(
    state: &WorkerState,
    (team, run_id): (&str, &str),
    again: &WorkerMessage,
    why: &str,
) -> Routed {
    let now = super::now();
    let kept = super::land::rec_text(state, team, run_id, UNREAD_FIELD).await;
    let since = unread_since(&kept, now);
    let over = now - since >= UNREAD_SECS;
    let note = if over {
        String::new()
    } else {
        format!("{since} {now}")
    };
    let kept = tables(state)
        .set_run(team, run_id, &[(UNREAD_FIELD, s(&note))])
        .await;
    if let Err(e) = kept {
        warn!(run_id, error = %e, "Local runs: since when the place can't be read wasn't kept");
    }
    if over {
        warn!(run_id, error = %why, "Local runs: where the round goes still can't be read; the cloud runs it");
        let line = "CoderHelm couldn't read where this round should run for ten minutes, so it runs in the cloud.";
        crate::passes::add_progress_note(state, team, run_id, line).await;
        return Routed::Cloud;
    }
    warn!(run_id, error = %why, "Local runs: where the round goes couldn't be read; this comes again");
    later(state, run_id, again).await;
    Routed::Busy
}

/// A round its run ended with before a machine took it, or finished it: what
/// it was for is still to do.
struct Ended {
    row: common::local_runs::store::Work,
    parts: Parts,
    /// Whether it takes more parts: not a conflict's round, nor one that only
    /// checks what lands.
    takes_more: bool,
}

impl Ended {
    async fn read(t: &Tables, row: common::local_runs::store::Work) -> Result<Self, String> {
        let key = |name: &str| Tables::blob_key(&row.team_id, &row.run_id, row.round, name);
        let mut parts: Parts = t.blob(&key("parts")).await?.unwrap_or_default();
        if parts.messages.is_empty() {
            let one: Option<serde_json::Value> = t.blob(&key("message")).await?;
            parts.messages.extend(one);
        }
        let takes_more = row.kind() != RoundKind::Conflict
            && !parts.sources.is_empty()
            && takes_more(t, &row).await;
        Ok(Ended {
            row,
            parts,
            takes_more,
        })
    }

    /// Its messages other than `again`, which came for the fix `now`. All
    /// resumes of a run are the same message, so each comes with its fix.
    fn others(&self, again: &WorkerMessage, now: &Fix) -> Vec<(WorkerMessage, Option<Fix>)> {
        let again = serde_json::to_value(again).ok();
        let mut out = Vec::new();
        for (i, raw) in self.parts.messages.iter().enumerate() {
            let Ok(m) = serde_json::from_value::<WorkerMessage>(raw.clone()) else {
                continue;
            };
            let part = self.parts.sources.get(i);
            let fix = matches!(m, WorkerMessage::Resume(_)).then(|| match part {
                Some((kind, src)) => (*kind, src.text.clone()),
                None => (self.row.kind(), String::new()),
            });
            if Some(raw) != again.as_ref() || fix.as_ref().is_some_and(|f| f != now) {
                out.push((m, fix));
            }
        }
        out
    }

    /// Keeps what it was for, for the round after the one that takes its
    /// place.
    async fn after_this(&self, state: &WorkerState, again: &WorkerMessage, now: &Fix) {
        for (m, fix) in self.others(again, now) {
            next_or_again(state, &self.row.team_id, &self.row.run_id, &[], &m, fix).await;
        }
    }
}

/// The cloud does what came now, and what the ended round `old` was for once
/// that is over: it waits with whatever waits for a working round. The run's
/// ended wait goes only then, so Retry never goes back to it.
async fn ended_to_the_cloud(
    state: &WorkerState,
    t: &Tables,
    (team, run_id): (&str, &str),
    old: Option<&Ended>,
    again: &WorkerMessage,
    now: &Fix,
) {
    if let Some(old) = old {
        let others = old.others(again, now);
        let waits = !others.is_empty();
        for (m, fix) in others {
            if let Err(e) = keep_next(state, team, run_id, &[], &m, fix).await {
                warn!(run_id, error = %e, "Local runs: what an ended round was for wasn't kept; the next trigger takes it along");
                return;
            }
        }
        if waits && !look_again(state, team, run_id, old.row.round, LOOK_SECS).await {
            warn!(run_id, "Local runs: nobody would look at what an ended round was for; the next trigger takes it along");
            return;
        }
        if let Err(e) = t.drop_work(&old.row).await {
            warn!(run_id, error = %e, "Local runs: an ended round wasn't removed");
        }
    }
    if let Err(e) = t.drop_ended(team, run_id).await {
        warn!(run_id, error = %e, "Local runs: the run still says that its wait ended");
    }
}

/// [`route_round`] while nobody else places a round of the run. `ended`: the
/// round it found that its run had ended with, unless that is taken care of;
/// `looked`: whether it got as far as to look for one.
#[allow(clippy::too_many_arguments)]
async fn place_round(
    state: &WorkerState,
    github: &GitHubClient,
    ticket: &TicketMessage,
    run_id: &str,
    pr_branch: &str,
    kind: RoundKind,
    src: FixSource,
    scope: Vec<String>,
    asker: &str,
    again: &WorkerMessage,
    ended: &mut Option<Ended>,
    looked: &mut bool,
) -> Routed {
    let t = tables(state);
    let team = &ticket.team_id;
    // The run is its person's: nothing takes it from them, whatever machine
    // or cloud the round would go to.
    if held(state, team, run_id, again).await {
        return Routed::Busy;
    }
    // A round a machine gave back (or the person sent to the cloud) runs
    // in the cloud, once.
    let pending = super::land::rec_text(state, team, run_id, "local_fix_pending").await;
    if pending == "cloud" {
        let _ = t
            .set_run(team, run_id, &[("local_fix_pending", s(""))])
            .await;
        return Routed::Cloud;
    }
    // "Run on" from For you's fix: one machine for this round, once (the
    // gateway checked who chose it and the owner's consent).
    let chosen = chosen_machine(&pending);
    let chosen_now = chosen.is_some();
    let rec = match t.run_local(team, run_id).await {
        Ok(Some(rec)) => rec,
        Ok(None) => return Routed::Cloud,
        Err(e) => return unread(state, (team, run_id), again, &e).await,
    };
    // "Where work runs": a run that started in the cloud goes by the
    // team's row for CI fixes and review rounds when it names a machine.
    let ci_row = if chosen.is_some() {
        chosen
    } else if rec.team_kind.is_none()
        && rec.origin_executor != "local"
        && rec.follow_choice.is_empty()
    {
        super::team::ci_review_row(state, team).await
    } else {
        None
    };
    let assignee = {
        let a = super::land::rec_text(state, team, run_id, "assignee_id").await;
        if a.is_empty() {
            ticket.assignee_id.clone().unwrap_or_default()
        } else {
            a
        }
    };
    // The run's person: whose machine it started on, else its assignee;
    // for the team's CI and review machine, that machine's owner.
    let ci_owner = match &ci_row {
        Some(row) => super::team::owner_of(state, team, &row.device).await,
        None => None,
    };
    let person_id = if let Some(o) = &ci_owner {
        o.clone()
    } else if rec.person.is_empty() {
        assignee.clone()
    } else {
        rec.person.clone()
    };
    // Team work goes back to the machine that did it, as the same kind:
    // the owner's consent for the kind covers its follow-ups, and it is
    // never "reassigned" (its owner is not its assignee).
    let team_work = match (rec.team_kind.filter(|_| !chosen_now), &ci_row) {
        (Some(k), _) => Some(super::team::TeamTag {
            kind: k,
            what: rec.team_what.clone(),
            by: rec.team_by.clone(),
            by_id: rec.team_by_id.clone(),
            device: rec.origin_device.clone(),
        }),
        (None, Some(row)) if ci_owner.is_some() => Some(super::team::TeamTag {
            kind: common::local_runs::api::team_work::WorkKind::CiAndReview,
            what: ticket.title.clone(),
            by: row.by.clone(),
            by_id: row.by_id.clone(),
            device: row.device.clone(),
        }),
        _ => None,
    };
    let assignee = if team_work.is_some() {
        person_id.clone()
    } else {
        assignee
    };
    if person_id.is_empty() {
        return Routed::Cloud;
    }
    let (owner, repo) = (&ticket.repo_owner, &ticket.repo_name);
    // The head now: the round is offered at it (the brief's `base_sha`).
    let head = match super::read_again!(github.get_ref(owner, repo, pr_branch)) {
        Ok(h) => h,
        Err(_) => return Routed::Cloud,
    };
    let now = (kind, src.text.clone());
    // What the round works from, as the server read it: the failing checks
    // at this head, the reviewer's structured findings.
    let mut src = src;
    if kind == RoundKind::CiFix && src.checks.is_empty() {
        let (checks, notes) = fix_brief::failing_checks(github, owner, repo, &head).await;
        src.checks = checks;
        src.annotations = notes;
    }
    if kind == RoundKind::ReviewFix && src.findings.is_empty() {
        src.findings = fix_brief::stored_findings(state, team, run_id).await;
    }
    let ids = follow::trigger_ids(
        src.review_id,
        &src.comments.iter().map(|c| c.id).collect::<Vec<_>>(),
        &src.checks.iter().map(|c| c.id).collect::<Vec<_>>(),
        &head,
    );
    let what = follow::what_of(kind, src.findings.len(), src.comments.len(), asker);
    // The round already open for this run, if one is.
    let there = match t.work(team, &person_id, run_id).await {
        Ok(there) => there,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run's waiting round couldn't be read; this comes again");
            return waits_on(state, (team, run_id), again, ROUNDS_READ).await;
        }
    };
    // Read after the row: a poll meanwhile moves an ended round from there to
    // the run, and writes the run first.
    let rec = match t.run_local(team, run_id).await {
        Ok(Some(rec)) => rec,
        read => {
            warn!(run_id, error = ?read.err(), "Local runs: the run couldn't be read again; this comes again");
            return waits_on(state, (team, run_id), again, ROUNDS_READ).await;
        }
    };
    let follows = there.clone().filter(|w| w.follow_up);
    let (over, open): (Vec<_>, Vec<_>) = follows.into_iter().partition(|w| rec.round_over(w));
    let open = open.into_iter().next();
    // The one it ended with may be off its person's queue by now.
    let kept = (rec.ended_round.as_deref().cloned()).filter(|_| open.is_none());
    if let Some(row) = over.into_iter().next().or(kept) {
        match Ended::read(&t, row).await {
            Ok(old) => *ended = Some(old),
            Err(e) => {
                warn!(run_id, error = %e, "Local runs: the round the run ended with couldn't be read; this comes again");
                return waits_on(state, (team, run_id), again, ROUNDS_READ).await;
            }
        }
    }
    *looked = true;
    let conflict = RoundKind::Conflict;
    let joined = follow::merge(
        Round::Code(kind),
        &ids,
        open.as_ref()
            .map(|w| (w.state.as_str(), w.triggers.as_slice())),
    );
    // A conflict round is one merge and nothing else, and a round that only
    // checks what lands works on nothing new: what comes with either waits
    // for the round after.
    let joined = match (joined, &open) {
        (Merge::Join, _) if kind == conflict => Merge::Next,
        (Merge::Join, Some(w)) if w.kind() == conflict || !takes_more(&t, w).await => Merge::Next,
        (other, _) => other,
    };
    match joined {
        Merge::New => {}
        Merge::Covered => {
            info!(run_id, "Local runs: the open round already covers this");
            chosen_is_over(state, &t, (team, run_id), false).await;
            return if open.as_ref().is_some_and(|w| w.state == "claimed") {
                Routed::Busy
            } else {
                Routed::Local
            };
        }
        Merge::Next => {
            next_or_again(state, team, run_id, &ids, again, None).await;
            return Routed::Busy;
        }
        Merge::Join => {
            if let Some(w) = open {
                match join(
                    &t,
                    ticket,
                    run_id,
                    w,
                    (kind, src),
                    &ids,
                    &what,
                    &head,
                    again,
                )
                .await
                {
                    Ok(()) => return Routed::Local,
                    Err(e) => {
                        warn!(run_id, error = %e, "Local runs: the trigger didn't join the waiting round; it waits for the next one");
                        next_or_again(state, team, run_id, &ids, again, None).await;
                        return Routed::Busy;
                    }
                }
            }
            return Routed::Local;
        }
    }
    let Some(policy) = super::team_policy(state, team).await else {
        return Routed::Cloud;
    };
    // Not read is never "no machine": the message comes again.
    let settings = match t.settings_of(team, &person_id).await {
        Ok(v) => v,
        Err(e) => return unread(state, (team, run_id), again, &e).await,
    };
    let mut devices = match t.devices(team).await {
        Ok(v) => v,
        Err(e) => return unread(state, (team, run_id), again, &e).await,
    };
    if kind == conflict {
        // A runner from before these rounds is never offered one.
        devices.retain(|d| {
            d.beat.as_ref().is_some_and(|b| {
                common::local_runs::api::at_least(
                    &b.runner_version,
                    common::local_runs::api::run::CONFLICT_RUNNER,
                )
            })
        });
    }
    let works = match t.team_works(team).await {
        Ok(v) => v,
        Err(e) => return unread(state, (team, run_id), again, &e).await,
    };
    // The pull request's rounds today, on machines and in the cloud: the cap
    // follows the run, so moving between executors never resets it.
    let local_today = today_count(
        &super::land::rec_text(state, team, run_id, "local_fix_day").await,
        &today(),
        run_number(state, team, run_id, "local_fix_today").await,
    );
    let cloud_today = today_count(
        &super::land::rec_text(state, team, run_id, "cloud_fix_day").await,
        &today(),
        run_number(state, team, run_id, "cloud_fix_today").await,
    );
    let pr_today = follow::rounds_today(local_today, cloud_today);
    let write = super::can_write(&super::github_permission(github, owner, repo, asker).await);
    let origin_machine = devices
        .iter()
        .find(|d| d.device_id == rec.origin_device)
        .map(|d| d.for_route(d.to_come(&works, super::now())));
    let (fixes, follow_ups) = match &team_work {
        Some(_) => (
            common::local_runs::api::machines::FixChoice::Always,
            common::local_runs::api::machines::FollowUps::default(),
        ),
        None => (settings.fixes, settings.follow_ups),
    };
    let input = FollowInput {
        round: Round::Code(kind),
        policy: &policy.local_runs,
        fixes,
        follow_ups,
        offline_choice: settings.machine_offline.get(&rec.origin_device).copied(),
        counts: FixInput {
            pr_rounds_today: pr_today,
            person_rounds_today: person_rounds_today(state, team, &person_id).await,
            asker_has_standing: follow::asker_standing(asker.is_empty(), write, false, "", false),
            person_active: super::person_active(&devices, &person_id, super::now()),
        },
        origin: Origin {
            executor: rec.origin_executor.clone(),
            device: rec.origin_device.clone(),
            person: person_id.clone(),
        },
        assignee: assignee.clone(),
        run_choice: RunChoice::parse(&rec.follow_choice),
        device: origin_machine,
        repo: &format!("{owner}/{repo}"),
        now: super::now(),
    };
    let step = follow::decide(&input);
    // No machine of theirs would be offered what they switched off, not on
    // their word for this one round either. An assignee's machine goes by the
    // assignee's settings.
    let theirs = match step {
        Step::Cloud(_) | Step::AssigneeRule(RouteReason::Reassigned) => false,
        Step::AssigneeRule(RouteReason::AssigneeRunner) => assignee == person_id,
        _ => true,
    };
    if theirs {
        use common::local_runs::route;
        let closed = match &team_work {
            Some(_) => route::team_work_closed_by(&settings),
            None => route::closed_by(&settings, input.repo),
        };
        if let Some(why) = closed {
            use common::local_runs::api::machines::WhereWhy;
            let person = first_name(&rec.person_name);
            let why = match why {
                WhereWhy::RepoNotPicked => "didn't pick this repository to run on their machine",
                _ => "switched off or paused runs on their machine",
            };
            let line = format!("This round runs in the cloud: {person} {why}.");
            crate::passes::add_progress_note(state, team, run_id, &line).await;
            if rec.origin_executor == "local" {
                note_cloud(
                    state,
                    team,
                    run_id,
                    &rec,
                    RouteReason::RoundCloudOnly,
                    &what,
                )
                .await;
                tell_cloud_round(state, team, run_id, &person_id, &rec, kind).await;
            }
            count_cloud_round(state, team, run_id, kind, cloud_today).await;
            return Routed::Cloud;
        }
    }
    // Waiting for a machine that works on other rounds, not for one that is off.
    let full = input.device.as_ref().is_some_and(|m| {
        m.working > 0
            && !m.paused
            && input.now - m.last_seen <= common::local_runs::route::ONLINE_SECS
    });
    // A run that started in the cloud stays there, unless the team routes
    // CI fixes and review rounds to a machine: that machine, if it can now.
    let step = match (&ci_row, &team_work, &step) {
        (Some(row), Some(tw), Step::Cloud(RouteReason::OriginMachine)) => {
            let r =
                super::team::for_machine(state, github, team, owner, repo, tw.kind, &row.device)
                    .await;
            if r.decision.executor == Executor::Local {
                Step::Offer {
                    device: row.device.clone(),
                }
            } else {
                super::team::note_cloud(state, team, run_id, tw, r.decision.reason).await;
                count_cloud_round(state, team, run_id, kind, cloud_today).await;
                return Routed::Cloud;
            }
        }
        (Some(_), None, Step::Cloud(RouteReason::OriginMachine)) => {
            // The row's machine is gone (or its owner left): the cloud.
            count_cloud_round(state, team, run_id, kind, cloud_today).await;
            return Routed::Cloud;
        }
        _ => step,
    };
    let started_local = rec.origin_executor == "local";
    let (d, person, target, late) = match &step {
        Step::Cloud(reason) => {
            info!(
                run_id,
                reason = reason.as_str(),
                "Local runs: the follow-up runs in the cloud"
            );
            if started_local {
                note_cloud(state, team, run_id, &rec, *reason, &what).await;
                tell_cloud_round(state, team, run_id, &person_id, &rec, kind).await;
            }
            count_cloud_round(state, team, run_id, kind, cloud_today).await;
            return Routed::Cloud;
        }
        Step::AssigneeRule(reason) => {
            let own = *reason == RouteReason::OverrideLocal;
            let to = if own { &person_id } else { &assignee };
            let a =
                super::assign(state, github, team, owner, repo, to, "", None, None, false).await;
            let (mut d, Some(m)) = (a.decision.clone(), a.member.clone()) else {
                return Routed::Cloud;
            };
            if d.executor != Executor::Local {
                if started_local {
                    note_cloud(state, team, run_id, &rec, d.reason, &what).await;
                    tell_cloud_round(state, team, run_id, &person_id, &rec, kind).await;
                }
                count_cloud_round(state, team, run_id, kind, cloud_today).await;
                return Routed::Cloud;
            }
            if kind == conflict
                && !d
                    .device
                    .as_ref()
                    .is_some_and(|id| devices.iter().any(|v| v.device_id == *id))
            {
                count_cloud_round(state, team, run_id, kind, cloud_today).await;
                return Routed::Cloud;
            }
            if *reason != RouteReason::AssigneeRunner {
                d.reason = *reason;
            }
            (d, m, String::new(), RouteReason::AssigneeOfflineWaited)
        }
        Step::Offer { device } | Step::Queue { device, .. } | Step::Wait { device, .. } => {
            let m = match super::find_member(state, team, &person_id).await {
                Ok(Some(m)) => m,
                Ok(None) => return Routed::Cloud,
                Err(e) => return unread(state, (team, run_id), again, &e).await,
            };
            let wait = match &step {
                Step::Queue { minutes, .. } => Some(Some(*minutes)),
                Step::Wait { minutes, .. } => Some(*minutes),
                _ => None,
            };
            let d = Decision {
                executor: Executor::Local,
                reason: step.reason(),
                device: matches!(step, Step::Offer { .. }).then(|| device.clone()),
                wait_minutes: wait,
                why: common::local_runs::api::machines::WhereWhy::of_reason(step.reason()),
            };
            (d, m, device.clone(), step.late_reason())
        }
    };
    // A round the team's CI and review row sent says so.
    let d = if ci_row.is_some() && team_work.is_some() && rec.team_kind.is_none() {
        Decision {
            reason: RouteReason::TeamMachine,
            ..d
        }
    } else {
        d
    };
    if rec.follow_choice == RunChoice::LocalOnce.as_str() {
        let _ = t
            .set_run(team, run_id, &[("local_follow_choice", s(""))])
            .await;
    }
    let round = rec.round.max(super::hand_off::FIRST_ROUND) + 1;
    let mut parts = Parts {
        sources: vec![(kind, src)],
        messages: serde_json::to_value(again).into_iter().collect(),
    };
    let (mut triggers, mut whats) = (ids.clone(), vec![what]);
    // The round takes over what the one its run ended with was for.
    let takes_over = |old: &&Ended| old.takes_more && kind != conflict;
    if let Some(old) = ended.as_ref().filter(takes_over) {
        let known = !ids.is_empty() && ids.iter().all(|i| old.row.triggers.contains(i));
        let new = std::mem::replace(&mut parts, old.parts.clone());
        triggers = old.row.triggers.clone();
        if known {
            whats = old.row.what.clone();
        } else {
            // A try before this one may have got as far as these.
            let there = |(k, src): &(RoundKind, FixSource)| {
                let mut all = parts.sources.iter().zip(&parts.messages);
                all.any(|((k2, s2), m)| k == k2 && src.text == s2.text && new.messages.contains(m))
            };
            if !new.sources.iter().all(there) {
                parts.sources.extend(new.sources);
                parts.messages.extend(new.messages);
            }
            triggers.extend(
                ids.iter()
                    .filter(|i| !old.row.triggers.contains(i))
                    .cloned(),
            );
            whats.splice(0..0, old.row.what.iter().cloned());
        }
    }
    let what = whats.join(" and ");
    let mut brief = match brief_for(
        state, &t, github, ticket, run_id, round, kind, &parts, &head, scope, &policy,
    )
    .await
    {
        Some(b) => b,
        None => return Routed::Cloud,
    };
    // Earlier rounds' evidence and, for CI, how to reproduce the check.
    if super::evidence::enrich(
        state,
        github,
        ticket,
        run_id,
        &rec,
        &mut brief,
        &policy.local_runs,
    )
    .await
        == super::evidence::Next::Cloud
    {
        return Routed::Cloud;
    }
    if let Err(e) = t
        .put_blob(&Tables::blob_key(team, run_id, round, "message"), again)
        .await
    {
        warn!(run_id, error = %e, "Local runs: the round's message wasn't kept; the cloud runs it");
        return Routed::Cloud;
    }
    let _ = t
        .put_blob(&Tables::blob_key(team, run_id, round, "parts"), &parts)
        .await;
    // Before anybody can see the round: a person who takes it over gives it
    // back by this branch.
    let names = [("local_pr_branch", s(pr_branch)), (WHAT_FIELD, s(&what))];
    if let Err(e) = t.set_run(team, run_id, &names).await {
        warn!(run_id, error = %e, "Local runs: the round's branch wasn't kept; the cloud runs it");
        return Routed::Cloud;
    }
    // An assignee's row is another one than that of the run's person.
    let there = if person.user_id == person_id {
        there
    } else {
        match t.work(team, &person.user_id, run_id).await {
            Ok(there) => there,
            Err(e) => {
                warn!(run_id, error = %e, "Local runs: the person's waiting round couldn't be read; this comes again");
                return waits_on(state, (team, run_id), again, ROUNDS_READ).await;
            }
        }
    };
    let follow_work = super::hand_off::FollowWork {
        target_device: target,
        late_reason: late,
        triggers,
        what: whats,
        approved: false,
        there: Some(there),
    };
    if let Err(e) = super::hand_off::write_round(
        state,
        &t,
        ticket,
        run_id,
        &brief,
        &d,
        &policy,
        &person,
        kind,
        Some(&follow_work),
        team_work.as_ref(),
    )
    .await
    {
        if e == super::hand_off::MOVED_ON {
            warn!(run_id, error = %e, "Local runs: the round wasn't offered; this comes again");
            later(state, run_id, again).await;
            return Routed::Busy;
        }
        // The person took the run over while the round was made, or the
        // machine's finished work came in. Taken over with this round, the
        // run has its message already.
        let rec = t.run_local(team, run_id).await.ok().flatten();
        if rec.is_some_and(|r| r.state == Some(LocalState::TakenOver) && r.round == round) {
            return Routed::Busy;
        }
        if held(state, team, run_id, again).await {
            if let Some(old) = ended.take() {
                old.after_this(state, again, &now).await;
            }
            return Routed::Busy;
        }
        warn!(run_id, error = %e, "Local runs: the fix round wasn't offered; the cloud runs it");
        return Routed::Cloud;
    }
    if let Some(old) = ended.take() {
        // One look at a conflict is enough.
        if !takes_over(&&old) && !(kind == conflict && old.row.kind() == conflict) {
            old.after_this(state, again, &now).await;
        }
        if old.row.person_id != person.user_id {
            let _ = t.drop_work(&old.row).await;
        }
    }
    let _ = t
        .set_run(team, run_id, &[("local_fix_pending", s("local"))])
        .await;
    count_round(state, team, run_id, &person_id, pr_today).await;
    let label = super::person_label(&person);
    let line = match &step {
        Step::Queue { .. } => format!(
            "Round {round} waits for {label}'s machine, busy with another ticket; it goes ahead of new tickets."
        ),
        Step::Wait { .. } if full => format!(
            "Round {round} waits for {label}'s machine, which works on other tickets; {label}'s choice for it decides when the cloud takes it."
        ),
        Step::Wait { .. } => format!(
            "Round {round} waits for {label}'s machine, which is off; {label}'s choice for it decides when the cloud takes it."
        ),
        _ => format!(
            "Round {round} goes to {label}'s machine; CoderHelm checks it again before it lands."
        ),
    };
    crate::passes::add_progress_note(state, team, run_id, &line).await;
    Routed::Local
}

/// Whether what comes in can join the open round `w`: its brief says that it
/// does more than check the code that lands. One that can't be read says
/// nothing.
async fn takes_more(t: &Tables, w: &common::local_runs::store::Work) -> bool {
    let key = Tables::blob_key(&w.team_id, &w.run_id, w.round, "brief");
    match t.blob::<Brief>(&key).await {
        Ok(brief) => brief.is_some_and(|b| b.check_only.is_none()),
        Err(e) => {
            warn!(run_id = %w.run_id, error = %e, "Local runs: the waiting round couldn't be read");
            false
        }
    }
}

/// Keeps the trigger for the round after the open one, or has its message
/// come again.
async fn next_or_again(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    ids: &[String],
    again: &WorkerMessage,
    fix: Option<Fix>,
) {
    if let Err(e) = keep_next(state, team, run_id, ids, again, fix).await {
        warn!(run_id, error = %e, "Local runs: the trigger wasn't kept for the next round; it comes again");
        if let Err(e) = comes_again(state, again, 300).await {
            warn!(run_id, error = %e, "Local runs: this message comes again");
        }
    }
}

/// The brief of a follow-up round from its parts, offered at `head`.
#[allow(clippy::too_many_arguments)]
async fn brief_for(
    state: &WorkerState,
    t: &Tables,
    github: &GitHubClient,
    ticket: &TicketMessage,
    run_id: &str,
    round: u32,
    kind: RoundKind,
    parts: &Parts,
    head: &str,
    scope: Vec<String>,
    policy: &common::agent_policy::TeamPolicy,
) -> Option<Brief> {
    let (owner, repo) = (&ticket.repo_owner, &ticket.repo_name);
    // The fixer reads the plan and the rules the first round and the
    // reviewer read, and may run the repository's own check commands.
    let (plan_summary, plan) = fix_brief::plan_for_fix(state, t, ticket, run_id).await;
    let asked = crate::passes::words::asked_since(state, &ticket.team_id, run_id).await;
    let plan_summary =
        common::steer::plan_summary(&common::steer::asked_since(&asked), &plan_summary);
    let (commands, recheck) = fix_brief::commands(github, ticket, head, &scope).await;
    Some(Brief {
        run_id: run_id.to_string(),
        round,
        kind,
        ticket_key: ticket.ticket_id.clone(),
        ticket_title: ticket.title.clone(),
        ticket_body: ticket.body.clone(),
        repo: format!("{owner}/{repo}"),
        base_branch: ticket.base_branch.clone(),
        base_sha: head.to_string(),
        plan_summary,
        plan,
        fix: Some(fix_brief::merged(&parts.sources)),
        answers: vec![],
        team_rules: fix_brief::team_rules(state, ticket).await,
        scope,
        limits: super::hand_off::limits(&policy.local_runs, commands),
        brain: Default::default(),
        // Set at claim time, from the team's data block and the person's
        // choice for the machine that claims it.
        my_db: None,
        plan_prompt: None,
        parts: Vec::new(),
        recheck,
        check_only: None,
    })
}

/// A trigger joins the round waiting for the machine: one round with one
/// more part, offered at the head as it is now.
#[allow(clippy::too_many_arguments)]
async fn join(
    t: &Tables,
    ticket: &TicketMessage,
    run_id: &str,
    mut w: common::local_runs::store::Work,
    part: (RoundKind, FixSource),
    ids: &[String],
    what: &str,
    head: &str,
    again: &WorkerMessage,
) -> Result<(), String> {
    let team = &ticket.team_id;
    let mut parts: Parts = t
        .blob(&Tables::blob_key(team, run_id, w.round, "parts"))
        .await?
        .unwrap_or_default();
    parts.sources.push(part);
    parts.messages.extend(serde_json::to_value(again));
    let mut brief: Brief = t
        .blob(&Tables::blob_key(team, run_id, w.round, "brief"))
        .await?
        .ok_or("the round's brief is gone")?;
    brief.fix = Some(fix_brief::merged(&parts.sources));
    brief.base_sha = head.to_string();
    t.put_blob(&Tables::blob_key(team, run_id, w.round, "brief"), &brief)
        .await?;
    t.put_blob(&Tables::blob_key(team, run_id, w.round, "parts"), &parts)
        .await?;
    for id in ids {
        if !w.triggers.contains(id) {
            w.triggers.push(id.clone());
        }
    }
    w.what.push(what.to_string());
    // Offered to a machine meanwhile, it still takes the part; one that a
    // machine began, or that is gone, doesn't.
    while t.renew_work(&w).await? == Write::Refused {
        let now = t.work(team, &w.person_id, run_id).await?;
        let Some(now) = now.filter(|n| n.round == w.round && n.state != "claimed") else {
            return Err("a machine began the round, or it is gone".into());
        };
        w = common::local_runs::store::Work {
            triggers: w.triggers,
            what: w.what,
            ..now
        };
    }
    let _ = t
        .set_run(team, run_id, &[(WHAT_FIELD, s(&w.what.join(" and ")))])
        .await;
    info!(
        run_id,
        parts = parts.sources.len(),
        "Local runs: a trigger joined the waiting round"
    );
    Ok(())
}

/// Whether the run is its person's: they took it over, or gave it back with
/// their work on its branch and it hasn't gone on from there yet. A fix
/// round the cloud has goes on by itself, and a run that ended before it
/// went on is nobody's.
fn with_person(rec: &RunRecord) -> bool {
    use common::local_runs::store::{with_person, TAKEN};
    use common::run_status::{AWAITING_CI, RUNNING};
    if rec.state == Some(LocalState::TakenOver) {
        return with_person(&rec.status, TAKEN);
    }
    !rec.given_branch.is_empty()
        && [RUNNING, AWAITING_CI].contains(&rec.status.as_str())
        && !(rec.executor == Executor::Cloud && super::tick::is_fix(rec.kind))
}

/// The same, also for a run that ended meanwhile: its branch may hold a
/// person's work that nothing else has.
pub(crate) fn has_persons_work(rec: &RunRecord) -> bool {
    rec.state == Some(LocalState::TakenOver) || !rec.given_branch.is_empty()
}

/// Who has the run now, as a sentence starts; `None` when nobody does.
pub(crate) fn person_with(rec: &RunRecord) -> Option<String> {
    with_person(rec).then(|| match first_name(&rec.person_name) {
        n if rec.person_name.is_empty() => format!("{}{}", n[..1].to_uppercase(), &n[1..]),
        n => n,
    })
}

/// Whether a person has the run now: no step of it goes on in the cloud.
pub(crate) async fn taken_over(
    state: &WorkerState,
    team: &str,
    run_id: &str,
) -> Result<bool, String> {
    let rec = tables(state).run_local(team, run_id).await?;
    Ok(rec.is_some_and(|r| r.state == Some(LocalState::TakenOver)))
}

/// Keeps `again` for later when the run is its person's, or while a machine's
/// finished work is on its way to the branch: whether it did. It comes back
/// when the run has gone on ([`release_waiting`]).
pub(crate) async fn hold(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    again: &WorkerMessage,
) -> Result<bool, NotKept> {
    let t = tables(state);
    let (rec, who) = match t.run_local(team, run_id).await {
        Ok(Some(rec)) => match person_with(&rec) {
            Some(who) => (rec, Some(who)),
            None if landing::on_its_way(&rec) => (rec, None),
            None => return Ok(false),
        },
        Ok(None) => return Ok(false),
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: whose the run is couldn't be read; this comes again");
            return comes_again(state, again, 60).await;
        }
    };
    match keep_for_later(state, team, run_id, again).await {
        Ok(new) => {
            info!(
                run_id,
                "Local runs: the run is its person's or its work lands; this waits"
            );
            if let (true, WorkerMessage::Feedback(m)) = (new, again) {
                let line = match &who {
                    Some(who) => format!("{who} has the run. What was said on the pull request waits until the run goes on."),
                    None => "The machine's finished work is on its way to the branch. What was said on the pull request waits for it.".into(),
                };
                crate::passes::add_progress_note(state, team, run_id, &line).await;
                if rec.state == Some(LocalState::TakenOver) {
                    let at = super::land::read_text(state, team, run_id, "local_taken_over_at");
                    if let Ok(at) = at.await {
                        tell_waiting(state, team, run_id, m, (TOLD_FIELD, &at), THEIRS).await;
                    }
                }
            }
            let lands = rec.landing.as_ref().filter(|_| landing::on_its_way(&rec));
            if let (true, true, Some(m)) = (new, a_new_reason(again), lands) {
                land_afresh(state, team, run_id, m).await;
            }
            // It may have gone on in the same moment, and nobody else sends
            // this.
            release_or_later(state, team, run_id, rec.round).await;
        }
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: what waits for the person wasn't kept; it comes again");
            return comes_again(state, again, 300).await;
        }
    }
    Ok(true)
}

/// Whether an earlier comment's round of the run `item` still goes on: a step
/// of it works, is queued, or is kept here. Its deadline moves on with each
/// step that is queued (`feedback::still_comes`); past it nothing of the round
/// is left but its work.
pub(crate) fn a_comment_goes_first(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> bool {
    use common::run_round::{Kind, Round, SWEEP_GRACE_SECS};
    let Some(round) = Round::from_item(item).filter(|r| r.kind == Kind::Feedback) else {
        return false;
    };
    let kept = item.get(NEXT_FIELD).and_then(|v| v.as_s().ok());
    let kept = kept.and_then(|t| serde_json::from_str::<Vec<Next>>(t).ok());
    if kept
        .unwrap_or_default()
        .iter()
        .any(|n| n.is(Steps::Comments))
    {
        return true;
    }
    let due = chrono::DateTime::parse_from_rfc3339(&round.deadline_at);
    due.is_ok_and(|d| super::now() < d.timestamp() + SWEEP_GRACE_SECS as i64)
}

/// Keeps the comment `m` for later while a parked fix of its run
/// (`round::a_fix_goes_first`) or an earlier comment goes first: whether it
/// did.
pub(crate) async fn after_the_fix(
    state: &WorkerState,
    m: &common::messages::FeedbackMessage,
) -> Result<bool, NotKept> {
    use crate::passes::{round, token_room};
    // On a person's pull request the comment's round takes the fix's work up.
    if crate::clients::kept::current().is_some() {
        return Ok(false);
    }
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let again = WorkerMessage::Feedback(m.clone());
    let item = match token_room::run_item(state, team, run_id).await {
        Ok(item) => item,
        Err(e) => {
            warn!(run_id, error = %e, "The run's round couldn't be read; the comment comes again");
            return comes_again(state, &again, 60).await;
        }
    };
    let fix_first = round::a_fix_goes_first(&item);
    // A next step, or another try, is of the round that is on the run.
    let begins = m.round_attempt == 0 && m.model_retries == 0 && m.github_wait.waits == 0;
    if !fix_first && !(begins && a_comment_goes_first(&item)) {
        return Ok(false);
    }
    let first = match (fix_first, token_room::is_token_wait(&item)) {
        (true, true) => "A fix on the pull request waits for the token limit",
        (true, false) => "A fix on the pull request goes first",
        (false, _) => "An earlier comment on the pull request goes first",
    };
    match keep_for_later(state, team, run_id, &again).await {
        Ok(true) => {
            let line = format!("{first}. What was said there now is looked at right after it.");
            crate::passes::add_progress_note(state, team, run_id, &line).await;
        }
        Ok(false) => {}
        Err(e) => {
            warn!(run_id, error = %e, "The comment wasn't kept; it comes again");
            return comes_again(state, &again, 300).await;
        }
    }
    if token_room::is_token_wait(&item) {
        // The limit may allow the fix by now.
        token_room::wake_team(state, team, &[&item]).await;
    }
    // The fix may have ended in the same moment, and nobody else sends this.
    let round = tables(state).run_local(team, run_id).await;
    let round = round.ok().flatten().map_or(0, |r| r.round);
    release_or_later(state, team, run_id, round).await;
    Ok(true)
}

/// Keeps `again` on the run until [`release_waiting`] sends it. Whether it is
/// new.
pub(crate) async fn keep_for_later(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    again: &WorkerMessage,
) -> Result<bool, String> {
    let ids = match again {
        WorkerMessage::Feedback(m) => {
            let comments: Vec<u64> = m.comments.iter().filter_map(|c| c.comment_id).collect();
            follow::trigger_ids(m.review_id, &comments, &[], "")
        }
        // One look at the checks is enough, however often it was asked for.
        WorkerMessage::Resume(_) => vec!["resume".to_string()],
        _ => Vec::new(),
    };
    keep_next(state, team, run_id, &ids, again, None).await
}

/// [`hold`] where a round is routed. A message nobody could keep comes again
/// by itself (`comes_back`), so its round doesn't start here either.
async fn held(state: &WorkerState, team: &str, run_id: &str, again: &WorkerMessage) -> bool {
    match hold(state, team, run_id, again).await {
        Ok(held) => held,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the round doesn't start");
            true
        }
    }
}

/// Queues the message again. When the queue refuses it, the message being
/// handled fails and its own queue delivers it again (`comes_back`).
async fn comes_again(state: &WorkerState, m: &WorkerMessage, secs: i32) -> Result<bool, NotKept> {
    let sent = match serde_json::to_value(m) {
        Ok(m) => resend(state, &m, secs).await,
        Err(_) => false,
    };
    match sent {
        true => Ok(true),
        false => Err(NotKept::new(
            "a message for a person's run couldn't be kept",
        )),
    }
}

/// The takeover whose commenters were told that a person has the run.
const TOLD_FIELD: &str = "local_told_waiting";
const THEIRS: &str = "Somebody on the team is working on this themselves right now. CoderHelm looks at your comment when they give it back.";
/// The landing whose commenters were told that it is still being tried, with
/// `#over` after it once they were told that it needs a person. The sweep
/// reads it: it asks for that until it is there.
const TOLD_LANDING: &str = "local_told_landing";

/// Finished work was sent to its branch as often as the sweep does, and
/// isn't there yet: who waits for it hears, once, that it is still being
/// tried; and once more, when the sweep's later tries are over too, that it
/// needs a person.
async fn tell_not_landed(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    m: &LandMessage,
    status: &str,
) -> Result<(), String> {
    let sends = run_number(state, team, run_id, landing::SENDS).await;
    let last = i64::from(run_number(state, team, run_id, landing::SENT_AT).await);
    if sends < landing::MOST_SENDS || super::now() < last + landing::QUIET_SECS {
        return Ok(());
    }
    let over = sends >= landing::MOST_SENDS + landing::SLOW_SENDS;
    let ended = format!("{}#over", m.upload_key);
    let told = super::land::read_text(state, team, run_id, TOLD_LANDING).await?;
    if told == ended || (told == m.upload_key && !over) {
        return Ok(());
    }
    let (at, text) = match over {
        true => (ended, not_landed(state, run_id, status, true)),
        false => (
            m.upload_key.clone(),
            not_landed(state, run_id, status, false),
        ),
    };
    let raw = super::land::read_text(state, team, run_id, NEXT_FIELD).await?;
    for n in serde_json::from_str::<Vec<Next>>(&raw).unwrap_or_default() {
        if let Ok(WorkerMessage::Feedback(f)) = serde_json::from_value(n.message) {
            tell_waiting(state, team, run_id, &f, (TOLD_LANDING, &at), &text).await;
        }
    }
    Ok(())
}

/// What a commenter reads while finished work isn't on its branch. The
/// button is named as the run's page names it, and only when it is there.
fn not_landed(state: &WorkerState, run_id: &str, status: &str, over: bool) -> String {
    use common::run_status::{COMPLETED, FAILED, NEEDS_INPUT};
    let page = common::public_urls::app_url(&state.config.stage);
    let page = format!("[the run's page]({page}/runs/detail?id={run_id})");
    let button = match status {
        COMPLETED => Some("Resume"),
        FAILED | NEEDS_INPUT => Some("Retry"),
        _ => None,
    };
    let why = "CoderHelm couldn't put this run's last finished work on the branch";
    match (over, button) {
        (false, Some(b)) => format!("{why} yet, so your comment waits for it. CoderHelm keeps trying; {b} on {page} tries now."),
        (false, None) => format!("{why} yet, so your comment waits for it. CoderHelm keeps trying."),
        (true, b) => format!("{why} after several days of trying, so this needs somebody on the team. {} on {page} tries it again, and CoderHelm looks at your comment after that.", b.unwrap_or("Retry")),
    }
}

/// Something new was said, or CI has a new result, and finished work used up
/// its sends: that is a reason to send it again now. Not queued, the sweep
/// sends it.
async fn land_afresh(state: &WorkerState, team: &str, run_id: &str, m: &LandMessage) {
    match tables(state).fresh_sends(team, run_id, super::now()).await {
        Ok(Write::Done) => {
            info!(
                run_id,
                "Local runs: finished work is sent to land once more"
            );
            let again = WorkerMessage::LocalLand(m.clone());
            super::send_later(state, run_id, &again, 0).await;
        }
        Ok(Write::Refused) => {}
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: finished work wasn't sent again; the sweep does")
        }
    }
}

/// Whether what came is a person's, or a new CI result: another bot's
/// comment waits with the rest.
fn a_new_reason(m: &WorkerMessage) -> bool {
    match m {
        WorkerMessage::Feedback(m) => from_person(&m.trigger_author),
        WorkerMessage::Resume(_) => true,
        _ => false,
    }
}

fn from_person(by: &str) -> bool {
    !(by.is_empty() || by.ends_with("[bot]") || crate::passes::is_own_login(by))
}

/// Answers the first comment that is kept waiting, once for each `at` kept in
/// `field`: who wrote it doesn't wait in silence. Another bot isn't told.
async fn tell_waiting(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    m: &common::messages::FeedbackMessage,
    (field, at): (&str, &str),
    text: &str,
) {
    if !from_person(&m.trigger_author) {
        return;
    }
    let Ok(was) = super::land::read_text(state, team, run_id, field).await else {
        return;
    };
    if at == was {
        return;
    }
    let t = tables(state);
    let told = t.swap_text(team, run_id, field, &was, at).await;
    if !matches!(told, Ok(Write::Done)) {
        return;
    }
    let said = async {
        let github = crate::clients::github::GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            m.installation_id,
            &state.http,
        )?;
        let say = common::conversation::Say::reply("taken-over", text, Vec::new());
        let (owner, repo) = (&m.repo_owner, &m.repo_name);
        let replier = crate::passes::conversation::Replier::new(state, team);
        let facts = common::reply_compose::Facts::default()
            .github_pr(&format!("{owner}/{repo}"), m.pr_number, "", "open")
            .decision(text)
            .as_written();
        Box::pin(crate::passes::conversation::reply_github(
            &replier,
            &github,
            owner,
            repo,
            m.pr_number,
            say,
            &facts,
        ))
        .await
    };
    if let Err(e) = said.await {
        warn!(run_id, error = %e, "Local runs: the commenter wasn't told why it waits");
    }
}

/// How often a list that others add to is tried again.
const SWAPS: usize = 8;

/// Keeps a trigger that came while a round works, or while a person has the
/// run, for the round after it ([`release_next`]). Whether it is new.
async fn keep_next(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    ids: &[String],
    again: &WorkerMessage,
    fix: Option<Fix>,
) -> Result<bool, String> {
    let message = serde_json::to_value(again).map_err(|e| e.to_string())?;
    let t = tables(state);
    for _ in 0..SWAPS {
        let raw = super::land::read_text(state, team, run_id, NEXT_FIELD).await?;
        let mut next: Vec<Next> = serde_json::from_str(&raw).unwrap_or_default();
        let covered = |n: &Next| !ids.is_empty() && ids.iter().all(|i| n.ids.contains(i));
        if next
            .iter()
            .any(|n| covered(n) || n.message == message && n.fix == fix)
        {
            return Ok(false);
        }
        next.push(Next {
            ids: ids.to_vec(),
            message: message.clone(),
            sending: 0,
            fix: fix.clone(),
        });
        let json = serde_json::to_string(&next).map_err(|e| e.to_string())?;
        if t.swap_text(team, run_id, NEXT_FIELD, &raw, &json).await? == Write::Done {
            return Ok(true);
        }
    }
    Err("others kept adding to the list".into())
}

/// How long a look has to send what it took on. One that died is over by
/// then, and the next look sends it.
const SENDING_SECS: i64 = 300;

fn as_text(list: &[Next]) -> Result<String, String> {
    match list.is_empty() {
        true => Ok(String::new()),
        false => serde_json::to_string(list).map_err(|e| e.to_string()),
    }
}

/// Sends what waited for a working round, or for the person who had the
/// run. Each message leaves the list only once a queue has it, and is first
/// marked as being sent: of two looks at once, one sends it. One that brings
/// its fix back goes alone, and only once the run is `idle`. The next step of
/// a comment's round goes before other comments. Whether any of `what` was
/// there.
async fn release_next(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    idle: bool,
    what: Steps,
) -> Result<bool, String> {
    let t = tables(state);
    let read = || super::land::read_text(state, team, run_id, NEXT_FIELD);
    let mut mine: Option<(Vec<Next>, bool)> = None;
    for _ in 0..SWAPS {
        let raw = read().await?;
        let mut list: Vec<Next> = serde_json::from_str(&raw).unwrap_or_default();
        if list.is_empty() {
            return Ok(false);
        }
        let now = super::now();
        let mut took = Vec::new();
        let free = |n: &Next| now >= n.sending + SENDING_SECS;
        let what = match what {
            Steps::All if list.iter().any(|n| n.is(Steps::Comments)) => Steps::Comments,
            what => what,
        };
        let some = what != Steps::All;
        for n in list.iter_mut().filter(|n| some && n.is(what) && free(n)) {
            n.sending = now;
            took.push(n.clone());
        }
        let plain = some || list.iter().any(|n| n.fix.is_none() && free(n));
        if let (false, true, Some(n)) = (plain, idle, list.iter_mut().find(|n| free(n))) {
            n.sending = now;
            took.push(n.clone());
        }
        let rest = |n: &Next| !some && n.fix.is_none() && free(n);
        for n in list.iter_mut().filter(|n| rest(n)) {
            n.sending = now;
            took.push(n.clone());
        }
        if took.is_empty() && some && !list.iter().any(|n| n.is(what)) {
            return Ok(false);
        }
        if took.is_empty() {
            return Err("another look is sending what waited".into());
        }
        let to = as_text(&list)?;
        if t.swap_text(team, run_id, NEXT_FIELD, &raw, &to).await? == Write::Done {
            mine = Some((took, some));
            break;
        }
    }
    let (mine, some) = mine.ok_or("others kept adding to the list")?;
    let (mut sent, mut later) = (0, false);
    for n in &mine {
        let delay = (5 + 10 * sent as i32).min(MAX_DELAY);
        let goes = match &n.fix {
            None => true,
            Some(fix) => match waits_for(state, team, run_id, fix).await {
                Ok(Ready::Yes) => true,
                Ok(Ready::Over) => {
                    sent += 1;
                    continue;
                }
                Ok(Ready::NotYet) => {
                    later = true;
                    false
                }
                Err(e) => {
                    warn!(run_id, error = %e, "Local runs: an ended round's fix wasn't put back yet");
                    false
                }
            },
        };
        if !goes || !resend(state, &n.message, delay).await {
            break;
        }
        sent += 1;
    }
    let (gone, refused) = mine.split_at(sent);
    let same = |a: &Next, b: &Next| a.message == b.message && a.fix == b.fix;
    for _ in 0..SWAPS {
        let raw = read().await?;
        let mut left: Vec<Next> = serde_json::from_str(&raw).unwrap_or_default();
        left.retain(|n| !gone.iter().any(|g| same(g, n)));
        for n in left
            .iter_mut()
            .filter(|n| refused.iter().any(|g| same(g, n)))
        {
            n.sending = 0;
        }
        let to = as_text(&left)?;
        if t.swap_text(team, run_id, NEXT_FIELD, &raw, &to).await? == Write::Done {
            let secs = match later {
                true => MAX_DELAY.into(),
                false => LOOK_SECS,
            };
            // The rest comes once what went has gone on.
            let rest_waits = later || (some && refused.is_empty());
            return match left.is_empty() {
                true => Ok(true),
                false if rest_waits && look_again(state, team, run_id, 0, secs).await => Ok(true),
                false => Err("not all that waited could be sent".into()),
            };
        }
    }
    Err("others kept adding to the list".into())
}

/// The queue's longest delay, in seconds.
const MAX_DELAY: i32 = 900;
/// How often a run whose step works is looked at for what waits.
const LOOK_SECS: i64 = 180;

/// Sends what waited for the run's person once the run has gone on and no
/// step of it works: a comment never starts a round beside the step. Until
/// then the run is looked at again.
pub(crate) async fn release_waiting(
    state: &WorkerState,
    team: &str,
    run_id: &str,
) -> Result<(), String> {
    use common::run_status::{PENDING, QUEUED, RUNNING};
    if super::land::read_text(state, team, run_id, NEXT_FIELD)
        .await?
        .is_empty()
    {
        return Ok(());
    }
    let Some(rec) = tables(state).run_local(team, run_id).await? else {
        return Ok(());
    };
    // It comes when they give the run back.
    if with_person(&rec) {
        return Ok(());
    }
    // Or when the team's token limit allows it: the limit's wake looks here
    // again, and the run it woke may not have begun yet.
    match crate::passes::token_room::waits(state, team, run_id).await? {
        Some(true) => {
            return match look_again(state, team, run_id, rec.round, LOOK_SECS).await {
                true => Ok(()),
                false => Err("the next look couldn't be queued".into()),
            }
        }
        Some(false) => return Ok(()),
        None => {}
    }
    // Or when the finished work has landed: whoever lands it looks here.
    if let Some(m) = rec.landing.as_ref().filter(|_| landing::on_its_way(&rec)) {
        return tell_not_landed(state, team, run_id, m, &rec.status).await;
    }
    // Or when a parked fix or an earlier comment has gone on: another comment
    // never takes its branch. What has those go on may be kept here too.
    let working = [PENDING, QUEUED, RUNNING].contains(&rec.status.as_str());
    let item = crate::passes::token_room::run_item(state, team, run_id).await?;
    let fix_first = crate::passes::round::a_fix_goes_first(&item);
    let comment_first = a_comment_goes_first(&item);
    if !working && (fix_first || comment_first) {
        let what = match fix_first {
            true => Steps::Resumes,
            false => Steps::Comments,
        };
        // With something left it has queued the next look.
        if release_next(state, team, run_id, false, what).await? {
            return Ok(());
        }
        if fix_first {
            nudge_the_fix(state, team, run_id, &item).await?;
        }
    }
    if working || fix_first || comment_first {
        return match look_again(state, team, run_id, rec.round, LOOK_SECS).await {
            true => Ok(()),
            false => Err("the next look couldn't be queued".into()),
        };
    }
    let sent = release_next(state, team, run_id, true, Steps::All).await;
    sent.map(|_| ())
}

/// When a parked fix was last sent on by a look, in seconds.
const NUDGED_FIELD: &str = "local_fix_nudged_at";
/// How long a parked fix sits idle before a look sends it on. A message for
/// it that waits longer than this in the queue is noted on the run.
const FIX_IDLE_SECS: i64 = 300;

/// Sends a parked fix on that nothing else has go on: its own message was
/// lost. Never beside a working step, nor while a message for it is due.
async fn nudge_the_fix(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> Result<(), String> {
    use common::ci_watch::DUE_FIELD;
    let now = super::now();
    let text = |k: &str| item.get(k).and_then(|v| v.as_s().ok());
    let number = |k: &str| {
        let n = item.get(k).and_then(|v| v.as_n().ok());
        n.and_then(|n| n.parse::<i64>().ok()).unwrap_or(0)
    };
    let last = text("updated_at").and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok());
    let idle = last.is_some_and(|t| t.timestamp() + FIX_IDLE_SECS < now);
    let due = number(DUE_FIELD) + FIX_IDLE_SECS > now;
    if !idle || due || text("github_wait").is_some_and(|w| !w.is_empty()) {
        return Ok(());
    }
    let mine = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression("SET #at = :now")
        .condition_expression(
            "#s = :waits AND (attribute_not_exists(#at) OR #at < :idle) \
             AND (attribute_not_exists(writer_until) OR writer_until < :now)",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#at", NUDGED_FIELD)
        .expression_attribute_values(":waits", s(common::run_status::AWAITING_CI))
        .expression_attribute_values(":now", n(now))
        .expression_attribute_values(":idle", n(now - FIX_IDLE_SECS))
        .send()
        .await;
    match mine {
        Ok(_) => {}
        Err(e) if common::run_fail::is_condition_failed(&e) => return Ok(()),
        Err(e) => return Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
    }
    let again = common::messages::ResumeMessage {
        team_id: team.to_string(),
        run_id: run_id.to_string(),
        installation_id: number("installation_id").max(0) as u64,
        ..Default::default()
    };
    match crate::passes::resume::resume_round(state, &again, 0).await {
        true => {
            info!(run_id, "Local runs: a parked fix that sat idle is sent on");
            Ok(())
        }
        false => Err("the parked fix couldn't be sent on".into()),
    }
}

/// Whether a run can go on with a fix that waited.
enum Ready {
    Yes,
    /// Something of the run still works, or its person has to go on with it
    /// first.
    NotYet,
    /// The run or its pull request is over, and the fix with it.
    Over,
}

/// Has the run wait for CI with `fix` as its parked round, as a resume finds
/// it. An unfinished round waits for its person: nothing is put over it.
async fn waits_for(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    (kind, text): &Fix,
) -> Result<Ready, String> {
    use common::run_round::{Kind, Round, FIELD, INCOMPLETE_FIELD};
    use common::run_status::{ended_by_person, AWAITING_CI, COMPLETED, FAILED, OVER};
    let (kind, scoped) = match kind {
        RoundKind::ReviewFix => (Kind::ReviewFix, true),
        RoundKind::Conflict => (Kind::Conflict, true),
        RoundKind::HumanReview => (Kind::Feedback, false),
        _ => (Kind::CiFix, true),
    };
    let round = Round::start(kind, 1, "", text, scoped, chrono::Utc::now()).parked(false);
    let waits = common::run_ending::Working::AwaitingCi;
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression(
            "SET #s = :waits, current_pass = :waits, status_run_id = :sri, updated_at = :t, #round = :round REMOVE error_message, failed_pass",
        )
        // A comment's round works while the run still says that it ended: it has
        // the writer's slot, or a branch for its work.
        .condition_expression(
            "(attribute_not_exists(#round) OR (#round.wip_branch = :open AND (#s IN (:completed, :failed) OR #round.feedback = :text))) \
             AND #s IN (:waits, :completed, :failed) \
             AND (attribute_not_exists(writer_until) OR writer_until < :now) \
             AND attribute_not_exists(#inc) AND (attribute_not_exists(pr_outcome) OR pr_outcome = :open)",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#round", FIELD)
        .expression_attribute_names("#inc", INCOMPLETE_FIELD)
        .expression_attribute_values(":waits", s(AWAITING_CI))
        .expression_attribute_values(":completed", s(COMPLETED))
        .expression_attribute_values(":failed", s(FAILED))
        .expression_attribute_values(":open", s(""))
        .expression_attribute_values(":now", n(super::now()))
        .expression_attribute_values(":text", s(&round.feedback))
        .expression_attribute_values(":round", round.to_attr())
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(waits, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    match r {
        Ok(_) => return Ok(Ready::Yes),
        Err(e)
            if e.as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception()) => {}
        Err(e) => return Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
    }
    let status = super::land::read_text(state, team, run_id, "status").await?;
    let over = super::land::read_text(state, team, run_id, "pr_outcome").await?;
    let run_over = OVER.contains(&status.as_str()) || ended_by_person(&status);
    match !over.is_empty() || run_over {
        true => Ok(Ready::Over),
        false => Ok(Ready::NotYet),
    }
}

/// [`release_waiting`], tried again by itself when it fails: by another
/// look, or by the message being handled when that isn't queued either.
pub(crate) async fn release_or_later(state: &WorkerState, team: &str, run_id: &str, round: u32) {
    if let Err(e) = release_waiting(state, team, run_id).await {
        warn!(run_id, error = %e, "Local runs: what waited for the run comes later");
        look_soon(state, team, run_id, round).await;
    }
}

/// Another look in a minute. When it can't be queued, the message being
/// handled comes again instead (`comes_back`).
pub(crate) async fn look_soon(state: &WorkerState, team: &str, run_id: &str, round: u32) {
    if !look_again(state, team, run_id, round, 60).await {
        let e = NotKept::new("the next look couldn't be queued");
        warn!(run_id, error = %e, "Local runs: this message comes again");
    }
}

/// Queues another look at what waits; whether the queue has it.
async fn look_again(state: &WorkerState, team: &str, run_id: &str, round: u32, secs: i64) -> bool {
    let tick = common::local_runs::TickMessage {
        team_id: team.to_string(),
        run_id: run_id.to_string(),
        round,
        tick: common::local_runs::Tick::GivenBack,
    };
    super::send_tick(state, &tick, secs).await
}

/// Queues a kept message again; whether the queue has it. One nobody can
/// read any more is done with.
async fn resend(state: &WorkerState, m: &serde_json::Value, delay: i32) -> bool {
    let Ok(m) = serde_json::from_value::<WorkerMessage>(m.clone()) else {
        return true;
    };
    match &m {
        WorkerMessage::Resume(m) => {
            crate::passes::resume::resume_round(state, m, delay.max(0) as u64).await
        }
        WorkerMessage::Feedback(m) => {
            crate::passes::feedback::feedback_again(state, m, delay).await
        }
        _ => true,
    }
}

/// The pull request's line for a follow-up the cloud runs instead of the
/// machine it started on, and the run's note.
async fn note_cloud(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    rec: &common::local_runs::store::RunRecord,
    reason: RouteReason,
    what: &str,
) {
    let who = first_name(&rec.person_name);
    let round = rec.round.max(super::hand_off::FIRST_ROUND) + 1;
    let line = follow::round_line(round, Place::Cloud(Some(reason)), &who, what);
    record_pr_line(state, team, run_id, "", "", &line).await;
}

fn first_name(full: &str) -> String {
    full.split_whitespace()
        .next()
        .map(str::to_string)
        .unwrap_or_else(|| "the assignee".to_string())
}

/// Adds a round's line to the pull request's review fixes section.
pub(crate) async fn record_pr_line(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    commit: &str,
    headline: &str,
    line: &str,
) {
    let t = tables(state);
    let Ok(Some(ticket)) = t
        .blob::<TicketMessage>(&Tables::blob_key(team, run_id, 0, "ticket"))
        .await
    else {
        return;
    };
    let pr = run_number(state, team, run_id, "pr_number").await;
    if pr == 0 {
        return;
    }
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        ticket.installation_id,
        &state.http,
    ) else {
        return;
    };
    let r = crate::passes::review_fix::evidence::Round {
        date: chrono::Utc::now().format("%Y-%m-%d").to_string(),
        commit: commit.chars().take(7).collect(),
        headline: headline.to_string(),
        lines: vec![line.to_string()],
    };
    crate::passes::review_fix::record_round(
        &github,
        &ticket.repo_owner,
        &ticket.repo_name,
        u64::from(pr),
        &r,
    )
    .await;
}

/// The merge-status comment's item while a follow-up of the run behind
/// pull request `number` is on, or waits for, the person's machine. What
/// can't be read is an error, never "no follow-up".
pub(crate) async fn merge_status_line(
    state: &WorkerState,
    team: &str,
    owner: &str,
    repo: &str,
    number: u64,
) -> Result<Option<String>, String> {
    let unread = |e: String| {
        tracing::warn!(team, number, error = %e, "The follow-up of a pull request couldn't be read");
        "couldn't read whether a follow-up works on this pull request".to_string()
    };
    let run = crate::passes::review_pr::run_by_pr(state, team, owner, repo, number).await;
    let Some(run_id) = run.map_err(unread)? else {
        return Ok(None);
    };
    let t = tables(state);
    let rec = t.run_local(team, &run_id).await.map_err(unread)?;
    let Some(rec) = rec.filter(|r| !r.person.is_empty()) else {
        return Ok(None);
    };
    let w = t.work(team, &rec.person, &run_id).await.map_err(unread)?;
    Ok(w.filter(|w| w.follow_up).map(|w| {
        let working = matches!(w.state.as_str(), "claimed" | "offered");
        follow::merge_status_line(w.kind(), &first_name(&rec.person_name), working)
    }))
}

/// A follow-up of a run that started on the person's machine goes to the
/// cloud: they hear its cause, and where it is fixed.
async fn tell_cloud_round(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    person: &str,
    rec: &common::local_runs::store::RunRecord,
    kind: RoundKind,
) {
    use common::local_runs::api::machines::Moment;
    let (moment, words) = match kind {
        // Nothing for them to do: the run's log says it.
        RoundKind::Conflict => return,
        RoundKind::CiFix => (Moment::CiFailed, "ci_failed_cloud"),
        _ => (Moment::ReviewFindings, "review_findings_cloud"),
    };
    super::notice(
        state,
        team,
        person,
        moment,
        words,
        &rec.ticket_key,
        run_id,
        rec.round + 1,
        rec.lease.epoch,
    )
    .await;
}

async fn run_number(state: &WorkerState, team: &str, run: &str, field: &str) -> u32 {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .projection_expression("#f")
        .expression_attribute_names("#f", field)
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| {
            i.get(field)
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

/// The last line [`to_cloud`] said.
const CLOUD_LINE: &str = "local_cloud_line";

/// The machine didn't take the round (or its landing failed): the cloud
/// runs it, from the messages that started it (one for each trigger
/// joined into the round), for `reason`. The pull request says where and
/// why in the round's line.
///
/// Whether anything went; `Err` when it didn't and can be tried again. What
/// it says is said once, however often it is tried.
pub(crate) async fn to_cloud(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    reason: RouteReason,
) -> Result<bool, String> {
    let t = tables(state);
    let Some(rec) = t.run_local(team, run_id).await? else {
        return Ok(false);
    };
    let _ = t
        .set_run(team, run_id, &[("local_fix_pending", s("cloud"))])
        .await;
    let who = first_name(&rec.person_name);
    let what = super::land::rec_text(state, team, run_id, WHAT_FIELD).await;
    let line = follow::round_line(rec.round, Place::Cloud(Some(reason)), &who, &what);
    if crate::passes::add_progress_note_once(state, team, run_id, CLOUD_LINE, &line).await {
        record_pr_line(state, team, run_id, "", "", &line).await;
    }
    // What its machine sent of it first: the cloud goes on from there.
    // The round goes whether or not that could be put there.
    super::sent_work::before_the_cloud(state, &t, team, &rec).await;
    // Until it went, the move's lease stays: the move is asked for again, and
    // nothing takes the round's place.
    let moves = rec.lease.holder == landing::MOVER;
    if moves {
        let mine = t.renew(team, run_id, landing::MOVER, rec.lease.epoch, super::now());
        if mine.await? == Write::Refused {
            return Err("something else moves the round now".into());
        }
    }
    let sent = send_round(state, &t, team, run_id, rec.round).await?;
    move_over(&t, team, run_id, &rec).await;
    release_after_fix(state, team, run_id, rec.round).await;
    Ok(sent)
}

/// The round `rec` moved for is sent: its mover's lease is over, unless
/// finished work is still on its way with it.
pub(super) async fn move_over(t: &Tables, team: &str, run_id: &str, rec: &RunRecord) {
    if rec.lease.holder == landing::MOVER && rec.landing.is_none() {
        super::land::end_as(t, team, run_id, (landing::MOVER, rec.lease.epoch), &[]).await;
    }
}

/// Sends what a fix round started from to the cloud. `Ok(false)` when that is
/// gone, `Err` when it couldn't be read or nothing of it was sent.
pub(crate) async fn send_round(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    run_id: &str,
    round: u32,
) -> Result<bool, String> {
    let parts: Option<Parts> = t
        .blob(&Tables::blob_key(team, run_id, round, "parts"))
        .await?;
    let messages = match parts {
        Some(p) if !p.messages.is_empty() => p.messages,
        _ => t
            .blob::<serde_json::Value>(&Tables::blob_key(team, run_id, round, "message"))
            .await?
            .into_iter()
            .collect(),
    };
    if messages.is_empty() {
        warn!(
            run_id,
            "Local runs: the round's message is gone; the next event runs it"
        );
        return Ok(false);
    }
    // The first runs now; a joined one after it, so they don't race.
    let mut sent = false;
    for (i, m) in messages.iter().enumerate() {
        let delay = 5 + 60 * i as i32;
        match serde_json::from_value::<WorkerMessage>(m.clone()) {
            Ok(WorkerMessage::Resume(m)) => {
                // A resume only takes a run that waits for CI, and a
                // give-back left this one running.
                if let Err(e) = wait_for_ci(state, team, run_id).await {
                    warn!(run_id, error = %e, "Local runs: the round's run wasn't set to wait");
                    continue;
                }
                sent |= crate::passes::resume::resume_round(state, &m, delay as u64).await;
            }
            Ok(WorkerMessage::Feedback(m)) => {
                sent |= crate::passes::feedback::feedback_again(state, &m, delay).await;
            }
            _ => {}
        }
    }
    match sent {
        true => Ok(true),
        false => Err(super::tick::NOT_SENT.into()),
    }
}

/// The run waits for CI again, when it was left running with nobody on it.
async fn wait_for_ci(state: &WorkerState, team: &str, run_id: &str) -> Result<(), String> {
    use common::run_status::EndedValues;
    let waits = common::run_ending::Working::AwaitingCi;
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression("SET #s = :waits, status_run_id = :sri, updated_at = :t")
        .condition_expression(format!(
            "#s = :running AND {}",
            common::run_status::not_ended("#s")
        ))
        .ended_values()
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":waits", s(common::run_status::AWAITING_CI))
        .expression_attribute_values(":running", s(common::run_status::RUNNING))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(waits, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    match r {
        Ok(_) => Ok(()),
        // It waits already, or it has ended and the resume leaves it.
        Err(e)
            if e.as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception()) =>
        {
            Ok(())
        }
        Err(e) => Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
    }
}

/// The run's line for a round a machine landed.
pub(crate) fn machine_line(round: u32, person: &str, what: &str) -> String {
    format!("Round {round}, on {person}'s machine: {what}.")
}

pub(crate) async fn note_round(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    round: u32,
    person: &str,
    what: &str,
) {
    crate::passes::add_progress_note(state, team, run_id, &machine_line(round, person, what)).await;
}

/// A round a machine landed: its line in the pull request
/// ("Round 2, on Dana's machine: CI fix."), and what waited for it starts.
pub(crate) async fn landed(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    round: u32,
    person: &str,
    commit: &str,
    headline: &str,
) {
    let ids = asked_in(state, team, run_id, round).await;
    crate::passes::words::answered(state, team, run_id, &ids).await;
    let what = super::land::rec_text(state, team, run_id, WHAT_FIELD).await;
    if !commit.is_empty() {
        let line = follow::round_line(round, Place::Machine, &first_name(person), &what);
        // The machine's evidence, said after the where-and-why.
        let items = super::evidence::round_evidence(&tables(state), team, run_id, round).await;
        let line = super::evidence::with_clause(&line, &items, person);
        record_pr_line(state, team, run_id, commit, headline, &line).await;
    }
    release_after_fix(state, team, run_id, round).await;
}

/// The requests round `round` was started with, one round for all of them.
async fn asked_in(state: &WorkerState, team: &str, run_id: &str, round: u32) -> Vec<String> {
    let key = Tables::blob_key(team, run_id, round, "parts");
    let parts: Parts = match tables(state).blob(&key).await {
        Ok(parts) => parts.unwrap_or_default(),
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: what the round was asked couldn't be read");
            return Vec::new();
        }
    };
    let mut ids = Vec::new();
    for m in parts.messages {
        if let Ok(WorkerMessage::Feedback(m)) = serde_json::from_value(m) {
            ids.extend(m.asked);
        }
    }
    ids
}

/// What waited for a fix round comes right after it: those rounds take the
/// run's writer slot in turn.
pub(super) async fn release_after_fix(state: &WorkerState, team: &str, run_id: &str, round: u32) {
    if let Err(e) = release_next(state, team, run_id, false, Steps::All).await {
        warn!(run_id, error = %e, "Local runs: what waited for the round comes later");
        look_soon(state, team, run_id, round).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chosen_machine_stands_in_for_the_ci_row_once() {
        let r = common::local_runs::team_route::machine_route("dev-sam", "Alex Kim");
        assert_eq!(
            chosen_machine(&r),
            Some(super::super::team::CiRow {
                device: "dev-sam".into(),
                by: "Alex Kim".into(),
                by_id: String::new(),
            })
        );
        assert_eq!(chosen_machine("cloud"), None);
        assert_eq!(chosen_machine("local"), None);
        assert_eq!(chosen_machine(""), None);
    }

    #[test]
    fn the_daily_cap_counts_rounds_on_both_executors() {
        assert_eq!(today_count("2026-12-15", "2026-12-15", 2), 2);
        assert_eq!(today_count("2026-12-14", "2026-12-15", 2), 0);
        assert_eq!(today_count("", "2026-12-15", 0), 0);
        // Two on the machine and one in the cloud is the PR's third round.
        let p = common::local_runs::api::policy::LocalRunsPolicy::default();
        assert_eq!(
            follow::rounds_today(today_count("d", "d", 2), today_count("d", "d", 1)),
            p.max_fix_rounds_per_pr_day
        );
        assert!(counts_toward_cap(RoundKind::CiFix));
        assert!(counts_toward_cap(RoundKind::ReviewFix));
        assert!(counts_toward_cap(RoundKind::HumanReview));
        assert!(!counts_toward_cap(RoundKind::Answer));
        assert!(!counts_toward_cap(RoundKind::Continue));
    }

    #[test]
    fn mechanical_rounds_never_reach_a_machine() {
        use common::run_round::Kind;
        assert_eq!(kind_of(Kind::Conflict, false), None);
        assert_eq!(kind_of(Kind::CiFix, false), Some(RoundKind::CiFix));
        assert_eq!(kind_of(Kind::Feedback, true), Some(RoundKind::HumanReview));
        assert_eq!(kind_of(Kind::ReviewFix, false), Some(RoundKind::ReviewFix));
        let p = common::local_runs::api::policy::LocalRunsPolicy::default();
        assert!(common::local_runs::fix_router::cloud_reason(
            Round::Conflict,
            &p,
            common::local_runs::api::machines::FixChoice::Always,
            &FixInput::default()
        )
        .is_some());
    }

    #[test]
    fn the_round_lines_name_the_person() {
        assert_eq!(
            machine_line(2, "Priya Raman", "3 files"),
            "Round 2, on Priya Raman's machine: 3 files."
        );
        assert_eq!(first_name("Dana Ortiz"), "Dana");
        assert_eq!(first_name(""), "the assignee");
    }

    #[test]
    fn a_rounds_parts_keep_every_trigger_and_message() {
        let p = Parts {
            sources: vec![
                (RoundKind::CiFix, FixSource::text("FAIL a.test.ts")),
                (RoundKind::HumanReview, FixSource::text("Rename x")),
            ],
            messages: vec![],
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: Parts = serde_json::from_str(&json).unwrap();
        assert_eq!(back.sources.len(), 2);
        assert_eq!(back.sources[1].0, RoundKind::HumanReview);
    }
}
