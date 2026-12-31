//! The auto-merge gate's per-PR record, shared by the worker (which runs the
//! gate) and the gateway (which re-arms it on GitHub events).
//!
//! One record per PR (`pk` = team id, `sk` = [`record_sk`]) holds the gate's
//! state, the head it is bound to, the current arming (`chain_id`), the id of
//! the PR's one status comment, and when deploy labels were added. The
//! gateway reads it to decide whether an event should wake the gate. The
//! worker writes the gate's progress; a person's stop or re-arm (a PR comment
//! or the dashboard, both through the gateway) writes only the stop fields,
//! the audit log and a new chain id, through [`stop`] and [`rearm`].
//!
//! A stop is sticky: no CI run, review or push wakes a stopped gate, and an
//! arming (the review of a new commit) finds it stopped and leaves it so.
//! Only a person clears it, and a re-arm never merges by itself: the gate
//! evaluates again from scratch (CoderHelm's approval on the current head,
//! people's approvals, CI).

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use std::collections::HashMap;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Sort-key prefix of every gate record.
pub const SK_PREFIX: &str = "MERGEGATE#";

/// Settings-table sort key of a PR's gate record (pk = team id).
pub fn record_sk(owner: &str, repo: &str, pr: u64) -> String {
    format!("{SK_PREFIX}{owner}/{repo}#{pr:06}")
}

/// Both keys are not in yet (CoderHelm's approval, a person's approval).
/// Waits for a review event; never polls.
pub const STATE_WAITING_APPROVAL: &str = "waiting_approval";
/// Both keys are in; CI is still running. Polls (bounded) and wakes on a
/// completed check suite.
pub const STATE_WAITING_CI: &str = "waiting_ci";
/// CI finished with failures. Wakes when a check suite completes again (a
/// re-run) or on a new commit.
pub const STATE_BLOCKED_CI: &str = "blocked_ci";
/// GitHub refused the merge (branch protection, a conflict).
pub const STATE_DECLINED: &str = "declined";
/// Stopped polling after its window, or after errors kept failing. Any CI or
/// review event re-arms it.
pub const STATE_PAUSED: &str = "paused";
pub const STATE_MERGED: &str = "merged";
pub const STATE_CLOSED: &str = "closed";
/// A new commit arrived; the review of that commit re-arms the gate.
pub const STATE_HEAD_MOVED: &str = "head_moved";
/// The PR conflicts with its base. The gate stops: no poll, no completed
/// check suite and no repeated status edit can clear a conflict. CoderHelm
/// updates its own PR's branch once (a resumable round on the run); the
/// review of the new commit re-arms the gate. Otherwise a person resolves it.
pub const STATE_CONFLICT: &str = "conflict";
/// A Navigator deploy rule holds the merge: the ticket this pull request is for
/// goes after another ticket's deploy, and that deploy is not met or not
/// known. Nothing is wrong with the pull request; CoderHelm merges it when
/// the deploy lands, and says what it waits on.
pub const STATE_HELD_DEPLOY_ORDER: &str = "held_deploy_order";
/// A person stopped auto-merge (a PR comment or the dashboard). Nothing
/// wakes it, not CI, a review or a new commit; only a person re-arms it.
pub const STATE_STOPPED: &str = "stopped";

/// Whether GitHub's reading of a pull request is a merge conflict with its
/// base: `mergeable` false with `mergeable_state` "dirty". Branch protection
/// and checks GitHub still counts as missing are "blocked", not a conflict.
pub fn is_conflict(pr: &serde_json::Value) -> bool {
    pr["mergeable_state"].as_str() == Some("dirty") && pr["mergeable"].as_bool() != Some(true)
}

/// Where a pull request's head stands against its base branch's tip, right
/// before CoderHelm merges it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BaseStanding {
    /// The head contains the base's tip: its checks ran on what lands.
    Current,
    /// The base has commits the head lacks. The head's green checks ran
    /// against an older base, so they say nothing about the merged result:
    /// two pull requests can each pass and still break the base together.
    Moved,
}

/// Pure: GitHub's comparison status of the head against the base branch
/// (`compare/{base}...{head}`). "ahead" and "identical" are current;
/// "behind" and "diverged" mean the base moved. Anything else is unknown,
/// and an unknown standing never merges.
pub fn base_standing(compare_status: &str) -> Option<BaseStanding> {
    match compare_status {
        "ahead" | "identical" => Some(BaseStanding::Current),
        "behind" | "diverged" => Some(BaseStanding::Moved),
        _ => None,
    }
}

/// Should a completed check suite on the gate's head re-arm it? Only while
/// the gate is waiting on (or was stopped by) CI or GitHub's merge rules.
pub fn wakes_on_ci(state: &str) -> bool {
    matches!(
        state,
        STATE_WAITING_CI | STATE_BLOCKED_CI | STATE_DECLINED | STATE_PAUSED
    )
}

/// Should a review event (an approval, a dismissal, a new review) on the
/// gate's head re-arm it? Any state that is not final: an approval can
/// complete the keys, and a dismissal or a request for changes must withdraw
/// one at once (the gate then shows it and never merges on it).
pub fn wakes_on_review(state: &str) -> bool {
    !matches!(
        state,
        STATE_MERGED | STATE_CLOSED | STATE_HEAD_MOVED | STATE_STOPPED
    )
}

// ─── Waking on CI from any app, and the sweep ───────────────────────────────

/// Why an arming is a wake (`AwaitMergeMessage::wake`): CI finished on the
/// head, the sweep found the PR approved and green, or a repeat delivery of
/// a review CoderHelm already did.
pub const WAKE_CI: &str = "ci";
pub const WAKE_SWEEP: &str = "sweep";
pub const WAKE_REVIEW: &str = "review";

/// One wake collapses every CI completion on a head inside this window
/// (dozens of check runs finish together), so two events at once evaluate
/// the gate once.
pub const WAKE_WINDOW_SECS: u64 = 30;
/// A wake reaches the worker this long after its claim, never sooner than
/// the window closes: it reads every completion the window collapsed.
pub const WAKE_DELAY_SECS: i32 = 30;
/// A gate still bound to a head and polling it (its state written within
/// this long) reads CI on its own: a wake for that head adds nothing.
pub const LIVE_CHAIN_SECS: i64 = 270;
/// The sweep looks only at a gate nothing has touched for this long: longer
/// than any poll or people re-check delay, so a live chain is never in it.
pub const SWEEP_IDLE_SECS: i64 = 20 * 60;
/// The sweep wakes a head once in this long (the gate record's lifetime):
/// it never loops on a PR the gate then declines.
pub const SWEEP_CLAIM_SECS: u64 = 30 * 86_400;
/// How long one merge attempt on a head holds off another tick's.
pub const MERGE_CLAIM_SECS: u64 = 120;

/// Claim of one wake window for a head.
pub fn wake_claim_sk(owner: &str, repo: &str, pr: u64, head: &str) -> String {
    format!("MERGEGATEWAKE#{owner}/{repo}#{pr:06}#{head}")
}

/// Claim of the sweep's one wake for a head.
pub fn sweep_claim_sk(owner: &str, repo: &str, pr: u64, head: &str) -> String {
    format!("MERGEGATESWEPT#{owner}/{repo}#{pr:06}#{head}")
}

/// Claim of one merge attempt on a head.
pub fn merge_claim_sk(owner: &str, repo: &str, pr: u64, head: &str) -> String {
    format!("MERGEGATEMERGE#{owner}/{repo}#{pr:06}#{head}")
}

/// Pure: `owner`, `repo` and the PR number of a gate record's sort key.
pub fn parse_record_sk(sk: &str) -> Option<(String, String, u64)> {
    let rest = sk.strip_prefix(SK_PREFIX)?;
    let (repo, pr) = rest.rsplit_once('#')?;
    let (owner, name) = repo.split_once('/')?;
    let pr: u64 = pr.parse().ok()?;
    (!owner.is_empty() && !name.is_empty() && pr > 0).then(|| (owner.into(), name.into(), pr))
}

/// What a CI completion on `event_head` does to a PR's gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CiWake {
    /// The gate waits on CI for this head: wake it.
    Wake,
    /// Wake it only when CoderHelm's verdict for this head is APPROVE: the
    /// gate was left waiting for that approval, or bound to another head
    /// (its review's arming ran before the head moved to it, or a repeat
    /// delivery of the review dropped the arming).
    IfApproved,
    /// Never: finished, stopped by a person, or a conflict CI can't clear.
    Leave,
}

/// Pure: a completed check run, check suite, commit status or workflow run
/// on `event_head`, from any app, against the PR's gate record. Waking is
/// only ever a re-evaluation: the gate itself merges only on CoderHelm's
/// approval of the exact head and every check passed.
pub fn ci_wake(record_state: &str, record_head: &str, stopped: bool, event_head: &str) -> CiWake {
    if event_head.is_empty()
        || stopped
        || matches!(record_state, STATE_MERGED | STATE_CLOSED | STATE_STOPPED)
    {
        return CiWake::Leave;
    }
    if record_head == event_head {
        if wakes_on_ci(record_state) {
            return CiWake::Wake;
        }
        if record_state == STATE_CONFLICT {
            return CiWake::Leave;
        }
    }
    CiWake::IfApproved
}

/// Pure: may a wake start a new chain? Not while a chain on the same head
/// is polling CI: it reads the completion on its own next poll.
pub fn wake_starts(record_state: &str, record_head: &str, msg_head: &str, idle_secs: i64) -> bool {
    !(record_state == STATE_WAITING_CI && record_head == msg_head && idle_secs < LIVE_CHAIN_SECS)
}

/// Pure: does the sweep look at this gate record? Every gate still open and
/// idle; a person's stop, a conflict and a finished PR are left as they are.
pub fn sweep_looks(record_state: &str, stopped: bool, idle_secs: i64) -> bool {
    !stopped
        && !matches!(
            record_state,
            STATE_MERGED | STATE_CLOSED | STATE_STOPPED | STATE_CONFLICT
        )
        && idle_secs >= SWEEP_IDLE_SECS
}

/// Pure: does the sweep wake the gate on the PR's current head? Only an
/// open PR that CoderHelm approved at that head and whose every check passed.
pub fn sweep_wakes(open: bool, verdict_at_head: Option<&str>, ci_green: bool) -> bool {
    open && verdict_at_head == Some("APPROVE") && ci_green
}

/// Epoch seconds a gate record was last touched: its arming or its last
/// state write, whichever is later.
pub fn last_touched(item: &HashMap<String, AttributeValue>) -> i64 {
    let armed = item
        .get("armed_at")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<i64>().ok())
        .unwrap_or(0);
    let updated = item
        .get("updated_at")
        .and_then(|v| v.as_s().ok())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.timestamp())
        .unwrap_or(0);
    armed.max(updated)
}

/// What a wake is sent with, from the gate record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeTarget {
    pub base_branch: String,
    pub self_authored: bool,
}

/// CI finished on `head` for this PR (any app's check run, check suite,
/// commit status or workflow run): should the gate be woken? Reads the
/// gate record (no record: auto-merge never armed, nothing to do), applies
/// [`ci_wake`], reads CoderHelm's verdict when that depends on it, and takes
/// the head's wake window ([`wake_claim_sk`]), so a burst of completions
/// wakes it once. `Some` = send one wake, [`WAKE_DELAY_SECS`] from now.
#[allow(clippy::too_many_arguments)]
pub async fn wake_on_ci(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
    head: &str,
) -> Result<Option<WakeTarget>, BoxError> {
    if pr == 0 || head.is_empty() {
        return Ok(None);
    }
    let item = read(dynamo, table, team_id, &record_sk(owner, repo, pr)).await?;
    if item.is_empty() {
        return Ok(None);
    }
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    match ci_wake(
        &state_of(&item),
        &text("head_sha"),
        stopped(&item).is_some(),
        head,
    ) {
        CiWake::Leave => return Ok(None),
        CiWake::Wake => {}
        CiWake::IfApproved => {
            let verdict =
                bot_verdict_at_head(dynamo, table, team_id, owner, repo, pr, head).await?;
            if verdict.as_deref() != Some("APPROVE") {
                return Ok(None);
            }
        }
    }
    let claim = crate::claim::claim(
        dynamo,
        table,
        team_id,
        &wake_claim_sk(owner, repo, pr, head),
        WAKE_WINDOW_SECS,
    )
    .await;
    if !claim.won_or_failed_open() {
        return Ok(None);
    }
    Ok(Some(WakeTarget {
        base_branch: text("base_branch"),
        self_authored: item
            .get("self_authored")
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false),
    }))
}

/// Icons of the status comment's checklist lines (done, waiting, blocked).
pub const ICON_DONE: &str = "✅";
pub const ICON_WAITING: &str = "⏳";
pub const ICON_BLOCKED: &str = "🔴";

/// One line of the gate's checklist: `mark` is "done", "waiting" or
/// "blocked".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChecklistLine {
    pub mark: &'static str,
    pub text: String,
}

/// Pure: the checklist lines of a stored status comment body (`- ✅ CI
/// green`), in order. Markdown code ticks are dropped so the dashboard can
/// show the text as is.
pub fn checklist(status_body: &str) -> Vec<ChecklistLine> {
    status_body
        .lines()
        .filter_map(|l| l.trim().strip_prefix("- "))
        .filter_map(|l| {
            let (mark, rest) = [
                ("done", ICON_DONE),
                ("waiting", ICON_WAITING),
                ("blocked", ICON_BLOCKED),
            ]
            .into_iter()
            .find_map(|(m, icon)| l.strip_prefix(icon).map(|r| (m, r)))?;
            Some(ChecklistLine {
                mark,
                text: rest.trim().replace('`', ""),
            })
        })
        .collect()
}

// ─── Stop and re-arm (people) ───────────────────────────────────────────────

/// What a person asked the gate to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Control {
    Stop,
    Rearm,
}

impl Control {
    pub fn as_str(self) -> &'static str {
        match self {
            Control::Stop => "stop",
            Control::Rearm => "rearm",
        }
    }

    /// The dashboard's `do=` / `action` value.
    pub fn from_action(s: &str) -> Option<Self> {
        match s {
            "stop" => Some(Control::Stop),
            "rearm" => Some(Control::Rearm),
            _ => None,
        }
    }
}

/// The comment that stops auto-merge, as the status comment shows it.
pub const STOP_COMMAND: &str = "@coderhelm stop auto-merge";
/// The comment that re-arms it.
pub const RESUME_COMMAND: &str = "@coderhelm resume auto-merge";

/// Pure: the stop / re-arm command in a comment addressed to CoderHelm (the
/// text after the mention is stripped). Exact commands only, so a question
/// that happens to mention merging is never taken as one:
/// `stop|pause|cancel auto-merge` and `resume|re-arm|arm auto-merge`
/// (`automerge`, `auto merge`, a leading `the` and a `please` are accepted
/// too).
pub fn parse_control(text: &str) -> Option<Control> {
    let t = text
        .trim()
        .trim_end_matches(['.', '!'])
        .trim()
        .to_lowercase();
    let t = t.split_whitespace().collect::<Vec<_>>().join(" ");
    let t = t
        .replace("auto merge", "auto-merge")
        .replace("automerge", "auto-merge")
        .replace("re arm", "re-arm");
    let t = t.strip_prefix("please ").unwrap_or(&t);
    let t = t.strip_suffix(" please").unwrap_or(t);
    let (verb, object) = t.split_once(' ')?;
    let object = object.strip_prefix("the ").unwrap_or(object);
    if object != "auto-merge" {
        return None;
    }
    match verb {
        "stop" | "pause" | "cancel" => Some(Control::Stop),
        "resume" | "re-arm" | "rearm" | "arm" => Some(Control::Rearm),
        _ => None,
    }
}

/// Pure: may this person stop or re-arm auto-merge on the repo? Write access
/// or higher, read from GitHub's `collaborators/{user}/permission` answer
/// (`role_name` is exact; `permission` folds maintain into write and a
/// custom role into its base role). Anything else, an empty answer included,
/// is a no.
pub fn has_write_access(permission: &serde_json::Value) -> bool {
    let role = permission["role_name"].as_str().unwrap_or("");
    let perm = permission["permission"].as_str().unwrap_or("");
    matches!(role, "admin" | "maintain" | "write") || matches!(perm, "admin" | "write")
}

/// How a stop or re-arm came in.
pub const VIA_COMMENT: &str = "comment";
pub const VIA_DASHBOARD: &str = "dashboard";

/// Who stopped or re-armed the gate. `by` is a GitHub login when `is_login`,
/// otherwise the dashboard user's email, which is never shown on the PR.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Actor {
    pub by: String,
    pub is_login: bool,
    pub via: &'static str,
}

/// Pure: how the PR names the person: `@login`, or "a team member" for a
/// dashboard user without a linked GitHub login.
pub fn public_name(by: &str, is_login: bool) -> String {
    if is_login && !by.is_empty() {
        format!("@{by}")
    } else {
        "a team member".to_string()
    }
}

/// One line of the gate's audit log (`controls`, oldest first).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ControlEntry {
    /// "stop" or "rearm".
    pub action: String,
    pub by: String,
    #[serde(default)]
    pub is_login: bool,
    /// [`VIA_COMMENT`] or [`VIA_DASHBOARD`].
    pub via: String,
    /// Epoch seconds.
    pub at: i64,
    /// What it did: "stopped", "rearmed", or "recheck" (a re-arm of a gate
    /// that was not stopped: it evaluates again).
    #[serde(default)]
    pub outcome: String,
}

/// Pure: the audit log of a gate record (entries that can't be read are
/// skipped).
pub fn controls(item: &HashMap<String, AttributeValue>) -> Vec<ControlEntry> {
    item.get("controls")
        .and_then(|v| v.as_l().ok())
        .map(|l| {
            l.iter()
                .filter_map(|v| v.as_s().ok())
                .filter_map(|s| serde_json::from_str(s).ok())
                .collect()
        })
        .unwrap_or_default()
}

/// Who stopped a gate, from its record. None when it is not stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stopped {
    pub by: String,
    pub is_login: bool,
    pub via: String,
    pub at: i64,
}

/// Pure: the stop on a gate record, if any. The stop fields, not the state,
/// are the source of truth: a worker tick racing the stop can't clear them.
pub fn stopped(item: &HashMap<String, AttributeValue>) -> Option<Stopped> {
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let by = s("stopped_by")?;
    Some(Stopped {
        by,
        is_login: item
            .get("stopped_login")
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false),
        via: s("stopped_via").unwrap_or_default(),
        at: item
            .get("stopped_at")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0),
    })
}

/// Pure: the dashboard page that stops or re-arms one PR's gate. It carries
/// no secret: the page needs a signed-in member of the team that owns the
/// repo, and asks before it acts.
pub fn control_url(app_url: &str, owner: &str, repo: &str, pr: u64, control: Control) -> String {
    format!(
        "{app_url}/reviewer/pr?repo={owner}/{repo}&pr={pr}&do={}",
        control.as_str()
    )
}

/// What a stop did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopOutcome {
    Stopped,
    /// Stopped before (stop is idempotent; the first stop is kept).
    AlreadyStopped(Stopped),
    /// The PR is merged or closed: nothing to stop. Holds the state.
    Finished(String),
}

/// What a re-arm did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RearmOutcome {
    /// It was stopped; the stop is cleared.
    Rearmed,
    /// It was not stopped: the gate is just evaluated again.
    NotStopped,
    Finished(String),
}

/// How long a gate record touched by a person is kept.
const CONTROL_TTL_SECS: i64 = 30 * 86_400;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn is_final(state: &str) -> bool {
    matches!(state, STATE_MERGED | STATE_CLOSED)
}

fn entry_value(c: Control, actor: &Actor, now: i64, outcome: &str) -> AttributeValue {
    let entry = ControlEntry {
        action: c.as_str().to_string(),
        by: actor.by.clone(),
        is_login: actor.is_login,
        via: actor.via.to_string(),
        at: now,
        outcome: outcome.to_string(),
    };
    AttributeValue::L(vec![s(&serde_json::to_string(&entry).unwrap_or_default())])
}

fn conditional_failed<E, R>(e: &aws_sdk_dynamodb::error::SdkError<E, R>) -> bool
where
    E: aws_sdk_dynamodb::error::ProvideErrorMetadata,
{
    e.as_service_error()
        .and_then(|se| se.code())
        .is_some_and(|c| c == "ConditionalCheckFailedException")
}

async fn read(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    sk: &str,
) -> Result<HashMap<String, AttributeValue>, BoxError> {
    Ok(dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team_id))
        .key("sk", s(sk))
        .consistent_read(true)
        .send()
        .await?
        .item()
        .cloned()
        .unwrap_or_default())
}

fn state_of(item: &HashMap<String, AttributeValue>) -> String {
    item.get("state")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// Stop a PR's gate. Records who and how, moves the gate to a new chain (a
/// tick of the old one stops at its next read, and the worker re-reads the
/// record right before merging), and appends to the audit log. Idempotent:
/// a second stop keeps the first one. Works before the gate was ever armed
/// (the record is created stopped, and the first arming finds it so).
#[allow(clippy::too_many_arguments)]
pub async fn stop(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
    actor: &Actor,
    now: i64,
) -> Result<StopOutcome, BoxError> {
    let sk = record_sk(owner, repo, pr);
    let item = read(dynamo, table, team_id, &sk).await?;
    let state = state_of(&item);
    if is_final(&state) {
        return Ok(StopOutcome::Finished(state));
    }
    if let Some(st) = stopped(&item) {
        return Ok(StopOutcome::AlreadyStopped(st));
    }
    let res = dynamo
        .update_item()
        .table_name(table)
        .key("pk", s(team_id))
        .key("sk", s(&sk))
        .update_expression(
            "SET stopped_by = :by, stopped_login = :bl, stopped_via = :via, stopped_at = :now, \
             #st = :stopped, chain_id = :chain, detail = :d, updated_at = :t, #ttl = :ttl, \
             controls = list_append(if_not_exists(controls, :empty), :entry)",
        )
        .condition_expression(
            "attribute_not_exists(stopped_by) AND \
             (attribute_not_exists(#st) OR (#st <> :merged AND #st <> :closed))",
        )
        .expression_attribute_names("#st", "state")
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_values(":by", s(&actor.by))
        .expression_attribute_values(":bl", AttributeValue::Bool(actor.is_login))
        .expression_attribute_values(":via", s(actor.via))
        .expression_attribute_values(":now", n(now))
        .expression_attribute_values(":stopped", s(STATE_STOPPED))
        .expression_attribute_values(":chain", s(&format!("stopped-{}", ulid::Ulid::new())))
        .expression_attribute_values(
            ":d",
            s(&format!(
                "Stopped by {}",
                public_name(&actor.by, actor.is_login)
            )),
        )
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":ttl", n(now + CONTROL_TTL_SECS))
        .expression_attribute_values(":empty", AttributeValue::L(vec![]))
        .expression_attribute_values(":entry", entry_value(Control::Stop, actor, now, "stopped"))
        .expression_attribute_values(":merged", s(STATE_MERGED))
        .expression_attribute_values(":closed", s(STATE_CLOSED))
        .send()
        .await;
    match res {
        Ok(_) => Ok(StopOutcome::Stopped),
        Err(e) if conditional_failed(&e) => {
            // Someone else stopped it, or it finished, in between.
            let item = read(dynamo, table, team_id, &sk).await?;
            let state = state_of(&item);
            Ok(match stopped(&item) {
                Some(st) if !is_final(&state) => StopOutcome::AlreadyStopped(st),
                _ => StopOutcome::Finished(state),
            })
        }
        Err(e) => Err(e.into()),
    }
}

/// The look that takes a stopped pull request out of the merge queue: send it
/// after [`stop`]. None when the gate didn't put it there, or when it isn't
/// stopped any more. It carries the stop's own chain, so a later arming is
/// never replaced by it.
pub async fn look_after_stop(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
) -> Result<Option<crate::messages::AwaitMergeMessage>, BoxError> {
    let item = read(dynamo, table, team_id, &record_sk(owner, repo, pr)).await?;
    let text = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let queued = ["queue_asked", "queue_head"].into_iter().find_map(text);
    let Some(head) = queued.filter(|h| !h.is_empty() && stopped(&item).is_some()) else {
        return Ok(None);
    };
    let number = |k: &str| item.get(k).and_then(|v| v.as_n().ok()?.parse().ok());
    let own = item.get("self_authored").and_then(|v| v.as_bool().ok());
    Ok(Some(crate::messages::AwaitMergeMessage {
        team_id: team_id.to_string(),
        installation_id: number("installation_id").unwrap_or(0),
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number: pr,
        head_sha: head,
        base_branch: text("base_branch").unwrap_or_default(),
        self_authored: own.copied().unwrap_or(false),
        chain_id: text("chain_id").unwrap_or_default(),
        ..Default::default()
    }))
}

/// Clear a person's stop. It never merges by itself: the caller arms the
/// gate, which evaluates every condition again on the PR's current head.
/// The state becomes `paused` (any CI or review event wakes it), so even a
/// lost arming message is picked up by the next event. A re-arm of a gate
/// that was not stopped is logged as a re-check and changes nothing here.
#[allow(clippy::too_many_arguments)]
pub async fn rearm(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
    actor: &Actor,
    now: i64,
) -> Result<RearmOutcome, BoxError> {
    let sk = record_sk(owner, repo, pr);
    let item = read(dynamo, table, team_id, &sk).await?;
    let state = state_of(&item);
    if is_final(&state) {
        return Ok(RearmOutcome::Finished(state));
    }
    if stopped(&item).is_some() {
        let res = dynamo
            .update_item()
            .table_name(table)
            .key("pk", s(team_id))
            .key("sk", s(&sk))
            .update_expression(
                "REMOVE stopped_by, stopped_login, stopped_via, stopped_at \
                 SET #st = :paused, detail = :d, updated_at = :t, \
                 controls = list_append(if_not_exists(controls, :empty), :entry)",
            )
            .condition_expression("attribute_exists(stopped_by)")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":paused", s(STATE_PAUSED))
            .expression_attribute_values(
                ":d",
                s(&format!(
                    "Re-armed by {}",
                    public_name(&actor.by, actor.is_login)
                )),
            )
            .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
            .expression_attribute_values(":empty", AttributeValue::L(vec![]))
            .expression_attribute_values(
                ":entry",
                entry_value(Control::Rearm, actor, now, "rearmed"),
            )
            .send()
            .await;
        match res {
            Ok(_) => return Ok(RearmOutcome::Rearmed),
            Err(e) if conditional_failed(&e) => {}
            Err(e) => return Err(e.into()),
        }
    }
    // Not stopped (or re-armed by someone else in between): log the
    // re-check on an existing record only; never create one for it.
    let res = dynamo
        .update_item()
        .table_name(table)
        .key("pk", s(team_id))
        .key("sk", s(&sk))
        .update_expression("SET controls = list_append(if_not_exists(controls, :empty), :entry)")
        .condition_expression("attribute_exists(sk)")
        .expression_attribute_values(":empty", AttributeValue::L(vec![]))
        .expression_attribute_values(":entry", entry_value(Control::Rearm, actor, now, "recheck"))
        .send()
        .await;
    match res {
        Ok(_) => {}
        Err(e) if conditional_failed(&e) => {}
        Err(e) => return Err(e.into()),
    }
    Ok(RearmOutcome::NotStopped)
}

// ─── A pull request that closed, and the sync with GitHub ───────────────────

/// The chain id a closed pull request's record holds: no tick carries it, so
/// every chain still running on the record reads itself superseded and
/// stops, and only a new arming (a reopened pull request's next review)
/// starts again.
pub const CLOSED_CHAIN: &str = "closed";

/// Pure: what a closed pull request's gate records, from GitHub's pull
/// request (a `pull_request` event's or a read of it): `None` while it is
/// open (or the answer names no state), else whether it merged and who
/// merged it. A merge by anyone records `merged` (by hand, by the merge
/// queue or by the gate), so the dashboard never says "closed without
/// merging" of a merged pull request.
pub fn closed_outcome(pr: &serde_json::Value) -> Option<(bool, String)> {
    match pr["state"].as_str() {
        Some("closed") => {}
        _ => return None,
    }
    let merged = pr["merged"].as_bool() == Some(true) || pr["merged_at"].as_str().is_some();
    let by = if merged {
        pr["merged_by"]["login"].as_str().unwrap_or("").to_string()
    } else {
        String::new()
    };
    Some((merged, by))
}

/// The update [`finish_closed`] makes.
pub const CLOSED_UPDATE: &str = "SET #st = :st, updated_at = :t, chain_id = :closed, \
     merged_by = :by, closed_at = :now REMOVE waiting_since";

/// Pure: the condition [`finish_closed`] writes under. Only an existing
/// record (a pull request the gate never armed on gets none), and a merged
/// one is never turned back into closed.
pub fn closed_condition(merged: bool) -> &'static str {
    if merged {
        "attribute_exists(sk)"
    } else {
        "attribute_exists(sk) AND #st <> :merged"
    }
}

/// The pull request merged or closed: its gate record says so, whatever it
/// waited on (CI, approvals, a stop, a conflict). A merge by a person or the
/// merge queue sends no event the gate itself waits for, so without this a
/// gate that was waiting stayed "waiting" (and "auto-merge armed") until the
/// record expired. Every chain still running on the record is superseded
/// ([`CLOSED_CHAIN`]). A stop is kept as it was. True when written.
#[allow(clippy::too_many_arguments)]
pub async fn finish_closed(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
    merged: bool,
    merged_by: &str,
) -> Result<bool, BoxError> {
    if pr == 0 || owner.is_empty() || repo.is_empty() {
        return Ok(false);
    }
    let now = chrono::Utc::now();
    let mut req = dynamo
        .update_item()
        .table_name(table)
        .key("pk", s(team_id))
        .key("sk", s(&record_sk(owner, repo, pr)))
        .update_expression(CLOSED_UPDATE)
        .condition_expression(closed_condition(merged))
        .expression_attribute_names("#st", "state")
        .expression_attribute_values(":st", s(if merged { STATE_MERGED } else { STATE_CLOSED }))
        .expression_attribute_values(":t", s(&now.to_rfc3339()))
        .expression_attribute_values(":closed", s(CLOSED_CHAIN))
        .expression_attribute_values(":by", s(merged_by))
        .expression_attribute_values(":now", n(now.timestamp()));
    if !merged {
        req = req.expression_attribute_values(":merged", s(STATE_MERGED));
    }
    match req.send().await {
        Ok(_) => Ok(true),
        Err(e) if conditional_failed(&e) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// The sync looks only at a gate nothing has touched for this long: a live
/// chain polls on its own well inside it ([`LIVE_CHAIN_SECS`]).
pub const SYNC_IDLE_SECS: i64 = 5 * 60;
/// One gate is read from GitHub at most once in this long.
pub const SYNC_EVERY_SECS: i64 = 9 * 60;
/// Most gates one sweep reads (least recently synced first); the rest wait
/// for the next sweep.
pub const SYNC_MAX_LOOKS: usize = 120;
/// The team's record of its last sync (`at`, epoch seconds): when the
/// reviewer page's waiting list was last read against GitHub.
pub const SYNC_SK: &str = "MERGEGATESYNC";

/// Pure: does the sync read this gate's pull request from GitHub? Every gate
/// not finished (a stop and a conflict too: their pull request can merge),
/// idle for [`SYNC_IDLE_SECS`], and not read in the last
/// [`SYNC_EVERY_SECS`].
pub fn sync_looks(record_state: &str, idle_secs: i64, synced_at: Option<i64>, now: i64) -> bool {
    !is_final(record_state)
        && idle_secs >= SYNC_IDLE_SECS
        && synced_at.is_none_or(|t| now - t >= SYNC_EVERY_SECS)
}

/// The head's checks as the sync last read them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CiNow {
    /// Names still running, and names that failed.
    pub pending: Vec<String>,
    pub failing: Vec<String>,
}

impl CiNow {
    /// "failing", "running" or "green".
    pub fn state(&self) -> &'static str {
        if !self.failing.is_empty() {
            "failing"
        } else if !self.pending.is_empty() {
            "running"
        } else {
            "green"
        }
    }

    /// The checklist line it stands for, worded as the gate's status
    /// comment words it (`CI failing: build, e2e`).
    pub fn line(&self) -> ChecklistLine {
        match self.state() {
            "failing" => ChecklistLine {
                mark: "blocked",
                text: format!("CI failing: {}", self.failing.join(", ")),
            },
            "running" => ChecklistLine {
                mark: "waiting",
                text: format!("CI running: {}", self.pending.join(", ")),
            },
            _ => ChecklistLine {
                mark: "done",
                text: "CI green".to_string(),
            },
        }
    }
}

/// Pure: the checklist the dashboard shows. The gate's own (from its status
/// comment) as it is, except its CI line when the sync read the same head's
/// checks after the gate last wrote: then that line is what GitHub says now
/// (a check that was running or failing and passed since, with no event
/// that woke the gate).
pub fn checklist_now(
    status_body: &str,
    gate_head: &str,
    gate_written_at: i64,
    ci: Option<(&str, i64, &CiNow)>,
) -> Vec<ChecklistLine> {
    let mut lines = checklist(status_body);
    let Some((ci_head, read_at, now)) = ci else {
        return lines;
    };
    if ci_head != gate_head || ci_head.is_empty() || read_at < gate_written_at {
        return lines;
    }
    let fresh = now.line();
    match lines.iter_mut().find(|l| l.text.starts_with("CI ")) {
        Some(l) => *l = fresh,
        None => lines.push(fresh),
    }
    lines
}

/// Pure: what the gate's own checklist says of CI ("failing", "running",
/// "green"), or "" when it has no CI line.
pub fn gate_ci_state(status_body: &str) -> &'static str {
    match checklist(status_body)
        .iter()
        .find(|l| l.text.starts_with("CI "))
        .map(|l| l.mark)
    {
        Some("blocked") => "failing",
        Some("waiting") => "running",
        Some("done") => "green",
        _ => "",
    }
}

/// Pure: should the sync wake the gate because CI on its head moved since
/// the gate last looked (a check event it never got)? Only a gate that
/// waits on CI, and only when its own CI line says something else.
pub fn sync_wakes(record_state: &str, gate_ci: &str, now: &CiNow) -> bool {
    wakes_on_ci(record_state) && !gate_ci.is_empty() && gate_ci != now.state()
}

/// Claim of the sync's one wake for a head and a CI state.
pub fn sync_claim_sk(owner: &str, repo: &str, pr: u64, head: &str, ci: &str) -> String {
    format!("MERGEGATESYNCWAKE#{owner}/{repo}#{pr:06}#{head}#{ci}")
}

/// Pure: the sync's last CI read on a gate record (`ci_head`, `ci_read_at`,
/// `ci_pending`, `ci_failing`), if any.
pub fn ci_now(item: &HashMap<String, AttributeValue>) -> Option<(String, i64, CiNow)> {
    let head = item.get("ci_head").and_then(|v| v.as_s().ok())?.clone();
    let at = item
        .get("ci_read_at")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())?;
    let list = |k: &str| -> Vec<String> {
        item.get(k)
            .and_then(|v| v.as_l().ok())
            .map(|l| l.iter().filter_map(|v| v.as_s().ok().cloned()).collect())
            .unwrap_or_default()
    };
    Some((
        head,
        at,
        CiNow {
            pending: list("ci_pending"),
            failing: list("ci_failing"),
        },
    ))
}

/// The sync read this gate's pull request (open) at `now`: write when, and
/// the head's checks when they were read. Never touches the gate's own
/// state, chain or `updated_at`, so it never makes a gate look busy.
#[allow(clippy::too_many_arguments)]
pub async fn record_synced(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
    now: i64,
    ci: Option<(&str, &CiNow)>,
) -> Result<(), BoxError> {
    let list = |v: &[String]| AttributeValue::L(v.iter().map(|x| s(x)).collect());
    let mut req = dynamo
        .update_item()
        .table_name(table)
        .key("pk", s(team_id))
        .key("sk", s(&record_sk(owner, repo, pr)))
        .condition_expression("attribute_exists(sk)")
        .expression_attribute_values(":now", n(now));
    req = match ci {
        Some((head, c)) => req
            .update_expression(
                "SET synced_at = :now, ci_head = :h, ci_read_at = :now, \
                 ci_pending = :p, ci_failing = :f",
            )
            .expression_attribute_values(":h", s(head))
            .expression_attribute_values(":p", list(&c.pending))
            .expression_attribute_values(":f", list(&c.failing)),
        None => req.update_expression("SET synced_at = :now"),
    };
    match req.send().await {
        Ok(_) => Ok(()),
        Err(e) if conditional_failed(&e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// When the team's gates were last read against GitHub (epoch seconds), and
/// how many that sync read and found closed.
pub async fn mark_team_synced(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    now: i64,
    looked: usize,
    closed: usize,
) -> Result<(), BoxError> {
    dynamo
        .update_item()
        .table_name(table)
        .key("pk", s(team_id))
        .key("sk", s(SYNC_SK))
        .update_expression("SET #at = :at, looked = :l, closed = :c")
        .expression_attribute_names("#at", "at")
        .expression_attribute_values(":at", n(now))
        .expression_attribute_values(":l", n(looked as i64))
        .expression_attribute_values(":c", n(closed as i64))
        .send()
        .await?;
    Ok(())
}

/// When the team's gates were last read against GitHub (`None`: never).
pub async fn team_synced_at(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
) -> Result<Option<i64>, BoxError> {
    Ok(read(dynamo, table, team_id, SYNC_SK)
        .await?
        .get("at")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok()))
}

/// CoderHelm's own latest verdict (`APPROVE` / `REQUEST_CHANGES`) recorded
/// for this head, from the review records (`REVIEW#{owner}/{repo}#{pr:06}#…`,
/// newest first). None = no verdict for this head yet. A failed read is an
/// error, never "no verdict".
#[allow(clippy::too_many_arguments)]
pub async fn bot_verdict_at_head(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
    head_sha: &str,
) -> Result<Option<String>, BoxError> {
    Ok(
        bot_review_at_head(dynamo, table, team_id, owner, repo, pr, head_sha)
            .await?
            .map(|b| b.verdict),
    )
}

/// CoderHelm's latest verdict for a head, and what holds it by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotVerdict {
    pub verdict: String,
    /// Empty on a review older than named items, and on an approval.
    pub holding: Vec<String>,
}

/// [`bot_verdict_at_head`] with what holds the verdict.
pub async fn bot_review_at_head(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    owner: &str,
    repo: &str,
    pr: u64,
    head_sha: &str,
) -> Result<Option<BotVerdict>, BoxError> {
    let prefix = format!("REVIEW#{owner}/{repo}#{pr:0>6}#");
    let mut start: Option<HashMap<String, AttributeValue>> = None;
    // Page through the newest records until one for this head is found; the
    // records of other heads and question answers are skipped.
    for _ in 0..5 {
        let resp = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
            .expression_attribute_values(":pk", s(team_id))
            .expression_attribute_values(":sk", s(&prefix))
            .scan_index_forward(false)
            .limit(25)
            .set_exclusive_start_key(start.take())
            .send()
            .await?;
        for it in resp.items() {
            let get = |k: &str| it.get(k).and_then(|v| v.as_s().ok()).map(String::as_str);
            let verdict = get("verdict").unwrap_or("");
            if verdict != "APPROVE" && verdict != "REQUEST_CHANGES" {
                continue;
            }
            if get("head_sha") == Some(head_sha) {
                return Ok(Some(BotVerdict {
                    verdict: verdict.to_string(),
                    holding: get("holding")
                        .and_then(|h| serde_json::from_str(h).ok())
                        .unwrap_or_default(),
                }));
            }
        }
        match resp.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    Ok(None)
}

/// What a re-arm does besides arming the gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RearmNext {
    /// CoderHelm has a verdict on the current head: the gate re-checks it,
    /// people's approvals and CI.
    Evaluate,
    /// No verdict on the current head (commits landed since): queue a
    /// review of it. The gate waits for it and never merges on the old one.
    QueueReview,
    /// No verdict on the current head and review is off for the repo: the
    /// gate waits, and the person is told what is missing.
    NeedsReview,
}

/// Pure: the re-arm's next step. A re-arm never bypasses a key: an approval
/// on an older head counts for nothing.
pub fn rearm_next(bot_verdict_at_head: Option<&str>, review_on: bool) -> RearmNext {
    match (bot_verdict_at_head, review_on) {
        (Some(_), _) => RearmNext::Evaluate,
        (None, true) => RearmNext::QueueReview,
        (None, false) => RearmNext::NeedsReview,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checklist_reads_marked_lines_only() {
        let body = "<!-- marker -->\n**Auto-merge** · waiting\n\n- ✅ CoderHelm approved\n\
                    - ⏳ Waiting for a person's approval\n- 🔴 CI failing: `build`, `lint`\n\
                    - plain bullet\n\nNot merging.";
        assert_eq!(
            checklist(body),
            vec![
                ChecklistLine {
                    mark: "done",
                    text: "CoderHelm approved".into()
                },
                ChecklistLine {
                    mark: "waiting",
                    text: "Waiting for a person's approval".into()
                },
                ChecklistLine {
                    mark: "blocked",
                    text: "CI failing: build, lint".into()
                },
            ]
        );
        assert!(checklist("").is_empty());
    }

    #[test]
    fn record_key_is_zero_padded() {
        assert_eq!(record_sk("o", "r", 42), "MERGEGATE#o/r#000042");
    }

    #[test]
    fn ci_completion_wakes_only_ci_bound_states() {
        for s in [
            STATE_WAITING_CI,
            STATE_BLOCKED_CI,
            STATE_DECLINED,
            STATE_PAUSED,
        ] {
            assert!(wakes_on_ci(s), "{s}");
        }
        for s in [
            STATE_WAITING_APPROVAL,
            STATE_MERGED,
            STATE_CLOSED,
            STATE_HEAD_MOVED,
            STATE_STOPPED,
            "",
        ] {
            assert!(!wakes_on_ci(s), "{s}");
        }
    }

    #[test]
    fn review_events_wake_every_open_state() {
        for s in [
            STATE_WAITING_APPROVAL,
            STATE_WAITING_CI,
            STATE_BLOCKED_CI,
            STATE_DECLINED,
            STATE_PAUSED,
        ] {
            assert!(wakes_on_review(s), "{s}");
        }
        for s in [STATE_MERGED, STATE_CLOSED, STATE_HEAD_MOVED, STATE_STOPPED] {
            assert!(!wakes_on_review(s), "{s}");
        }
    }

    /// A conflict is never polled: CI can't clear it. The review of a new
    /// commit (the head moves) is what re-arms the gate.
    #[test]
    fn a_conflict_stops_the_gate_until_a_new_commit() {
        assert!(!wakes_on_ci(STATE_CONFLICT));
        assert!(wakes_on_review(STATE_CONFLICT));
        let pr = |m: serde_json::Value, st: &str| serde_json::json!({"mergeable": m, "mergeable_state": st});
        assert!(is_conflict(&pr(serde_json::json!(false), "dirty")));
        assert!(!is_conflict(&pr(serde_json::json!(true), "blocked")));
        assert!(!is_conflict(&pr(serde_json::json!(false), "blocked")));
        assert!(!is_conflict(&pr(serde_json::Value::Null, "unknown")));
    }

    /// A head that lacks commits of its base's tip is never merged on its
    /// own green checks; an unreadable comparison never reads as current.
    #[test]
    fn the_base_standing_follows_githubs_comparison() {
        assert_eq!(base_standing("ahead"), Some(BaseStanding::Current));
        assert_eq!(base_standing("identical"), Some(BaseStanding::Current));
        assert_eq!(base_standing("diverged"), Some(BaseStanding::Moved));
        assert_eq!(base_standing("behind"), Some(BaseStanding::Moved));
        assert_eq!(base_standing(""), None);
        assert_eq!(base_standing("unknown"), None);
    }

    #[test]
    fn a_stopped_gate_wakes_on_nothing() {
        // No CI run, review, approval or new commit re-arms a person's stop.
        assert!(!wakes_on_ci(STATE_STOPPED));
        assert!(!wakes_on_review(STATE_STOPPED));
    }

    #[test]
    fn control_commands_and_their_aliases() {
        for t in [
            "stop auto-merge",
            "Stop auto-merge.",
            "pause auto-merge",
            "cancel the auto-merge",
            "cancel automerge!",
            "stop  auto merge",
        ] {
            assert_eq!(parse_control(t), Some(Control::Stop), "{t}");
        }
        for t in [
            "resume auto-merge",
            "re-arm auto-merge",
            "rearm automerge",
            "re arm the auto merge",
            "arm auto-merge",
            "Resume Auto-Merge",
            "please resume auto-merge",
        ] {
            assert_eq!(parse_control(t), Some(Control::Rearm), "{t}");
        }
        // Questions and other asks are not commands.
        for t in [
            "",
            "stop",
            "why did auto-merge stop?",
            "can you stop auto-merge until friday",
            "stop auto-merge and review again",
            "re-review",
            "merge",
            "please",
        ] {
            assert_eq!(parse_control(t), None, "{t}");
        }
    }

    #[test]
    fn only_write_access_or_higher_controls_the_gate() {
        use serde_json::json;
        for ok in [
            json!({"permission": "admin", "role_name": "admin"}),
            json!({"permission": "admin", "role_name": "maintain"}),
            json!({"permission": "write", "role_name": "maintain"}),
            json!({"permission": "write", "role_name": "write"}),
            // A custom role built on write.
            json!({"permission": "write", "role_name": "release-captain"}),
        ] {
            assert!(has_write_access(&ok), "{ok}");
        }
        for no in [
            json!({"permission": "read", "role_name": "read"}),
            json!({"permission": "read", "role_name": "triage"}),
            json!({"permission": "none", "role_name": ""}),
            json!({"message": "Not Found"}),
            json!(null),
        ] {
            assert!(!has_write_access(&no), "{no}");
        }
    }

    #[test]
    fn rearm_never_counts_an_approval_on_an_older_head() {
        assert_eq!(rearm_next(Some("APPROVE"), true), RearmNext::Evaluate);
        assert_eq!(
            rearm_next(Some("REQUEST_CHANGES"), false),
            RearmNext::Evaluate
        );
        assert_eq!(rearm_next(None, true), RearmNext::QueueReview);
        assert_eq!(rearm_next(None, false), RearmNext::NeedsReview);
    }

    #[test]
    fn stop_fields_and_audit_log_read_back() {
        let entry = ControlEntry {
            action: "stop".into(),
            by: "a-reviewer".into(),
            is_login: true,
            via: VIA_COMMENT.into(),
            at: 100,
            outcome: "stopped".into(),
        };
        let mut item: HashMap<String, AttributeValue> = HashMap::new();
        assert_eq!(stopped(&item), None);
        assert!(controls(&item).is_empty());
        item.insert("stopped_by".into(), s("a-reviewer"));
        item.insert("stopped_login".into(), AttributeValue::Bool(true));
        item.insert("stopped_via".into(), s(VIA_COMMENT));
        item.insert("stopped_at".into(), n(100));
        item.insert(
            "controls".into(),
            AttributeValue::L(vec![
                s(&serde_json::to_string(&entry).unwrap()),
                s("not json"),
            ]),
        );
        assert_eq!(
            stopped(&item),
            Some(Stopped {
                by: "a-reviewer".into(),
                is_login: true,
                via: VIA_COMMENT.into(),
                at: 100
            })
        );
        assert_eq!(controls(&item), vec![entry]);
    }

    #[test]
    fn the_pr_never_shows_a_dashboard_users_email() {
        assert_eq!(public_name("a-reviewer", true), "@a-reviewer");
        assert_eq!(public_name("someone@example.com", false), "a team member");
    }

    #[test]
    fn control_links_carry_no_secret() {
        let u = control_url(
            "https://app.example.com",
            "your-team",
            "web",
            42,
            Control::Stop,
        );
        assert_eq!(
            u,
            "https://app.example.com/reviewer/pr?repo=your-team/web&pr=42&do=stop"
        );
        assert_eq!(Control::from_action("rearm"), Some(Control::Rearm));
        assert_eq!(Control::from_action("merge"), None);
    }
}
