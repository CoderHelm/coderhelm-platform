//! Stuck-review sweep, and the review records it reads.
//!
//! A review that didn't finish (the model API failed, or its answer couldn't
//! be read) is retried a few times and then left with a note on the PR. Older
//! code posted such a failure as a formal "request changes" review, which
//! then held the PR until someone happened to ask for a re-review. This
//! sweep (EventBridge → SQS, every 15 minutes) finds open PRs whose standing
//! CoderHelm review is one that didn't finish, more than 30 minutes old and
//! with nothing newer, and runs the review again for the PR's current head,
//! once per head.

use crate::clients::github::GitHubClient;
use crate::models::{ReviewMessage, WorkerMessage};
use crate::passes::review_verdict::StandingReview;
use crate::passes::{attr_n, attr_s};
use crate::WorkerState;
use aws_sdk_dynamodb::types::AttributeValue;
use std::collections::HashMap;
use tracing::{info, warn};

/// How the old error path began a review that didn't finish. Records written
/// before failures stopped being posted as verdicts are recognized by it.
pub const LEGACY_FAILED_PREFIX: &str = "Automated review could not complete";

/// How long a review that didn't finish stands before the sweep re-runs it.
pub const STUCK_AFTER_SECS: i64 = 30 * 60;

/// How long the sweep won't re-run the same PR head again.
const SWEEP_CLAIM_TTL_SECS: u64 = 24 * 3600;

/// One stored CoderHelm review of a PR (a `REVIEW#` record).
#[derive(Debug, Clone, Default)]
pub struct ReviewRecord {
    pub verdict: String,
    pub posted_as: String,
    pub head_sha: String,
    pub created_at: String,
    pub body: String,
    /// What the verdict rested on; `None` on a record older than fingerprints
    /// (it counts as changed).
    pub fingerprint: Option<super::review_fingerprint::Fingerprint>,
    /// What held the merge, by name.
    pub holding: Vec<String>,
    /// The review as posted, without the rating footer (empty on a record
    /// older than it): a carried approval carries it to a new head.
    pub posted_body: String,
    /// The reviewer build that wrote the verdict (`review_build`); empty on
    /// a record older than the stamp. A carry has its full review's build.
    pub reviewer_build: String,
}

impl ReviewRecord {
    /// A review that didn't finish, posted as a verdict by the old error path.
    pub fn failed(&self) -> bool {
        self.body.trim_start().starts_with(LEGACY_FAILED_PREFIX)
    }

    /// A review (not an answer to a question).
    pub fn is_review(&self) -> bool {
        self.verdict != "QUESTION"
            && matches!(
                self.posted_as.as_str(),
                "APPROVE" | "REQUEST_CHANGES" | "COMMENT"
            )
    }

    /// A review that set CoderHelm's review state on GitHub (a COMMENT
    /// review doesn't change it).
    pub fn sets_state(&self) -> bool {
        self.verdict != "QUESTION"
            && matches!(self.posted_as.as_str(), "APPROVE" | "REQUEST_CHANGES")
    }
}

/// CoderHelm's standing formal review: its newest review that set a GitHub
/// review state. `records` is newest first.
pub fn standing_review(records: &[ReviewRecord]) -> Option<StandingReview> {
    records
        .iter()
        .find(|r| r.sets_state())
        .map(|r| StandingReview {
            verdict: r.posted_as.clone(),
            failed: r.failed(),
            head_sha: r.head_sha.clone(),
        })
}

/// The newest stored reviews of a PR, newest first. Empty on any error.
pub async fn review_records(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
    pr: u64,
    limit: i32,
) -> Vec<ReviewRecord> {
    let prefix = format!("REVIEW#{repo}#{pr:0>6}#");
    let resp = match state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
        .expression_attribute_values(":pk", attr_s(team_id))
        .expression_attribute_values(":sk", attr_s(&prefix))
        .scan_index_forward(false)
        .consistent_read(true)
        .limit(limit)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            warn!(repo, pr, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not read review records");
            return Vec::new();
        }
    };
    resp.items().iter().map(record_from_item).collect()
}

fn s_of(i: &HashMap<String, AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn record_from_item(i: &HashMap<String, AttributeValue>) -> ReviewRecord {
    ReviewRecord {
        verdict: s_of(i, "verdict"),
        posted_as: s_of(i, "posted_as"),
        head_sha: s_of(i, "head_sha"),
        created_at: s_of(i, "created_at"),
        body: s_of(i, "body"),
        fingerprint: serde_json::from_str(&s_of(i, "fingerprint")).ok(),
        holding: serde_json::from_str(&s_of(i, "holding")).unwrap_or_default(),
        posted_body: s_of(i, "posted_body"),
        reviewer_build: s_of(i, "reviewer_build"),
    }
}

/// The note a review that didn't finish leaves (`REVIEWFAIL#{repo}#{pr}`).
#[derive(Debug, Clone, Default)]
pub struct FailureNote {
    pub head_sha: String,
    /// Every retry failed and the PR was told.
    pub gave_up: bool,
    pub updated_at: String,
    /// The team's token limit refused it: it waits for room, no retry runs.
    pub waits_for_room: bool,
    /// The trigger of a person's own ask the limit held, asked again as is.
    pub asked: String,
}

fn failure_sk(repo: &str, pr: u64) -> String {
    format!("REVIEWFAIL#{repo}#{pr:0>6}")
}

/// Records that a review of `head_sha` didn't finish (`gave_up` once every
/// retry failed). Best-effort: a write failure is logged.
pub async fn note_failure(
    state: &WorkerState,
    msg: &ReviewMessage,
    head_sha: &str,
    reason: &str,
    gave_up: bool,
) {
    let (team_id, pr, attempt) = (&msg.team_id, msg.pr_number, msg.attempt);
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let repo = repo.as_str();
    let now = chrono::Utc::now();
    if let Err(e) = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(team_id))
        .item("sk", attr_s(&failure_sk(repo, pr)))
        .item("repo", attr_s(repo))
        .item("pr_number", attr_n(pr))
        .item("head_sha", attr_s(head_sha))
        .item("attempt", attr_n(attempt))
        .item("reason", attr_s(common::truncate_str(reason, 2000)))
        .item("gave_up", AttributeValue::Bool(gave_up))
        .item("updated_at", attr_s(&now.to_rfc3339()))
        .item("ttl", attr_n(now.timestamp() + 14 * 86_400))
        .send()
        .await
    {
        warn!(repo, pr, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not note the failed review");
    }
}

/// Records that the team's token limit holds the review of `head_sha`: the
/// sweep sends it once the limit has room. The record outlives the wait.
/// Best-effort: a write failure is logged.
pub async fn note_waiting(
    state: &WorkerState,
    msg: &ReviewMessage,
    head_sha: &str,
    reason: &str,
    pause: &common::token_room::Pause,
) {
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let pr = msg.pr_number;
    let now = chrono::Utc::now();
    let until = pause.resumes().unwrap_or(now).max(now);
    // An earlier ask of a person stays theirs when a push is held after it.
    let asked = if super::review_pr::person_asked(msg) {
        msg.trigger.clone()
    } else {
        failure_note(state, &msg.team_id, &repo, pr)
            .await
            .filter(|n| n.waits_for_room)
            .map(|n| n.asked)
            .unwrap_or_default()
    };
    if let Err(e) = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(&msg.team_id))
        .item("sk", attr_s(&failure_sk(&repo, pr)))
        .item("repo", attr_s(&repo))
        .item("pr_number", attr_n(pr))
        .item("head_sha", attr_s(head_sha))
        .item("attempt", attr_n(msg.attempt))
        .item("reason", attr_s(common::truncate_str(reason, 2000)))
        .item("gave_up", AttributeValue::Bool(false))
        .item("waits_for_room", AttributeValue::Bool(true))
        .item("asked", attr_s(&asked))
        .item("updated_at", attr_s(&now.to_rfc3339()))
        .item("ttl", attr_n(until.timestamp() + 14 * 86_400))
        .send()
        .await
    {
        warn!(repo = %repo, pr, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not note the waiting review");
    }
}

async fn failure_note(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
    pr: u64,
) -> Option<FailureNote> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&failure_sk(repo, pr)))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item()?
        .clone();
    let flag = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false)
    };
    Some(FailureNote {
        head_sha: s_of(&item, "head_sha"),
        gave_up: flag("gave_up"),
        updated_at: s_of(&item, "updated_at"),
        waits_for_room: flag("waits_for_room"),
        asked: s_of(&item, "asked"),
    })
}

fn age_secs(rfc3339: &str, now: chrono::DateTime<chrono::Utc>) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .ok()
        .map(|t| (now - t.with_timezone(&chrono::Utc)).num_seconds())
}

/// Why the sweep sends a review the team's token limit held.
pub const ROOM_AGAIN: &str = "the team's token limit held its review and has room again";

/// Whether the limits that hold a team's reviews have room now: the month's
/// tokens and the reviewer's own daily limit.
async fn has_room(team_id: &str) -> bool {
    use common::usage as u;
    u::month_refusal(team_id).await.is_none()
        && u::feature_refusal(team_id, u::feature::REVIEW)
            .await
            .is_none()
}

/// Whether the team's token limit still holds a review of this pull request:
/// noted as waiting, with no review stored since. The newest commit is
/// reviewed, whichever commit was held.
pub fn waits_for_room(records: &[ReviewRecord], note: Option<&FailureNote>) -> bool {
    note.is_some_and(|n| {
        n.waits_for_room
            && !records
                .iter()
                .find(|r| r.is_review())
                .is_some_and(|r| r.created_at > n.updated_at)
    })
}

/// Why a PR is stuck on a review that didn't finish, or None. `records` is
/// newest first.
///
/// Stuck when CoderHelm's standing review on GitHub is an old error review
/// more than [`STUCK_AFTER_SECS`] old (it holds the merge until replaced), or
/// when every retry of a review of the current head failed more than
/// [`STUCK_AFTER_SECS`] ago and no review has been stored since.
pub fn stuck(
    records: &[ReviewRecord],
    note: Option<&FailureNote>,
    current_head: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<&'static str> {
    if let Some(r) = records.iter().find(|r| r.sets_state()) {
        if r.failed() && age_secs(&r.created_at, now).is_some_and(|a| a >= STUCK_AFTER_SECS) {
            return Some("the standing review is one that didn't finish");
        }
    }
    let n = note?;
    let newest_review = records.iter().find(|r| r.is_review());
    let reviewed_since = newest_review.is_some_and(|r| r.created_at > n.updated_at);
    (n.gave_up
        && (n.head_sha.is_empty() || n.head_sha == current_head)
        && age_secs(&n.updated_at, now).is_some_and(|a| a >= STUCK_AFTER_SECS)
        && !reviewed_since)
        .then_some("every retry of the review of this head failed")
}

/// Why the sweep reviews a PR whose standing request for changes another
/// reviewer build wrote (a deploy never sends it back).
pub const OLDER_BUILD: &str =
    "another reviewer build wrote the standing request for changes, so it is reviewed again";

/// How many pull requests of one team a sweep sends for review again because
/// another reviewer build wrote their standing request for changes. The
/// sweep runs every 15 minutes, so a team's backlog after a reviewer change
/// is worked through a few at a time, never all at once.
pub const STALE_PER_TEAM: usize = 3;

/// Whether this sweep may send one more of the team's pull requests, given
/// how many it already sent for `why`. A review that didn't finish is always
/// sent; one for another build only within [`STALE_PER_TEAM`].
pub fn may_send(why: &str, sent_for_team: usize) -> bool {
    why != OLDER_BUILD || sent_for_team < STALE_PER_TEAM
}

/// Why the sweep sends a PR's head for review again, or None: a review that
/// didn't finish ([`stuck`]), one the team's token limit held once it has
/// `room` ([`waits_for_room`]), or a request for changes another reviewer
/// build left standing. That one needs no wait: the build that wrote it has
/// been replaced by the deploy the sweep runs on.
pub fn again(
    records: &[ReviewRecord],
    note: Option<&FailureNote>,
    current_head: &str,
    now: chrono::DateTime<chrono::Utc>,
    room: bool,
) -> Option<&'static str> {
    // Held by the team's token limit: nothing is sent before it has room.
    if waits_for_room(records, note) {
        return room.then_some(ROOM_AGAIN);
    }
    // A verdict another reviewer build wrote is not a reason: a deploy never
    // starts a paid review of a commit that was reviewed. A person's ask
    // (the re-request button, a reply) reviews it again.
    stuck(records, note, current_head, now)
}

/// The sweep's once-per-head claim. A verdict another build left is claimed
/// per build, so a later build's fix reviews it again; one the token limit
/// held is claimed per wait (`waited`, when it was noted), so a second wait
/// on the same commit is sent again too.
pub fn sweep_claim(repo: &str, pr: u64, head: &str, why: &str, waited: &str) -> String {
    if why == OLDER_BUILD {
        format!(
            "REVIEWSWEEP#{repo}#{pr:0>6}#{head}#build{}",
            super::review_build::REVIEWER_BUILD
        )
    } else if why == ROOM_AGAIN {
        format!("REVIEWSWEEP#{repo}#{pr:0>6}#{head}#room{waited}")
    } else {
        format!("REVIEWSWEEP#{repo}#{pr:0>6}#{head}")
    }
}

/// What one sweep did.
#[derive(Debug, Default)]
pub struct SweepReport {
    pub repos: usize,
    pub open_prs: usize,
    /// `owner/repo#pr@head7: why` for each review sent again.
    pub requeued: Vec<String>,
}

struct ReviewedRepo {
    team_id: String,
    repo: String,
    label: String,
}

/// Every repo with the reviewer on (and not killed), read by key for every
/// team (see `review_configs`).
async fn reviewed_repos(state: &WorkerState) -> Vec<ReviewedRepo> {
    super::review_configs::all(state, "stuck-review")
        .await
        .into_iter()
        .filter_map(|c| reviewed(c.team_id, c.repo, &c.item))
        .collect()
}

/// A config the sweep covers: the reviewer on and not killed.
fn reviewed(
    team_id: String,
    repo: String,
    item: &HashMap<String, AttributeValue>,
) -> Option<ReviewedRepo> {
    let flag = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false)
    };
    if !flag("enabled") || flag("killed") || team_id.is_empty() {
        return None;
    }
    let label = Some(s_of(item, "label"))
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| "ch-review".to_string());
    Some(ReviewedRepo {
        team_id,
        repo,
        label,
    })
}

/// Runs the sweep over every reviewed repo of every team.
pub async fn run(
    state: &WorkerState,
) -> Result<SweepReport, Box<dyn std::error::Error + Send + Sync>> {
    let repos = reviewed_repos(state).await;
    let mut report = SweepReport {
        repos: repos.len(),
        ..Default::default()
    };
    let mut installs: HashMap<String, Option<u64>> = HashMap::new();
    // Per team: reviews sent this sweep for another reviewer build.
    let mut stale_sent: HashMap<String, usize> = HashMap::new();
    // Per team: whether its token limits have room, asked once a sweep.
    let mut rooms: HashMap<String, bool> = HashMap::new();
    let mut held = super::review_reminder::BrokerHeld::default();
    // Asked before each repository: a sweep never spends the runs' share
    // of GitHub's budget, and says so once per installation.
    let mut budget =
        crate::clients::github_budget::SweepGate::new(common::github_budget::caller::SWEEP_REVIEW);
    let now = chrono::Utc::now();
    for r in repos {
        let iid = match installs.get(&r.team_id) {
            Some(v) => *v,
            None => {
                let v = super::review_reminder::team_installation_id(state, &r.team_id).await;
                installs.insert(r.team_id.clone(), v);
                v
            }
        };
        let Some(iid) = iid else {
            continue;
        };
        if held.skip(iid) || !budget.allows(state, iid, 1).await {
            continue;
        }
        let room = match rooms.get(&r.team_id) {
            Some(v) => *v,
            None => {
                let v = has_room(&r.team_id).await;
                rooms.insert(r.team_id.clone(), v);
                v
            }
        };
        let sent = stale_sent.entry(r.team_id.clone()).or_default();
        if let Err(e) = sweep_repo(state, &r, iid, now, room, &mut report, sent).await {
            warn!(repo = %r.repo, error = %e, "Stuck-review sweep failed for repo");
        }
    }
    held.log("Stuck-review sweep");
    Ok(report)
}

async fn sweep_repo(
    state: &WorkerState,
    r: &ReviewedRepo,
    installation_id: u64,
    now: chrono::DateTime<chrono::Utc>,
    room: bool,
    report: &mut SweepReport,
    stale_sent: &mut usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (owner, name) = r.repo.split_once('/').ok_or("bad repo slug")?;
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation_id,
        &state.http,
    )?;
    let pulls = github.list_open_pulls(owner, name).await?;
    for pr in pulls.as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
        // The installation's budget for this sweep is spent for now: stop
        // here (said once an hour), rather than a warning for every pull
        // request the rest of the repository has.
        if github.held() {
            break;
        }
        if pr["draft"].as_bool().unwrap_or(false) {
            continue;
        }
        let number = pr["number"].as_u64().unwrap_or(0);
        let head = pr["head"]["sha"].as_str().unwrap_or("");
        if number == 0 || head.is_empty() {
            continue;
        }
        report.open_prs += 1;
        // A "CoderHelm review" check left open long after its job was due
        // (the job stopped without ending it) never holds the PR.
        let stale = common::review_check::close_stale(
            &github,
            &common::review_check::Target {
                installation: installation_id,
                owner,
                repo: name,
                pr: number,
                head,
            },
            now.timestamp(),
            &common::review_check::pr_page(
                common::public_urls::app_url(&state.config.stage),
                owner,
                name,
                number,
            ),
        )
        .await;
        if stale > 0 {
            info!(repo = %r.repo, pr = number, head, stale, "review_sweep: completed stale CoderHelm review checks");
        }
        let records = review_records(state, &r.team_id, &r.repo, number, 10).await;
        // A pull request CoderHelm reviewed is tidied once per head per
        // window: what a push, checks finishing or a delivery that never
        // came left standing (`review_tidy`).
        if !records.is_empty() {
            let sk = format!("REVIEWTIDY#{}#{number:0>6}#{head}", r.repo);
            if super::review_pr::claim_once_ttl(
                state,
                &r.team_id,
                &sk,
                super::review_tidy::SWEEP_TIDY_TTL_SECS,
            )
            .await
            {
                match super::review_tidy::pull_request(&github, owner, name, number, Some(pr)).await
                {
                    Ok(t) if !t.is_empty() => {
                        info!(repo = %r.repo, pr = number, collapsed = t.collapse.len(), resolved = t.resolve.len(), hidden = t.minimize.len(), reviews_hidden = t.hide.len(), "review_sweep: tidied CoderHelm's reviews")
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(repo = %r.repo, pr = number, error = %e, "review_sweep: could not tidy CoderHelm's reviews")
                    }
                }
            }
        }
        let note = failure_note(state, &r.team_id, &r.repo, number).await;
        let Some(why) = again(&records, note.as_ref(), head, now, room) else {
            continue;
        };
        // A few per team per sweep: the rest wait for the next one.
        if !may_send(why, *stale_sent) {
            continue;
        }
        // Once per head: a review that keeps failing isn't re-run every tick,
        // and a verdict an older build left is reviewed once per build.
        let waited = note.as_ref().map_or("", |n| n.updated_at.as_str());
        let claim = sweep_claim(&r.repo, number, head, why, waited);
        if !super::review_pr::claim_once_ttl(state, &r.team_id, &claim, SWEEP_CLAIM_TTL_SECS).await
        {
            continue;
        }
        let mut msg = sweep_message(r, installation_id, owner, name, number, head);
        if why == OLDER_BUILD {
            msg.full_review = true;
            msg.dedup_key = format!("sweep#{head}#build{}", super::review_build::REVIEWER_BUILD);
            *stale_sent += 1;
        }
        if let (ROOM_AGAIN, Some(n)) = (why, &note) {
            // A person's own ask is asked again as theirs, so a commit that
            // already has a verdict still gets the review they wanted.
            if !n.asked.is_empty() {
                msg.trigger = n.asked.clone();
            }
            msg.dedup_key = format!("sweep#{head}#room{}", n.updated_at);
        }
        if super::review_pr::enqueue_review(state, &msg, 0).await {
            super::review_pr::note_queued(state, &msg, 0).await;
            let line = format!("{}#{number}@{}: {why}", r.repo, &head[..head.len().min(7)]);
            info!(team_id = %r.team_id, repo = %r.repo, pr = number, head, why, "review_sweep_requeued: stuck review sent again");
            report.requeued.push(line);
        }
    }
    Ok(())
}

/// The review job the sweep sends for a stuck PR's current head.
fn sweep_message(
    r: &ReviewedRepo,
    installation_id: u64,
    owner: &str,
    name: &str,
    pr: u64,
    head: &str,
) -> ReviewMessage {
    ReviewMessage {
        limit_waits: 0,
        team_id: r.team_id.clone(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number: pr,
        head_sha: head.to_string(),
        label: r.label.clone(),
        question: None,
        trigger: "sweep".to_string(),
        dedup_key: format!("sweep#{head}"),
        reply_to_comment_id: None,
        thread_root_id: None,
        mentioned: false,
        requested_by: String::new(),
        by_person: false,
        check_head: String::new(),
        attempt: 0,
        wait_secs: 0,
        reconcile_note: None,
        outstanding_work: None,
        description_hash: None,
        full_review: false,
        ack: None,
        review_checkpoint: None,
    }
}

/// The SQS body for a review job.
pub fn review_job_body(msg: &ReviewMessage) -> String {
    serde_json::to_string(&WorkerMessage::Review(msg.clone())).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(verdict: &str, posted_as: &str, at: &str, body: &str) -> ReviewRecord {
        ReviewRecord {
            verdict: verdict.into(),
            posted_as: posted_as.into(),
            head_sha: "a1b2c3d".into(),
            created_at: at.into(),
            body: body.into(),
            fingerprint: None,
            holding: Vec::new(),
            posted_body: String::new(),
            reviewer_build: crate::passes::review_build::REVIEWER_BUILD.into(),
        }
    }

    fn now() -> chrono::DateTime<chrono::Utc> {
        "2026-10-19T18:00:00Z".parse().unwrap()
    }

    /// The incident: a real request for changes, then an error review on the
    /// fix commit, then five answered questions. The sweep picks it up.
    #[test]
    fn a_pr_held_by_an_error_review_is_picked_up() {
        let records = vec![
            rec("QUESTION", "COMMENT", "2026-10-19T17:35:53Z", "fine to merge"),
            rec("QUESTION", "COMMENT", "2026-10-15T17:31:02Z", "both resolved"),
            rec(
                "REQUEST_CHANGES",
                "REQUEST_CHANGES",
                "2026-10-14T21:51:20Z",
                "Automated review could not complete (Anthropic API error (520 <unknown status code>): error code: 520 ). Requesting a human look.",
            ),
            rec("REQUEST_CHANGES", "REQUEST_CHANGES", "2026-10-14T14:16:57Z", "The PR adopts …"),
        ];
        let st = standing_review(&records).unwrap();
        assert!(st.failed);
        assert_eq!(st.verdict, "REQUEST_CHANGES");
        assert!(stuck(&records, None, "a1b2c3d", now()).is_some());
        // Not before it has stood for 30 minutes.
        let soon: chrono::DateTime<chrono::Utc> = "2026-10-14T22:00:00Z".parse().unwrap();
        assert!(stuck(&records, None, "a1b2c3d", soon).is_none());
    }

    #[test]
    fn a_pr_with_a_real_verdict_is_left_alone() {
        let records = vec![
            rec("APPROVE", "APPROVE", "2026-10-19T10:00:00Z", "Looks good."),
            rec(
                "REQUEST_CHANGES",
                "REQUEST_CHANGES",
                "2026-10-14T21:51:20Z",
                "Automated review could not complete (x).",
            ),
        ];
        assert!(stuck(&records, None, "a1b2c3d", now()).is_none());
        let rc = vec![rec(
            "REQUEST_CHANGES",
            "REQUEST_CHANGES",
            "2026-10-14T14:16:57Z",
            "A defect.",
        )];
        assert!(stuck(&rc, None, "a1b2c3d", now()).is_none());
        assert!(stuck(&[], None, "a1b2c3d", now()).is_none());
    }

    #[test]
    fn a_head_whose_retries_all_failed_is_picked_up_once_it_has_stood() {
        let note = FailureNote {
            head_sha: "a1b2c3d".into(),
            gave_up: true,
            updated_at: "2026-10-19T17:00:00Z".into(),
            ..Default::default()
        };
        let older = vec![rec(
            "REQUEST_CHANGES",
            "REQUEST_CHANGES",
            "2026-10-14T14:16:57Z",
            "A defect.",
        )];
        assert!(stuck(&older, Some(&note), "a1b2c3d", now()).is_some());
        // A newer commit gets its own review; still retrying isn't stuck.
        assert!(stuck(&older, Some(&note), "c0ffee1", now()).is_none());
        let retrying = FailureNote {
            gave_up: false,
            ..note.clone()
        };
        assert!(stuck(&older, Some(&retrying), "a1b2c3d", now()).is_none());
        // A review stored since then answers it.
        let since = vec![rec(
            "COMMENT",
            "COMMENT",
            "2026-10-19T17:10:00Z",
            "Questions",
        )];
        assert!(stuck(&since, Some(&note), "a1b2c3d", now()).is_none());
    }

    #[test]
    fn the_sweep_job_targets_the_current_head_once() {
        let r = ReviewedRepo {
            team_id: "T".into(),
            repo: "o/r".into(),
            label: "ch-review".into(),
        };
        let m = sweep_message(&r, 7, "o", "r", 42, "a1b2c3d");
        assert_eq!(m.head_sha, "a1b2c3d");
        assert_eq!(m.dedup_key, "sweep#a1b2c3d");
        assert!(m.question.is_none());
        let body: serde_json::Value = serde_json::from_str(&review_job_body(&m)).unwrap();
        assert_eq!(body["type"], "review");
        assert_eq!(body["trigger"], "sweep");
    }
}
