//! Staying with a pull request after the run that opened it finished:
//! through review, merge and deploy, with nobody pressing Retry.
//!
//! A finished run used to be woken only by an event that reached it: a
//! review, a comment, a failed GitHub Actions run. Nothing looked at the
//! pull request itself, so these were left as they were:
//!
//! - the base branch moved and the pull request now conflicts (found only
//!   when auto-merge tried to merge, once per pull request);
//! - a check went red after the run finished and reported through a commit
//!   status or another CI (no `workflow_run` event), or its event was lost;
//! - the run finished on a path that never asked for a review of its last
//!   commit, so CoderHelm's own reviewer still stood at "changes requested"
//!   on an older commit while the run read "Done";
//! - a person merged the pull request, and nothing watched its deploy.
//!
//! [`look`] reads one finished run's pull request and [`decide`] picks the
//! one thing to do about it, each done by the mechanism that already exists
//! for it (the conflict round, the fix loop, the reviewer's hand-off review,
//! the fix round on its findings, the post-merge deploy check). It runs when
//! a run completes and on the 15-minute sweep, so a lost event costs
//! minutes, not the pull request. Every act is claimed on the run record
//! against the commit it is about ([`Marks`]): the same commit never gets
//! the same act twice, however often it is looked at. A base that moves
//! under a conflict CoderHelm already refused starts no round either while
//! the refused files are as they were (`merge3::Refusals`): the merge would
//! be refused again, and nothing is run to find that out.
//!
//! Each look also writes where the pull request stands on its way to merge
//! (`common::merge_standing`), so the run page names the one true reason.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::merge_standing::{self, Standing};
use common::ui_proof::Decision;
use tracing::{info, warn};

use super::{attr_n, attr_s};
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// Finished runs are watched this long after they last changed.
pub const WATCH_DAYS: i64 = common::ui_proof::FOLLOW_DAYS;
/// Pull requests one sweep reads from GitHub; the least recently looked at
/// go first, so every one is reached.
pub const SWEEP_MAX_LOOKS: usize = 40;

/// GitHub requests one look may make when the pull request changed since
/// the last one (the pull request, its base, its checks and statuses, the
/// base's when a check fails, its approvals): a look isn't started with
/// less than this left of the sweep's budget. A look at a pull request
/// that didn't change costs none (see [`Probe`]).
pub const LOOK_REQUESTS: u64 = 8;

/// Open pull requests one sweep rebuilds for each team when their
/// description was built by an earlier writer ([`catch_up_picks`]): a team
/// with many open pull requests is caught up over several sweeps, never in
/// one burst.
pub const CATCH_UP_PER_TEAM: usize = 3;
/// The most descriptions one sweep rebuilds, all teams together.
pub const CATCH_UP_MAX: usize = 15;
/// GitHub requests one catch-up may make (the pull request, then the
/// rebuild: the pull request again, its diff, its checks, the template,
/// the save, CoderHelm's own review threads): one isn't started with less
/// than this left of the sweep's budget.
pub const CATCH_UP_REQUESTS: u64 = 10;
/// The run attribute naming the description writer version
/// (`description::WRITER`) the catch-up last brought its pull request to.
pub const DESCRIPTION_WRITER: &str = "description_writer";

/// What a look read of the pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct Seen {
    pub open: bool,
    pub merged: bool,
    pub draft: bool,
    pub head: String,
    /// The base branch's commit the pull request is compared against.
    pub base_sha: String,
    pub merge_sha: String,
    /// GitHub says it conflicts with its base (`mergeable_state` = `dirty`).
    pub conflict: bool,
    /// GitHub says the branch's rules block the merge.
    pub blocked: bool,
    /// Checks failing on the head that don't fail on the base branch too.
    pub failing: Vec<String>,
    pub checks_running: bool,
    pub reviewer_on: bool,
    /// CoderHelm's latest review verdict and the commit it is on.
    pub own_verdict: Option<(String, String)>,
    /// The head's preview isn't settled (`preview::settled`): its checks
    /// are to be started, read or its pages captured. Decided per look,
    /// never kept in the probe.
    #[serde(skip)]
    pub preview_due: bool,
    /// Nothing is due but a video a person asked for where the repository
    /// has UI proof off: theirs alone ([`Act::ShowVideo`]).
    #[serde(skip)]
    pub video_alone: bool,
}

/// What the last look read from GitHub, kept on the run (`watch_probe`):
/// the validator of each read and what they came to. The next look asks
/// GitHub only whether any of those reads changed (conditional requests,
/// which cost nothing of the hourly budget while unchanged) and, when none
/// did, decides from this. A pull request nobody touched is looked at
/// every 15 minutes for free.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct Probe {
    /// URL and `ETag` of each read.
    pub validators: Vec<(String, String)>,
    pub seen: Seen,
    /// A person's approval on the head, when the look read approvals.
    pub human_approved: bool,
}

impl Probe {
    pub const FIELD: &'static str = "watch_probe";
    /// The most reads a probe keeps: a look that made more (a long list of
    /// reviews) is read in full every time.
    pub const MAX_VALIDATORS: usize = 12;

    pub fn parse(json: &str) -> Option<Probe> {
        serde_json::from_str::<Probe>(json)
            .ok()
            .filter(|p| !p.validators.is_empty())
    }

    /// The probe to keep after a full look, or "" when it can't stand in
    /// for one (a read without a validator, or too many).
    pub fn to_json(&self) -> String {
        if self.validators.is_empty() || self.validators.len() > Self::MAX_VALIDATORS {
            return String::new();
        }
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// What was already done, each against the commit it was done for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Marks {
    /// The base commit a conflict round was started against.
    pub conflict_base: String,
    /// The head whose red checks were sent to the fix loop (or judged not
    /// this change's, see `flaky`).
    pub ci_head: String,
    /// The head a review was asked for.
    pub review_head: String,
    /// The head whose review findings got a fix round (or were deferred).
    pub findings_head: String,
    /// The merge commit whose deploy is watched.
    pub deploy_sha: String,
    /// The unfinished round (by when it stopped) that was run again after
    /// GitHub's limit ended it.
    pub limit_at: String,
}

impl Marks {
    pub const CONFLICT: &'static str = "watch_conflict_base";
    pub const CI: &'static str = "watch_ci_head";
    pub const REVIEW: &'static str = "watch_review_head";
    pub const FINDINGS: &'static str = "watch_findings_head";
    pub const DEPLOY: &'static str = "watch_deploy_sha";
    pub const LIMIT: &'static str = "watch_limit_at";
    /// The head whose refused conflict a person was told of, once.
    pub const CONFLICT_TOLD: &'static str = "watch_conflict_told";

    pub fn of_item(item: &HashMap<String, AttributeValue>) -> Marks {
        let s = |k: &str| {
            item.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        Marks {
            conflict_base: s(Self::CONFLICT),
            ci_head: s(Self::CI),
            review_head: s(Self::REVIEW),
            findings_head: s(Self::FINDINGS),
            deploy_sha: s(Self::DEPLOY),
            limit_at: s(Self::LIMIT),
        }
    }
}

/// The one thing to do about a finished run's pull request now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Act {
    Nothing,
    /// Merge the base in and resolve the conflict (`resume::start_conflict_round`).
    ResolveConflict,
    /// Send the red checks to the fix loop (`feedback`, as a late failed
    /// workflow run is).
    FixCi(Vec<String>),
    /// Ask CoderHelm's reviewer for its verdict on the head
    /// (`review_pr::review_for_ready`).
    ReviewHead,
    /// Take the review's findings on the head in a fix round
    /// (`resume::queue_own_review_round`).
    FixFindings,
    /// Watch the merge commit's deploy (`health_check`).
    WatchDeploy,
    /// Run again the round GitHub's rate limit, or an older reader's fixed
    /// count of steps, ended (the round's record, by when it stopped):
    /// `resume::resume_limit_ended`.
    ResumeRound(String),
    /// Start, read or capture the head's preview (`preview::advance`,
    /// `preview::capture`): a skipped preview or end-to-end check that
    /// covers the change is closed by CoderHelm, also on pull requests
    /// whose run finished before this existed.
    Preview,
    /// Make the video a person asked for where the repository has UI proof
    /// off, and show it. Nothing else is done on the way or follows: no
    /// description is built again, no test of the criteria is started, and
    /// the run isn't put back to work.
    ShowVideo,
    /// Run the proof the run's own review asks for and its sandbox
    /// couldn't reach, along its routes (`proof_routes::advance`), and hand
    /// the result to the review of the head ([`proof_due`]).
    ProveOwed,
}

impl Act {
    /// The mark that claims it, and the commit it is claimed against.
    pub fn claim(&self, seen: &Seen) -> Option<(&'static str, String)> {
        match self {
            Act::Nothing => None,
            Act::ResolveConflict => Some((Marks::CONFLICT, seen.base_sha.clone())),
            Act::FixCi(_) => Some((Marks::CI, seen.head.clone())),
            Act::ReviewHead => Some((Marks::REVIEW, seen.head.clone())),
            Act::FixFindings => Some((Marks::FINDINGS, seen.head.clone())),
            Act::WatchDeploy => Some((Marks::DEPLOY, seen.merge_sha.clone())),
            Act::ResumeRound(at) => Some((Marks::LIMIT, at.clone())),
            // Done on every look until the head's preview is settled; each
            // step of it is idempotent per head (`preview_state`).
            Act::Preview => None,
            // The ask is claimed when its proof is (`ui_proof::CLAIM_RULE`).
            Act::ShowVideo => None,
            // Each step is kept on the run's plan for the head
            // (`proof_routes`), which ends once its result is handed over.
            Act::ProveOwed => None,
        }
    }
}

/// Run statuses whose pull request nobody else is working: the run ended
/// with its work on the pull request.
pub fn watched(status: &str) -> bool {
    matches!(
        status,
        common::run_status::COMPLETED | common::run_status::SUCCESS | "merged"
    )
}

/// Run statuses whose merged pull request is followed through its deploy:
/// every finished one, and one a person ended (closed by hand, cancelled)
/// or that failed, since the merge still shipped the change. A person's
/// merge and CoderHelm's go through the same follow ([`Act::WatchDeploy`]).
pub fn follows_merge(status: &str) -> bool {
    watched(status)
        || matches!(
            status,
            common::run_status::CLOSED | common::run_status::CANCELLED | common::run_status::FAILED
        )
}

/// What to do, first need first. A merged pull request gets its deploy
/// watched and its release followed, whatever the run's status says
/// ([`follows_merge`]); a closed one nothing. An open one: a conflict before anything
/// (nothing else can be judged on a branch that can't merge), then red
/// checks, then the reviewer's verdict on the head: none on this commit
/// asks for one, and changes requested on this commit are fixed. Each only
/// once per commit.
pub fn decide(status: &str, seen: &Seen, marks: &Marks) -> Act {
    if seen.merged {
        return if follows_merge(status)
            && !seen.merge_sha.is_empty()
            && marks.deploy_sha != seen.merge_sha
        {
            Act::WatchDeploy
        } else {
            Act::Nothing
        };
    }
    if !watched(status) || !seen.open || seen.head.is_empty() {
        return Act::Nothing;
    }
    if seen.conflict {
        return if !seen.base_sha.is_empty() && marks.conflict_base != seen.base_sha {
            Act::ResolveConflict
        } else {
            Act::Nothing
        };
    }
    if !seen.failing.is_empty() && !seen.checks_running {
        return if marks.ci_head != seen.head {
            Act::FixCi(seen.failing.clone())
        } else {
            Act::Nothing
        };
    }
    if !seen.reviewer_on {
        return Act::Nothing;
    }
    match &seen.own_verdict {
        Some((verdict, sha)) if sha == &seen.head => {
            if verdict == "REQUEST_CHANGES" && marks.findings_head != seen.head {
                Act::FixFindings
            } else {
                Act::Nothing
            }
        }
        // No verdict, or one on an older commit.
        _ if marks.review_head != seen.head => Act::ReviewHead,
        _ => Act::Nothing,
    }
}

/// [`decide`], then the preview when nothing else is needed: a conflict,
/// red checks and the review come first, the preview never waits behind
/// nothing.
pub fn decide_all(status: &str, seen: &Seen, marks: &Marks) -> Act {
    match decide(status, seen, marks) {
        Act::Nothing if watched(status) && seen.open && !seen.merged && seen.preview_due => {
            if seen.video_alone {
                Act::ShowVideo
            } else {
                Act::Preview
            }
        }
        a => a,
    }
}

/// Whether the head's preview needs a look: the change's recorded state is
/// of another head or not settled. A look that read nothing new (`fresh`
/// false) leaves a pending preview until `preview_find::POLL_SECS` after
/// its last look (`now`): a host's deploy finishing changes nothing else
/// on the pull request, and the wait is bounded (`preview::settle`).
pub fn preview_due(stored: &str, head: &str, fresh: bool, now: &str) -> bool {
    if head.is_empty() {
        return false;
    }
    match common::preview::State::from_json(stored) {
        None => true,
        Some(st) if st.head != head => true,
        Some(st) if super::preview::settled(&st, head) => false,
        // Its checks were skipped by the repository's own workflow: only
        // something new on the pull request (the label put on again) can
        // change that.
        Some(st) if !st.pending() && !st.skipped.is_empty() => fresh,
        // Ready: its pages are captured now, whatever else changed.
        Some(st) if st.stage == common::preview::Stage::Ready => true,
        Some(st) => {
            fresh
                || common::preview_find::seconds_between(&st.looked_at, now)
                    >= common::preview_find::POLL_SECS
        }
    }
}

/// Whether the head's UI proof is still to be made: its preview reading is
/// settled on this head, and no UI proof of this head is kept, or a person
/// asked for a video (`common::ui_proof::due`). `simulator`: the
/// repository's proofs run on one, where `ui_proof_expo` queues them.
pub fn ui_proof_due(stored: &str, preview: &str, head: &str, asked: bool, simulator: bool) -> bool {
    let Some(pv) = common::preview::State::from_json(preview).filter(|p| p.head == head) else {
        return false;
    };
    common::ui_proof::due(stored, head, !pv.pending(), asked, simulator)
}

/// Whether the head's proof only waits for the head's other checks, as it
/// did on the last look (`wait`, `common::ui_proof::Wait`): nothing is due
/// then, and the rest of the watch goes on. `fresh`: this look read
/// something new. `says`: the head's check is to say it.
pub fn ui_proof_rests(wait: &str, head: &str, fresh: bool, now: i64, says: bool) -> bool {
    common::ui_proof::Wait::from_json(wait).is_some_and(|w| w.rests(head, fresh, now, says))
}

/// The act left once the preview was looked at: a look for the UI proof
/// alone that moved nothing was no act, and nothing waits behind it.
pub fn after_preview(act: Act, performed: Performed, preview_due: bool) -> Act {
    let looked = act == Act::ShowVideo || (act == Act::Preview && !preview_due);
    if looked && performed == Performed::NotStarted {
        return Act::Nothing;
    }
    act
}

/// Whether the proof the run's own review asks for is owed on the head: the
/// review asks for changes on this very head, its findings already had their
/// fix round here (so nothing else picks them up), and one of them is a
/// repeat run CoderHelm's sandbox couldn't reach (`owed`, from the run's
/// ledger: `own_review_ledger::Ledger::owed_proofs`). A pull request once
/// sat a week this way. Done until the proof's plan for the head (`plan`)
/// handed its result over. Pull requests whose run finished before this
/// existed are picked up by the same sweep.
pub fn proof_due(status: &str, seen: &Seen, marks: &Marks, owed: &[String], plan: &str) -> bool {
    let changes =
        matches!(&seen.own_verdict, Some((v, sha)) if v == "REQUEST_CHANGES" && *sha == seen.head);
    let handed = common::e2e::proof_routes::Plan::of_json(plan)
        .is_some_and(|p| p.head == seen.head && p.reported);
    watched(status)
        && status != "merged"
        && seen.open
        && !seen.merged
        && !seen.head.is_empty()
        && seen.reviewer_on
        && changes
        && marks.findings_head == seen.head
        && !owed.is_empty()
        && !handed
}

/// The round to run again before anything else is decided: one GitHub's
/// rate limit ended (`limit_ended`: when that round stopped, "" when the
/// run's last round wasn't ended by a limit), on a pull request still open,
/// once per such round. A limit is never how a round ends: before a limit
/// was waited out everywhere, a round that met one was left "didn't
/// finish" and its review's findings were deferred to a person. The sweep
/// runs only while GitHub's budget has room for it (`SweepGate`), so the
/// round starts again once the budget allows, with nobody pressing Resume.
pub fn resume_after_limit(
    status: &str,
    seen: &Seen,
    marks: &Marks,
    limit_ended: &str,
) -> Option<Act> {
    let open = seen.open && !seen.merged;
    (watched(status) && status != "merged" && open && !limit_ended.is_empty())
        .then(|| limit_ended.to_string())
        .filter(|at| marks.limit_at != *at)
        .map(Act::ResumeRound)
}

/// One finished run and its pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Candidate {
    pub team_id: String,
    pub run_id: String,
    pub status: String,
    pub owner: String,
    pub repo: String,
    pub pr: u64,
    pub installation_id: u64,
    pub base_branch: String,
    pub marks: Marks,
    /// When it was last looked at (RFC 3339), empty when never.
    pub looked_at: String,
    /// The standing last written, to write only a change.
    pub standing: String,
    /// The last look's [`Probe`], as stored ("" when none).
    pub probe: String,
    /// When the run's last round stopped, if it is one that runs again by
    /// itself (`round::runs_again`: GitHub's rate limit, or an older
    /// reader's fixed count of steps); "" otherwise.
    pub limit_ended: String,
    /// The description writer version the catch-up last brought the pull
    /// request to ("" when never).
    pub writer: String,
    /// When the run last changed (RFC 3339).
    pub updated_at: String,
    /// The head's preview as last recorded (`preview_state`), "" when none.
    pub preview: String,
    /// The head's UI proof as last recorded (`ui_proof`), "" when none.
    pub ui_proof: String,
    /// A person asked for a video of it (`common::ui_proof::Ask`).
    pub video_asked: bool,
    /// What it waits for (`common::ui_proof::Wait`), "" when nothing.
    pub ui_wait: String,
    /// The newest head a UI proof was written down for
    /// (`common::ui_proof::HEAD_FIELD`), "" when none.
    pub ui_head: String,
    /// The head whose UI proof check doesn't say yet what the run keeps
    /// (`common::ui_proof::UNSAID_FIELD`).
    pub ui_unsaid: String,
    /// The run ended failed on red checks and its only pull request is
    /// recorded as merged: nothing failed ([`settle_merged`]).
    pub merged_red: bool,
    /// Why the pull request is still a draft, as recorded (`draft_hold`).
    pub hold: Option<common::draft_hold::DraftHold>,
    /// The repository's checks passed on the head (`ci_last`).
    pub checks_passed: bool,
    /// Its pull request is held as a draft (`draft_hold` on the run): the
    /// run's work waits on CoderHelm's next look, so it is looked at first.
    pub draft_held: bool,
    /// Its own review's findings whose repeat proof the sandbox couldn't
    /// reach (`own_review_ledger::Ledger::owed_proofs`).
    pub owed_proofs: Vec<String>,
    /// The proof's plan for the head, as kept (`proof_routes`), "" when none.
    pub proof_plan: String,
    /// The run's plan, repository by repository (`plan_repos`), when it
    /// spans several.
    pub plan: Option<common::plan_repos::PlanRepos>,
    /// The merges of the pull request CoderHelm refused for good, each
    /// with the three versions it was about (`merge3::Refusals`).
    pub refused: super::merge3::Refusals,
    /// The person the run's pull request is for: who started the run, when
    /// the record says ("" otherwise).
    pub person: String,
    /// What outside the code its red check waits on (`outside_wait`), and
    /// the record as stored ("" when none).
    pub outside: Option<common::outside_cause::Kept>,
    pub outside_json: String,
}

impl Candidate {
    /// What the pull request waits on with `standing` (`waiting_line`).
    pub fn waiting_line(&self, standing: Option<&Standing>) -> String {
        let preview = common::preview::State::from_json(&self.preview);
        common::waiting_line::line(&common::waiting_line::Inputs {
            pr: self.pr,
            standing,
            hold: self.hold.as_ref(),
            preview: preview.as_ref(),
            checks_passed: self.checks_passed,
        })
    }
}

pub fn candidate_of(item: &HashMap<String, AttributeValue>) -> Option<Candidate> {
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let pr = n("pr_number");
    let (owner, repo) = common::pr_outcome::parse_pr_url(&s("pr_url"))
        .filter(|(_, _, num)| *num == pr)
        .map(|(o, r, _)| (o, r))
        .or_else(|| {
            let full = s("repo");
            let (o, r) = full.split_once('/')?;
            Some((o.to_string(), r.to_string()))
        })?;
    let c = Candidate {
        team_id: s("team_id"),
        run_id: s("run_id"),
        status: s("status"),
        owner,
        repo,
        pr,
        installation_id: n("installation_id"),
        base_branch: s("base_branch"),
        marks: Marks::of_item(item),
        looked_at: s("watch_looked_at"),
        standing: s(merge_standing::FIELD),
        probe: s(Probe::FIELD),
        limit_ended: common::run_round::Incomplete::from_item(item)
            .filter(|inc| !inc.held && super::round::runs_again(&inc.reason))
            .map(|inc| inc.at)
            .unwrap_or_default(),
        writer: s(DESCRIPTION_WRITER),
        updated_at: s("updated_at"),
        preview: s(common::preview::FIELD),
        ui_proof: s(common::ui_proof::FIELD),
        video_asked: item.contains_key(common::ui_proof::ASK_FIELD),
        ui_wait: s(common::ui_proof::WAIT_FIELD),
        ui_head: s(common::ui_proof::HEAD_FIELD),
        ui_unsaid: s(common::ui_proof::UNSAID_FIELD),
        merged_red: s("status") == common::run_status::FAILED
            && s("error_kind") == RED_CI
            && s("pr_outcome") == "merged"
            && common::run_prs::from_item(item).len() <= 1,
        hold: common::draft_hold::DraftHold::of_item(item),
        checks_passed: s("ci_last") == "passed",
        draft_held: item.contains_key(common::draft_hold::FIELD),
        owed_proofs: super::own_review_ledger::of_item(item).owed_proofs(),
        proof_plan: s(common::e2e::proof_routes::FIELD),
        plan: super::plan_continue::of_item(item),
        refused: super::merge3::Refusals::parse(&s(super::merge3::REFUSED_FIELD)),
        person: ["started_by_login", "requested_by", "created_by"]
            .iter()
            .map(|k| s(k))
            .find(|v| !v.is_empty())
            .unwrap_or_default(),
        outside: common::outside_cause::Kept::of_run(
            &s("ci_end"),
            &s(common::outside_cause::FIELD),
            &s("ci_cause"),
            &s(Marks::CI),
        ),
        outside_json: s(common::outside_cause::FIELD),
    };
    (pr > 0 && c.installation_id > 0 && !c.team_id.is_empty() && !c.run_id.is_empty()).then_some(c)
}

/// The candidates a sweep reads: pull requests held as drafts first (their
/// run's work waits on this look), then least recently looked at first. A
/// held draft once went three sweeps without a look while the sweep's
/// hourly budget went to merged pull requests looked at less recently.
pub fn order(mut all: Vec<Candidate>, max: usize) -> Vec<Candidate> {
    all.sort_by(|a, b| {
        b.draft_held
            .cmp(&a.draft_held)
            .then_with(|| a.looked_at.cmp(&b.looked_at))
            .then_with(|| a.run_id.cmp(&b.run_id))
    });
    all.truncate(max);
    all
}

/// Whether a run's open pull request is the catch-up's to rebuild: a run
/// that ended with its pull request still CoderHelm's (whatever the age of
/// the run), and not yet brought to this writer. A run in flight rebuilds
/// its own description at every step; one a person cancelled or closed, or
/// one retried or archived, is left; a merged one has nothing to rebuild.
pub fn needs_catch_up(c: &Candidate) -> bool {
    use common::run_status as rs;
    let left = rs::IN_FLIGHT.contains(&c.status.as_str())
        || rs::ENDED_BY_PERSON.contains(&c.status.as_str())
        || [rs::MERGED, rs::RETRIED, rs::ARCHIVED].contains(&c.status.as_str());
    !left && c.writer != super::description::WRITER.to_string()
}

/// The pull requests one sweep's catch-up reads: at most `per_team` for
/// each team and `max` in all, the most recently changed run first (the
/// pull requests people are reading now). The rest are reached by the next
/// sweeps, as each one done is marked ([`DESCRIPTION_WRITER`]).
pub fn catch_up_picks(all: Vec<Candidate>, per_team: usize, max: usize) -> Vec<Candidate> {
    let mut all: Vec<Candidate> = all.into_iter().filter(needs_catch_up).collect();
    all.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.run_id.cmp(&b.run_id))
    });
    let mut per: HashMap<String, usize> = HashMap::new();
    let mut picks = Vec::new();
    for c in all {
        if picks.len() >= max {
            break;
        }
        let n = per.entry(c.team_id.clone()).or_default();
        if *n >= per_team {
            continue;
        }
        *n += 1;
        picks.push(c);
    }
    picks
}

/// Names of checks failing in a listing (the newest run of each name).
pub(crate) fn failing_names(listing: &serde_json::Value) -> (Vec<String>, bool) {
    let checks = super::reviewer_guide::checks_of(listing);
    let running = checks
        .iter()
        .any(|c| c.state == super::reviewer_guide::State::Running);
    // CoderHelm's own checks (its review, its UI proof) are never CI to fix.
    let failing = checks
        .into_iter()
        .filter(|c| c.state == super::reviewer_guide::State::Failed)
        .filter(|c| !super::is_own_login(&c.name))
        .map(|c| c.name)
        .collect();
    (failing, running)
}

/// Claims `field` = `value` on the run: false when it already is (the act
/// was done for this commit).
pub(super) async fn claim(state: &WorkerState, c: &Candidate, field: &str, value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("SET #f = :v")
        .condition_expression("attribute_exists(run_id) AND (attribute_not_exists(#f) OR #f <> :v)")
        .expression_attribute_names("#f", field)
        .expression_attribute_values(":v", attr_s(value))
        .send()
        .await
        .is_ok()
}

/// Gives a claim back when the act could not be started, so the next look
/// tries again.
pub(super) async fn release(state: &WorkerState, c: &Candidate, field: &str, value: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("REMOVE #f")
        .condition_expression("#f = :v")
        .expression_attribute_names("#f", field)
        .expression_attribute_values(":v", attr_s(value))
        .send()
        .await;
}

/// Marks a head's red checks as dealt with (judged not this change's, see
/// `flaky`): the sweep doesn't send them to the fix loop.
/// The two-way proof's items for the head, then the trace's
/// (`common::trace::coder_items`, which already leaves out what the proof
/// sends), each once: one fix round works them all.
pub fn with_trace_items(mut items: Vec<String>, trace: Vec<String>) -> Vec<String> {
    for t in trace {
        if !items.contains(&t) {
            items.push(t);
        }
    }
    items
}

pub(crate) async fn mark_ci_head(state: &WorkerState, team_id: &str, run_id: &str, head: &str) {
    if head.is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", Marks::CI)
        .expression_attribute_values(":v", attr_s(head))
        .send()
        .await;
}

async fn read(state: &WorkerState, github: &GitHubClient, c: &Candidate) -> Option<Seen> {
    let pr = github
        .get_pull_request(&c.owner, &c.repo, c.pr)
        .await
        .map_err(|e| warn!(run_id = %c.run_id, pr = c.pr, error = %e, "PR watch: could not read the pull request"))
        .ok()?;
    let text = |p: &str| {
        pr.pointer(p)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    };
    let mut seen = Seen {
        open: pr["state"].as_str() == Some("open"),
        merged: pr["merged"].as_bool().unwrap_or(false),
        draft: pr["draft"].as_bool().unwrap_or(false),
        head: text("/head/sha"),
        base_sha: text("/base/sha"),
        merge_sha: text("/merge_commit_sha"),
        conflict: common::merge_gate::is_conflict(&pr),
        blocked: pr["mergeable_state"].as_str() == Some("blocked"),
        ..Default::default()
    };
    if !seen.open {
        return Some(seen);
    }
    // The base's own head, not the commit the pull request was opened on:
    // a conflict is claimed against the base as it stands.
    let base_ref = text("/base/ref");
    if let Ok(sha) = github.get_ref(&c.owner, &c.repo, &base_ref).await {
        seen.base_sha = sha;
    }
    if let Ok(listing) = github.list_ci_for_ref(&c.owner, &c.repo, &seen.head).await {
        let (mut failing, running) = failing_names(&listing);
        // A covering check's failure a later skipped run hides from the
        // newest check of its name is failing too (`preview::hidden_failures`).
        let covers = common::preview::State::from_json(&c.preview)
            .map(|st| st.covers)
            .unwrap_or_default();
        for h in super::preview::hidden_failures(&listing, &covers) {
            if !failing.contains(&h) {
                failing.push(h);
            }
        }
        seen.checks_running = running;
        if !failing.is_empty() {
            let on_base = match github.list_ci_for_ref(&c.owner, &c.repo, &base_ref).await {
                Ok(b) => failing_names(&b).0,
                Err(_) => Vec::new(),
            };
            seen.failing = failing
                .into_iter()
                .filter(|n| !on_base.contains(n))
                .collect();
        }
    }
    seen.reviewer_on =
        super::review_pr::reviewer_enabled(state, &c.team_id, &c.owner, &c.repo).await;
    seen.own_verdict =
        super::review_pr::own_verdict(state, &c.team_id, &c.owner, &c.repo, c.pr).await;
    Some(seen)
}

async fn send_ci_fix(state: &WorkerState, c: &Candidate) -> bool {
    if state.config.feedback_queue_url.is_empty() {
        return false;
    }
    let body = serde_json::json!({
        "type": "feedback",
        "team_id": c.team_id,
        "installation_id": c.installation_id,
        "run_id": c.run_id,
        "repo_owner": c.owner,
        "repo_name": c.repo,
        "pr_number": c.pr,
        // 0: the fix loop reads the pull request's failing checks itself.
        "review_id": 0,
        "review_body": "",
        "comments": [],
        "trigger_author": "",
    });
    state
        .sqs
        .send_message()
        .queue_url(&state.config.feedback_queue_url)
        .message_body(body.to_string())
        .send()
        .await
        .is_ok()
}

/// What came of an act: work CoderHelm started (a review, a round), an act
/// that settled the pull request with nothing left running (the findings
/// deferred with their reasons), or nothing started (its claim is given
/// back). Only `Started` is CoderHelm working on the pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Performed {
    Started,
    Settled,
    NotStarted,
}

impl From<bool> for Performed {
    fn from(started: bool) -> Self {
        if started {
            Performed::Started
        } else {
            Performed::NotStarted
        }
    }
}

/// Whether the pull request's standing says CoderHelm is working on it:
/// only for work an act started now, or while the run itself is in flight.
/// An act that settled the pull request (its findings deferred) and a
/// finished run are never "working".
pub fn is_working(act: &Act, performed: Performed, status: &str) -> bool {
    let started = performed == Performed::Started
        && matches!(
            act,
            Act::ReviewHead
                | Act::FixFindings
                | Act::ResolveConflict
                | Act::ResumeRound(_)
                | Act::ProveOwed
        );
    started || common::run_status::IN_FLIGHT.contains(&status)
}

/// The conflict CoderHelm refused to resolve that still holds the pull
/// request, for its standing: the pull request conflicts, nothing of
/// CoderHelm's is working on it, and the refusal stands. It stands when this
/// look found the refused files unchanged on the moved base (`stands_now`),
/// or when a conflict round already took this very base (its mark) and the
/// refusal it kept was made at this head. A branch that moved since is a
/// new conflict: CoderHelm tries it again. Pure.
pub fn conflict_refusal(
    seen: &Seen,
    marks: &Marks,
    refused: &super::merge3::Refusals,
    stands_now: bool,
    working: bool,
) -> Option<merge_standing::ConflictRefused> {
    if !seen.open || seen.merged || !seen.conflict || working || seen.head.is_empty() {
        return None;
    }
    let taken = !seen.base_sha.is_empty() && marks.conflict_base == seen.base_sha;
    if !stands_now && !taken {
        return None;
    }
    refused
        .files
        .iter()
        .rev()
        .find(|f| f.head == seen.head)
        .map(|f| merge_standing::ConflictRefused {
            path: f.path.clone(),
            why: f.why.clone(),
        })
}

/// What tells the pull request's person of a refused conflict, once per
/// head: `None` when the round's own question already asked them (a
/// contested hunk, shown with both versions on the pull request), else the
/// note. Pure.
pub fn conflict_note(
    standing: &Standing,
    refused: &super::merge3::Refusals,
    head: &str,
    person: &str,
) -> Option<String> {
    if standing.code != "conflict_refused" {
        return None;
    }
    let asked = refused
        .files
        .iter()
        .any(|f| f.head == head && f.contested.is_some());
    if asked {
        return None;
    }
    let who = if person.is_empty() || person.contains("[bot]") {
        String::new()
    } else {
        format!("@{person}, ")
    };
    let ask = standing
        .person_only()
        .map(|p| p.line())
        .unwrap_or_else(|| "Needs a person to resolve the conflict on the branch".into());
    Some(format!(
        "{who}{} {}. {}",
        standing.text,
        ask.trim_end_matches('.'),
        standing.next
    ))
}

/// The listed findings of a run that ended become review notes on the pull
/// request, and the draft is decided again (`ready::settle`), which marks it
/// ready when nothing a person must decide holds it.
async fn settle_ended_findings(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    body: &str,
) -> Performed {
    let now = super::own_review::settle_as_notes(body, super::own_review::ENDED_WHY);
    if now != body {
        if let Err(e) =
            crate::passes::description::save(github, &c.owner, &c.repo, c.pr, &now).await
        {
            warn!(run_id = %c.run_id, error = %e, "PR watch: could not list the ended run's findings as review notes");
            return Performed::NotStarted;
        }
    }
    info!(run_id = %c.run_id, pr = c.pr, "PR watch: the run ended, so its review's findings are review notes; deciding the draft again");
    let mut ctx = super::ready::Ctx::new(state, github, &c.team_id, &c.owner, &c.repo, c.pr);
    ctx.run_id = c.run_id.clone();
    let outcome = super::ready::settle(&ctx).await;
    info!(run_id = %c.run_id, pr = c.pr, ?outcome, "PR watch: the ended run's draft decided again");
    Performed::Settled
}

/// Does `act`, and says what came of it ([`Performed`]).
async fn perform(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    seen: &Seen,
    act: &Act,
) -> Performed {
    // One person's: the pull request is left as it is, its description too.
    if *act == Act::ShowVideo {
        return show_video(state, github, c).await;
    }
    // Whatever the watch does next rests on a description of this head.
    super::description::reconcile_run(
        state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
    )
    .await;
    match act {
        Act::Nothing | Act::ShowVideo => Performed::Settled,
        Act::Preview => preview(state, github, c).await,
        Act::ProveOwed => prove_owed(state, github, c, seen).await,
        Act::ResolveConflict => super::resume::start_conflict_round(
            state,
            &c.team_id,
            c.installation_id,
            &c.owner,
            &c.repo,
            c.pr,
        )
        .await
        .into(),
        Act::FixCi(_) => send_ci_fix(state, c).await.into(),
        Act::ReviewHead => review_head(state, c, &seen.head).await,
        Act::FixFindings => {
            let body = github
                .get_pull_request(&c.owner, &c.repo, c.pr)
                .await
                .ok()
                .and_then(|p| p["body"].as_str().map(str::to_string))
                .unwrap_or_default();
            let items = super::own_review::listed(&body);
            // A run that ended runs no round (`own_review::run_ended`, the run's
            // status the one source of truth): its review's findings become
            // review notes and the draft is decided again, never a fix round
            // started after the run said it was done.
            if !items.is_empty() && super::own_review::run_ended(&c.status, false) {
                return settle_ended_findings(state, github, c, &body).await;
            }
            if items.is_empty() {
                // The verdict asks for changes and the description lists
                // none: they disagree, and a placeholder is never deferred
                // as if it were a finding. The head is reviewed again, with
                // what the run settled read (`own_review_ledger`).
                return review_head(state, c, &seen.head).await;
            }
            match super::resume::queue_own_review_round(
                state, github, &c.team_id, &c.run_id, &seen.head, &items,
            )
            .await
            {
                super::resume::OwnRound::Fixing => Performed::Started,
                // CoderHelm's own limit: alerted, never deferred, never a
                // person's. Nothing runs on it now; its review keeps asking
                // and the next code version's look takes it again.
                super::resume::OwnRound::Own(lines) => {
                    info!(run_id = %c.run_id, open = lines.len(), "PR watch: CoderHelm's own limit on its review's findings; alerted, not deferred");
                    Performed::NotStarted
                }
                super::resume::OwnRound::Defer(lines) => {
                    let lines = lines.into_lines();
                    // Every finding left is settled with its own reason (a
                    // person-gate reason, or the ticket's words): listed on
                    // the pull request, and the head reviewed again so its
                    // verdict says what is actually left.
                    let why = "each with the reason it is not fixed in the code";
                    let now = super::own_review::defer_findings(&body, &lines, why);
                    if now != body {
                        if let Err(e) =
                            crate::passes::description::save(github, &c.owner, &c.repo, c.pr, &now)
                                .await
                        {
                            warn!(run_id = %c.run_id, error = %e, "PR watch: could not list the deferred findings");
                        }
                    }
                    super::add_progress_note(
                        state,
                        &c.team_id,
                        &c.run_id,
                        &super::own_review::finish_reason(&lines, why),
                    )
                    .await;
                    match review_head(state, c, &seen.head).await {
                        Performed::Started => Performed::Started,
                        // Settled with reasons: nothing runs on it.
                        _ => Performed::Settled,
                    }
                }
                super::resume::OwnRound::Later(why) => {
                    info!(run_id = %c.run_id, why = %why, "PR watch: no fix round for the review's findings this moment");
                    Performed::NotStarted
                }
            }
        }
        Act::ResumeRound(_) => {
            super::resume::resume_limit_ended(state, &c.team_id, &c.run_id, c.installation_id)
                .await
                .into()
        }
        Act::WatchDeploy => {
            // The release follows the same merge: the deploys that run for
            // its files, staging then production by the repository's own
            // path (the tag under one approval when the team asks for it).
            super::release_run::follow_merge(
                state,
                github,
                &c.team_id,
                c.installation_id,
                (&c.owner, &c.repo, c.pr),
                &c.run_id,
            )
            .await;
            super::health_check::schedule_own(
                state,
                github,
                &c.team_id,
                c.installation_id,
                (&c.owner, &c.repo, c.pr),
                &c.base_branch,
                &seen.merge_sha,
            )
            .await
            .into()
        }
    }
}

/// Captures at most one preview per process at a time: a capture runs a
/// sandbox build for minutes, and a sweep looks at many pull requests.
static CAPTURING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Runs at most one UI proof per process at a time, for the same reason.
static UI_PROVING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Makes the video one person asked for and puts its block in the
/// description and its result on its check: nothing else, whatever it found.
/// The preview is read as it is kept; it isn't moved on for it.
async fn show_video(state: &WorkerState, github: &GitHubClient, c: &Candidate) -> Performed {
    let (Ok(pr), Some(pv)) = (
        github.get_pull_request(&c.owner, &c.repo, c.pr).await,
        common::preview::State::from_json(&c.preview),
    ) else {
        return Performed::NotStarted;
    };
    if pr["head"]["sha"].as_str() != Some(pv.head.as_str())
        || UI_PROVING.swap(true, std::sync::atomic::Ordering::SeqCst)
    {
        return Performed::NotStarted;
    }
    let p = super::preview::Pr {
        team_id: &c.team_id,
        run_id: &c.run_id,
        owner: &c.owner,
        repo: &c.repo,
        number: c.pr,
    };
    let made = super::ui_proof::prove(state, github, p, &pv, &pr).await;
    UI_PROVING.store(false, std::sync::atomic::Ordering::SeqCst);
    let (Some(ui), true) = (made.st, made.fresh) else {
        return Performed::NotStarted;
    };
    follow_proof(state, github, c, &ui).await;
    Performed::Settled
}

/// Does what a proof made now leads to, as [`Decision`] says: its block or
/// the description built again, its check, and what fails to the coder.
/// Whether the description was built again.
async fn follow_proof(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    ui: &common::ui_proof::State,
) -> bool {
    use common::ui_proof::decision::Description;
    let p = super::preview::Pr {
        team_id: &c.team_id,
        run_id: &c.run_id,
        owner: &c.owner,
        repo: &c.repo,
        number: c.pr,
    };
    let follows = Decision::of(ui);
    let rebuilt = match follows.description() {
        Description::OwnBlock => {
            super::ui_proof::show(state, github, &p, ui).await;
            false
        }
        Description::Rebuilt => {
            super::description::rebuild_run(
                state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
            )
            .await;
            true
        }
    };
    super::ui_proof::say_kept(state, github, &p, &ui.head).await;
    let items = follows.coder();
    if !items.is_empty() {
        let queued = super::resume::queue_own_review_round(
            state, github, &c.team_id, &c.run_id, &ui.head, items,
        )
        .await;
        info!(run_id = %c.run_id, pr = c.pr, items = items.len(), queued = ?matches!(queued, super::resume::OwnRound::Fixing), "PR watch: the UI proof sent work back to the coder");
    }
    rebuilt
}

/// Moves the head's preview on: starts its checks, reads them, captures
/// the pages once it is up. When what the description or the ready
/// decision reads changed, the description is rebuilt and the ready
/// decision asked again.
async fn preview(state: &WorkerState, github: &GitHubClient, c: &Candidate) -> Performed {
    let Ok(pr) = github.get_pull_request(&c.owner, &c.repo, c.pr).await else {
        return Performed::NotStarted;
    };
    let p = super::preview::Pr {
        team_id: &c.team_id,
        run_id: &c.run_id,
        owner: &c.owner,
        repo: &c.repo,
        number: c.pr,
    };
    let before = common::preview::State::from_json(&c.preview);
    let Some(mut st) = super::preview::advance(state, github, p, &pr).await else {
        return Performed::NotStarted;
    };
    let mut proved = false;
    // A proof that is its asker's alone was shown: nothing else follows.
    let mut shown = false;
    if matches!(
        st.stage,
        common::preview::Stage::Ready | common::preview::Stage::Checked
    ) && !CAPTURING.swap(true, std::sync::atomic::Ordering::SeqCst)
    {
        if st.stage == common::preview::Stage::Ready {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(9 * 60);
            super::preview::capture(state, github, p, &mut st, Some(deadline)).await;
        }
        // Each criterion's end-to-end test, on staging and on the preview
        // (`e2e_proof`), once per head; what it sends back is a fix round.
        let branch = pr["head"]["ref"].as_str().unwrap_or("").to_string();
        let (proofs, fresh) = super::e2e_proof::prove(state, github, p, &st, &branch).await;
        CAPTURING.store(false, std::sync::atomic::Ordering::SeqCst);
        proved = fresh;
        let items = common::e2e_proof::coder_items(&proofs, &st.head);
        if fresh {
            // The description is built for this head first: it records the
            // criteria the trace leaves open on the run's ledger.
            super::description::rebuild_run(
                state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
            )
            .await;
            let trace = super::description::trace_items(
                state, &c.team_id, &c.run_id, &c.owner, &c.repo, &st.head,
            )
            .await;
            let items = with_trace_items(items, trace);
            if !items.is_empty() {
                let queued = super::resume::queue_own_review_round(
                    state, github, &c.team_id, &c.run_id, &st.head, &items,
                )
                .await;
                info!(run_id = %c.run_id, pr = c.pr, items = items.len(), queued = ?matches!(queued, super::resume::OwnRound::Fixing), "PR watch: the two-way proof and the criteria trace sent work back to the coder");
            }
        }
    }
    // The UI proof of the head (`ui_proof`), once its preview reading is
    // settled: scenarios per criterion on the head and the base, its check
    // on the head, and what fails on the head back to the coder.
    if !st.pending() && !UI_PROVING.swap(true, std::sync::atomic::Ordering::SeqCst) {
        let made = super::ui_proof::prove(state, github, p, &st, &pr).await;
        UI_PROVING.store(false, std::sync::atomic::Ordering::SeqCst);
        if let (Some(ui), true) = (made.st, made.fresh) {
            if follow_proof(state, github, c, &ui).await {
                proved = true;
            } else {
                shown = true;
            }
        }
    }
    let moved = proved
        || before.as_ref().is_none_or(|b| {
            b.head != st.head || b.stage != st.stage || b.shots != st.shots || b.checks != st.checks
        });
    if moved {
        info!(run_id = %c.run_id, pr = c.pr, stage = ?st.stage, "PR watch: the preview moved; the description follows");
        if !proved {
            super::description::rebuild_run(
                state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
            )
            .await;
        }
        super::ready::request_for(
            state,
            &c.team_id,
            c.installation_id,
            &c.owner,
            &c.repo,
            c.pr,
        )
        .await;
    }
    if moved || shown {
        Performed::Settled
    } else {
        Performed::NotStarted
    }
}

/// Runs one process's owed proofs one at a time: a sandbox route runs a
/// build for minutes.
static PROVING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Moves the owed proof of the head on by one route, and once it gave its
/// result (proven, a real failure, or every route's reason) hands it to the
/// review of the head as the round it reads (`Ledger::proof_given`).
async fn prove_owed(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    seen: &Seen,
) -> Performed {
    use common::e2e::proof_routes::{self as routes, Verdict};
    if PROVING.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return Performed::NotStarted;
    }
    let mut ledger = super::own_review_ledger::load(state, &c.team_id, &c.run_id).await;
    let items = ledger.owed_proofs();
    let branch = github
        .get_pull_request(&c.owner, &c.repo, c.pr)
        .await
        .ok()
        .and_then(|p| p["head"]["ref"].as_str().map(str::to_string))
        .unwrap_or_default();
    if items.is_empty() || branch.is_empty() {
        PROVING.store(false, std::sync::atomic::Ordering::SeqCst);
        return Performed::Settled;
    }
    let tests = owed_tests(state, c, &items).await;
    // The review's count; a count measured from the test's own failure
    // rate goes in as `measured` (`routes::repeat_count`).
    let repeat = routes::repeat_count(
        routes::repeat_asked(&items.join(" "), common::e2e::test_package::REPEAT_RUNS),
        common::e2e::fix_evidence::measured_repeats(
            super::test_fix::load(state, &c.team_id, &c.run_id)
                .await
                .and_then(|ev| ev.ci_rate()),
        ),
    );
    let target = super::ci_repro::Target {
        team_id: &c.team_id,
        run_id: &c.run_id,
        owner: &c.owner,
        repo: &c.repo,
        pr: c.pr,
        branch: &branch,
        head: &seen.head,
    };
    let mut plan = super::proof_routes::advance(state, github, target, &tests, repeat).await;
    PROVING.store(false, std::sync::atomic::Ordering::SeqCst);
    match plan.verdict() {
        Verdict::Pending | Verdict::Open => Performed::Started,
        _ => {
            let account = plan.account();
            ledger.proof_given(&items, &account);
            super::own_review_ledger::save(state, &c.team_id, &c.run_id, &ledger).await;
            plan.reported = true;
            super::proof_routes::save(state, &c.team_id, &c.run_id, &plan).await;
            super::add_progress_note(
                state,
                &c.team_id,
                &c.run_id,
                account.lines().next().unwrap_or(""),
            )
            .await;
            info!(run_id = %c.run_id, pr = c.pr, "PR watch: the owed proof gave its result; the head is reviewed with it");
            review_head(state, c, &seen.head).await
        }
    }
}

/// The tests an owed proof repeats: the ones the run's failing-test
/// evidence names (`spec › title`), else its spec files, else the files
/// the findings point at.
async fn owed_tests(state: &WorkerState, c: &Candidate, items: &[String]) -> Vec<String> {
    if let Some(ev) = super::test_fix::load(state, &c.team_id, &c.run_id).await {
        let named: Vec<String> = ev
            .read
            .tests
            .iter()
            .filter(|t| t.contains(" › "))
            .cloned()
            .collect();
        if !named.is_empty() {
            return named;
        }
        if !ev.spec_files.is_empty() {
            return ev.spec_files.clone();
        }
    }
    items
        .iter()
        .filter_map(|i| i.rsplit_once("(`").map(|(_, at)| at))
        .map(|at| {
            at.trim_end_matches([')', '`'])
                .split(':')
                .next()
                .unwrap_or("")
                .to_string()
        })
        .filter(|p| !p.is_empty())
        .collect()
}

/// Asks for CoderHelm's review of the head.
async fn review_head(state: &WorkerState, c: &Candidate, head: &str) -> Performed {
    (!matches!(
        super::review_pr::review_for_ready(
            state,
            &c.team_id,
            c.installation_id,
            (&c.owner, &c.repo, c.pr),
            head,
        )
        .await,
        super::review_pr::ReadyReviewAsk::Failed
    ))
    .into()
}

/// The standing shown for the pull request, from what the look read and
/// what it started.
async fn standing(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    seen: &Seen,
    working: bool,
    // The approval the last look read, when nothing changed since.
    known_approval: Option<bool>,
    // The conflict CoderHelm refused that still holds the pull request,
    // and what outside the code its red check waits on.
    (conflict_refused, outside): (
        Option<merge_standing::ConflictRefused>,
        super::outside_wait::Held,
    ),
) -> (Standing, bool) {
    let cfg =
        super::review_actions::OnApproveConfig::load(state, &c.team_id, &c.owner, &c.repo).await;
    let human_approved = if let Some(known) = known_approval {
        known
    } else if seen.open && cfg.auto_merge {
        // The gate's own answer: an approval still counts when only the
        // base was brought in since.
        match super::review_actions::fetch_approvals(github, &c.owner, &c.repo, c.pr, &seen.head)
            .await
        {
            Ok(a) => {
                super::review_actions::person_approved(
                    github,
                    &c.owner,
                    &c.repo,
                    &c.base_branch,
                    &seen.head,
                    &a,
                )
                .await
            }
            Err(_) => false,
        }
    } else {
        false
    };
    // The approvals the branch's rules require, read with the pull request
    // (not on a look that kept the last one's reads).
    let blocked_by_rules = seen.blocked && seen.failing.is_empty() && !seen.checks_running;
    let mut blocked_why = None;
    let approvals_required = if known_approval.is_none() && seen.open {
        let rules = github
            .branch_rules(&c.owner, &c.repo, &c.base_branch)
            .await
            .ok();
        let classic = github
            .branch_protection(&c.owner, &c.repo, &c.base_branch)
            .await
            .ok();
        let required = merge_standing::approvals_required(rules.as_ref(), classic.as_ref());
        // GitHub reports the merge blocked with the checks green: the
        // reason it can derive, never a quiet "blocked".
        if blocked_by_rules {
            blocked_why = Some(
                blocked_reason(
                    github,
                    c,
                    seen,
                    &common::own_push::push_rules(rules.as_ref(), classic.as_ref()),
                    required,
                )
                .await,
            );
        }
        required
    } else {
        // A look that reuses the last one's reads keeps its reason.
        let prev = Standing::from_json(&c.standing);
        blocked_why = merge_standing::kept_blocked_why(prev.as_ref(), blocked_by_rules);
        prev.map_or(0, |s| s.approvals)
    };
    let (plan_owed, plan_person) = match &c.plan {
        Some(p) => (
            p.owed(),
            p.parts
                .iter()
                .find_map(common::plan_repos::Part::person_only),
        ),
        None => (Vec::new(), None),
    };
    // The one decision the run page, the merge gate and the pull requests
    // view share (`common::pr_needs`).
    let standing = common::pr_needs::run_standing(
        &format!("{}/{}", c.owner, c.repo),
        &merge_standing::Facts {
            approvals_required,
            plan_owed,
            plan_person,
            merged: seen.merged,
            closed: !seen.open && !seen.merged,
            draft: seen.draft,
            head: seen.head.clone(),
            reviewer_on: seen.reviewer_on,
            own_verdict: seen.own_verdict.clone(),
            working,
            failing: seen.failing.clone(),
            checks_running: seen.checks_running,
            outside: outside.cause,
            rerunning: outside.rerunning,
            ci_ended: !working && !seen.head.is_empty() && c.marks.ci_head == seen.head,
            conflict: seen.conflict,
            conflict_refused,
            auto_merge: cfg.auto_merge,
            // A run's pull request is CoderHelm's own: a person always
            // approves it (`await_merge::needs_person`).
            require_human_approval: true,
            human_approved,
            blocked_by_rules,
            blocked_why,
        },
    );
    (standing, human_approved)
}

/// Why GitHub holds the run's pull request (`common::own_push::blocked`):
/// its review decision, the people's approvals of the head, and whether
/// the head is a commit CoderHelm's app made.
async fn blocked_reason(
    github: &GitHubClient,
    c: &Candidate,
    seen: &Seen,
    rules: &common::own_push::PushRules,
    approvals_required: u32,
) -> common::own_push::Blocked {
    let decision = github
        .pr_review_decision(&c.owner, &c.repo, c.pr)
        .await
        .ok()
        .flatten();
    let people =
        super::review_actions::fetch_approvals(github, &c.owner, &c.repo, c.pr, &seen.head)
            .await
            .map(|a| a.approved_at_head.len() as u32)
            .unwrap_or(0);
    let pushed = github
        .commit_by_app(&c.owner, &c.repo, &seen.head)
        .await
        .unwrap_or(false);
    common::own_push::blocked(
        rules,
        &common::own_push::BlockedFacts {
            coderhelm_approved_head: seen
                .own_verdict
                .as_ref()
                .is_some_and(|(v, sha)| v == "APPROVE" && sha == &seen.head),
            coderhelm_pushed_head: pushed,
            review_required: decision.as_deref() == Some("REVIEW_REQUIRED"),
            approvals_required,
            people_approved_head: people,
        },
    )
}

/// Stamps the look, with the standing and the probe when they changed.
/// `None` for either leaves what is there.
async fn record_look(
    state: &WorkerState,
    c: &Candidate,
    standing: Option<&Standing>,
    probe: Option<&str>,
) {
    let mut sets = vec!["watch_looked_at = :t".to_string()];
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()));
    if let Some(json) = standing.map(Standing::to_json).filter(|j| *j != c.standing) {
        sets.push("#ms = :ms".to_string());
        req = req
            .expression_attribute_names("#ms", merge_standing::FIELD)
            .expression_attribute_values(":ms", attr_s(&json));
    }
    if let Some(p) = probe.filter(|p| *p != c.probe) {
        sets.push("#wp = :wp".to_string());
        req = req
            .expression_attribute_names("#wp", Probe::FIELD)
            .expression_attribute_values(":wp", attr_s(p));
    }
    req = req.update_expression(format!("SET {}", sets.join(", ")));
    if let Err(e) = req.send().await {
        warn!(run_id = %c.run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "PR watch: could not record the look");
    }
}

/// Looks at one finished run's pull request and does the one thing it
/// needs. Returns what it did.
pub async fn look(state: &WorkerState, github: &GitHubClient, c: &Candidate) -> Act {
    // Nothing the last look read has changed: its reads stand, at no cost
    // to GitHub's budget. What CoderHelm's own records say is read again.
    let kept = match Probe::parse(&c.probe) {
        Some(p) if github.unchanged(&p.validators).await => Some(p),
        _ => None,
    };
    let (seen, mut validators) = match &kept {
        Some(p) => {
            let mut seen = p.seen.clone();
            seen.reviewer_on =
                super::review_pr::reviewer_enabled(state, &c.team_id, &c.owner, &c.repo).await;
            seen.own_verdict =
                super::review_pr::own_verdict(state, &c.team_id, &c.owner, &c.repo, c.pr).await;
            (seen, p.validators.clone())
        }
        None => {
            github.record_validators();
            let seen = read(state, github, c).await;
            let validators = github.take_validators();
            let Some(seen) = seen else {
                // GitHub refusing for a while says nothing of the pull
                // request, and the sweep's order is left as it is. Any
                // other failure moves on: the look is stamped, so the same
                // pull requests aren't the only ones a sweep reaches.
                if github.outside().is_none() {
                    record_look(state, c, None, None).await;
                }
                return Act::Nothing;
            };
            (seen, validators)
        }
    };
    let mut seen = seen;
    let preview_itself = seen.open
        && (preview_due(
            &c.preview,
            &seen.head,
            kept.is_none(),
            &chrono::Utc::now().to_rfc3339(),
        ) || common::preview::State::from_json(&c.preview).is_some_and(|st| {
            st.head == seen.head && super::preview::unread_failure(&st, &seen.failing)
        }));
    // How the repository's UI proofs are set now: a check that holds follows
    // it on this look. Not read, it is asked again on the next.
    let ui_setting = if seen.open && !seen.head.is_empty() {
        super::ui_proof::setting(state, &c.team_id, &format!("{}/{}", c.owner, c.repo))
            .await
            .ok()
    } else {
        None
    };
    let mut ui_proof = c.ui_proof.clone();
    if let Some(set) = ui_setting {
        if let Some(now) = super::ui_proof::follow(state, github, c, &seen.head, set.required).await
        {
            ui_proof = now;
        }
    }
    seen.video_alone = !preview_itself && c.video_asked && ui_setting.is_some_and(|set| !set.on);
    seen.preview_due = preview_itself
        || ui_setting.is_some_and(|set| {
            let stands = common::ui_proof::State::from_json(&ui_proof)
                .is_some_and(|s| s.finished(&seen.head));
            ui_proof_due(
                &ui_proof,
                &c.preview,
                &seen.head,
                c.video_asked,
                set.simulator,
            ) && !ui_proof_rests(
                &c.ui_wait,
                &seen.head,
                kept.is_none(),
                chrono::Utc::now().timestamp(),
                set.required && !stands,
            )
        });
    let mut act = resume_after_limit(&c.status, &seen, &c.marks, &c.limit_ended)
        .unwrap_or_else(|| decide_all(&c.status, &seen, &c.marks));
    let mut performed = Performed::NotStarted;
    let mut stands_now = false;
    if matches!(act, Act::Preview | Act::ShowVideo) {
        performed = perform(state, github, c, &seen, &act).await;
        act = after_preview(act, performed, preview_itself);
    }
    // After the look for the UI proof, which may have moved nothing: a proof
    // the review asks for waits behind none of it.
    if act == Act::Nothing && proof_due(&c.status, &seen, &c.marks, &c.owed_proofs, &c.proof_plan) {
        act = Act::ProveOwed;
    }
    if matches!(act, Act::Preview | Act::ShowVideo) {
        // Done above.
    } else if act == Act::ProveOwed {
        performed = perform(state, github, c, &seen, &act).await;
    } else if let Some((field, value)) = act.claim(&seen) {
        if !claim(state, c, field, &value).await {
            act = Act::Nothing;
        } else if act == Act::ResolveConflict && refusal_stands(github, c, &seen).await {
            // Claimed against this base, so it is read once; no round is
            // started for a merge that would be refused before any model
            // is asked.
            info!(run_id = %c.run_id, pr = c.pr, "PR watch: the base moved under a conflict CoderHelm already refused, the refused files unchanged; no round is started");
            act = Act::Nothing;
            stands_now = true;
        } else {
            performed = perform(state, github, c, &seen, &act).await;
            if performed == Performed::NotStarted {
                release(state, c, field, &value).await;
                act = Act::Nothing;
            } else {
                info!(run_id = %c.run_id, pr = c.pr, ?act, ?performed, "PR watch: picked the pull request back up");
            }
        }
    }
    // The run's own plan still owes a repository: it builds it before
    // anything about this pull request is settled (`plan_continue`).
    if act == Act::Nothing && c.plan.as_ref().is_some_and(|p| !p.owed().is_empty()) {
        super::plan_continue::continue_if_owed(
            state,
            &c.team_id,
            &c.run_id,
            "its pull request waits for the rest of the plan",
        )
        .await;
    }
    // Only work an act started now, or a run still in flight, is CoderHelm
    // working: a finished run whose findings were settled is never shown as
    // "a fix round is taking them".
    let working = is_working(&act, performed, &c.status);
    let outside = super::outside_wait::hold(state, github, c, &seen).await;
    if kept.is_none() {
        github.record_validators();
    }
    let refusal = conflict_refusal(&seen, &c.marks, &c.refused, stands_now, working);
    let (s, human_approved) = standing(
        state,
        github,
        c,
        &seen,
        working,
        kept.as_ref().map(|p| p.human_approved),
        (refusal, outside),
    )
    .await;
    super::outside_wait::tend(state, github, c, &seen, &s).await;
    // A refused conflict waits on a person: they are told once per head.
    if let Some(note) = conflict_note(&s, &c.refused, &seen.head, &c.person) {
        if claim(state, c, Marks::CONFLICT_TOLD, &seen.head).await {
            if let Err(e) = super::conversation::github(
                github,
                &c.owner,
                &c.repo,
                c.pr,
                common::conversation::Say::note("conflict-person", note),
            )
            .await
            {
                warn!(run_id = %c.run_id, error = %e, "PR watch: could not tell the person of the refused conflict");
                release(state, c, Marks::CONFLICT_TOLD, &seen.head).await;
            }
        }
    }
    let open = seen.open;
    let head = seen.head.clone();
    let probe = match kept {
        // Unchanged: the probe stands as it is.
        Some(_) => None,
        None => {
            validators.extend(github.take_validators());
            Some(
                Probe {
                    validators,
                    seen,
                    human_approved,
                }
                .to_json(),
            )
        }
    };
    if open && ui_setting.is_some_and(|set| set.simulator) {
        super::ui_proof_expo::queue_due(state, c, &ui_proof, &head).await;
    }
    // The description's top line says what the pull request waits on:
    // rebuilt when that changed.
    let was = c.waiting_line(Standing::from_json(&c.standing).as_ref());
    let now = c.waiting_line(Some(&s));
    // A person's video leaves the description as it is: a changed line is
    // kept for the next look, which writes it.
    let later = was != now && act == Act::ShowVideo;
    record_look(state, c, (!later).then_some(&s), probe.as_deref()).await;
    if was != now && open && !matches!(act, Act::Preview | Act::ShowVideo) {
        super::description::rebuild_run(
            state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
        )
        .await;
    }
    act
}

/// The most refused files one look reads on the moved base. With the
/// comparison that finds where the branch parted, a look at a conflict
/// CoderHelm refused makes at most this many and one more requests beyond
/// [`LOOK_REQUESTS`], and only when the branch is where it was refused.
const REFUSED_READS: usize = 3;

/// Whether the conflict a look found is one CoderHelm already refused with
/// nothing about it changed: the branch's head where it was, the branch
/// and its base parted where they did, and a refused file as the moved
/// base still has it. The same three versions: a merge would be refused
/// again before any model is asked (`pr::merge_plan`), so no round starts.
/// Anything that can't be read is taken as changed.
async fn refusal_stands(github: &GitHubClient, c: &Candidate, seen: &Seen) -> bool {
    // A branch that moved since is a new conflict: nothing is read.
    if !c.refused.any_at(&seen.head) {
        return false;
    }
    let Ok(compare) = github
        .get_diff(&c.owner, &c.repo, &seen.base_sha, &seen.head)
        .await
    else {
        return false;
    };
    let Some(merge_base) = compare
        .pointer("/merge_base_commit/sha")
        .and_then(|v| v.as_str())
    else {
        return false;
    };
    let mut theirs = HashMap::new();
    for f in c
        .refused
        .made_at(&seen.head, merge_base)
        .into_iter()
        .take(REFUSED_READS)
    {
        if let Ok(sha) = github
            .get_file_sha(&c.owner, &c.repo, &f.path, &seen.base_sha)
            .await
        {
            theirs.insert(f.path.clone(), sha);
        }
    }
    c.refused.stands(&seen.head, merge_base, &theirs)
}

pub(crate) fn client(state: &WorkerState, installation_id: u64) -> Option<GitHubClient> {
    GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation_id,
        &state.http,
    )
    .map_err(|e| warn!(installation_id, error = %e, "PR watch: no GitHub client"))
    .ok()
}

/// A run just completed: its pull request is looked at now, so a run never
/// rests as completed with its reviewer's verdict missing on the head or
/// asking for changes. Best effort; the sweep looks again.
pub async fn after_completion(state: &WorkerState, team_id: &str, run_id: &str) {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    let Some(c) = item.as_ref().and_then(candidate_of) else {
        return;
    };
    if !watched(&c.status) && !follows_merge(&c.status) {
        return;
    }
    if let Some(github) = client(state, c.installation_id) {
        look(state, &github, &c).await;
    }
}

/// A pull request with a run closed or merged (the webhook): it is looked
/// at now, so a merge is followed through its deploy within the minute,
/// whoever merged it and whatever the run's status. Best effort; the sweep
/// looks again.
pub async fn after_pr_closed(state: &WorkerState, team_id: &str, run_id: &str) {
    after_completion(state, team_id, run_id).await;
}

/// What one sweep did.
#[derive(Debug, Default)]
pub struct SweepReport {
    pub candidates: usize,
    pub looked_at: usize,
    /// Installations skipped this cycle for GitHub's budget.
    pub skipped_installations: usize,
    /// Seconds until a skipped installation may spend again
    /// (`SweepGate::retry_in`).
    pub retry_in: Option<u64>,
    /// `owner/repo#pr: act` for each pull request picked back up.
    pub acted: Vec<String>,
    /// `owner/repo#pr` for each description the catch-up rebuilt by this
    /// writer (`description::WRITER`).
    pub caught_up: Vec<String>,
    /// `owner/repo#pr` for each merge gate the backstop woke: approved and
    /// green at its head, with no event that re-evaluated it
    /// (`await_merge::sweep_stalled`).
    pub merges_woken: Vec<String>,
    /// `owner/repo#pr` for each pull request whose file modes, dropped by
    /// an earlier CoderHelm commit, were put back (`mode_repair`).
    pub modes_restored: Vec<String>,
    /// `owner/repo: what` for each repository where a pull request moved
    /// off a merged branch or a lost merge got its landing pull request
    /// (`dead_base::sweep`).
    pub stacks_mended: Vec<String>,
}

/// The sweep's scan: finished runs with a pull request, changed inside the
/// watch window; and a run a person ended (or that failed) whose pull
/// request merged and whose deploy nobody follows yet, so a merge the
/// webhook's look missed is still followed (the catch-up).
pub const SWEEP_FILTER: &str = "pr_number > :zero AND updated_at >= :cut AND \
     ((#s IN (:done, :old_done, :merged) AND (attribute_not_exists(pr_outcome) OR pr_outcome = :merged)) \
     OR (#s IN (:closed, :cancelled, :failed) AND pr_outcome = :merged AND attribute_not_exists(#wd)) \
     OR (#s = :failed AND pr_outcome = :merged AND error_kind = :red))";

/// The reason code of a run that stopped on red checks (`error_kind`,
/// `run_ending::Stop::RedCi`).
const RED_CI: &str = "red_ci";

/// A run that says it failed on its checks while its pull request merged is
/// a merged run: a late check result was read as its own. True when the
/// record says merged now. Only from the record, with no call to GitHub.
pub async fn settle_merged(state: &WorkerState, c: &Candidate) -> bool {
    use common::run_ending::{delivered, gate, pr_url, EndWrite};
    let end = gate(
        &c.run_id,
        &delivered(
            common::run_status::MERGED,
            c.pr,
            &pr_url(&c.owner, &c.repo, c.pr),
        ),
    );
    let wrote = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t \
             REMOVE error_message, error_kind, error_detail, failed_pass, waiting_on",
        )
        .condition_expression("#s = :failed AND pr_outcome = :merged AND error_kind = :red")
        .expression_attribute_names("#s", "status")
        .run_status(":s", &end)
        .expression_attribute_values(":failed", attr_s(common::run_status::FAILED))
        .expression_attribute_values(":merged", attr_s("merged"))
        .expression_attribute_values(":red", attr_s(RED_CI))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    match wrote {
        Ok(_) => {
            info!(run_id = %c.run_id, pr = c.pr, "PR watch: the pull request merged, so the run is merged, not failed");
            true
        }
        Err(e) => {
            if !common::run_fail::is_condition_failed(&e) {
                warn!(run_id = %c.run_id, error = %e, "PR watch: could not settle a merged run");
            }
            false
        }
    }
}

/// GitHub requests a look at `c` may make: its own, and those that read
/// where a check could deploy before it is run again.
pub fn look_requests(c: &Candidate) -> u64 {
    LOOK_REQUESTS + super::outside_wait::asks(c)
}

/// Finished runs with a pull request, changed inside the watch window: each
/// pull request is looked at, least recently looked at first.
pub async fn sweep(state: &WorkerState) -> SweepReport {
    let mut report = SweepReport::default();
    let cutoff = (chrono::Utc::now() - chrono::Duration::days(WATCH_DAYS)).to_rfc3339();
    // Each team's runs, read by key to the last page: a capped scan of the
    // runs table stopped before the later runs.
    let filter = super::team_runs::Filter {
        expr: SWEEP_FILTER,
        names: vec![("#s", "status"), ("#wd", Marks::DEPLOY)],
        values: vec![
            (":done", attr_s(common::run_status::COMPLETED)),
            (":old_done", attr_s(common::run_status::SUCCESS)),
            (":merged", attr_s("merged")),
            (":red", attr_s(RED_CI)),
            (":closed", attr_s(common::run_status::CLOSED)),
            (":cancelled", attr_s(common::run_status::CANCELLED)),
            (":failed", attr_s(common::run_status::FAILED)),
            (":zero", attr_n(0)),
            (":cut", attr_s(&cutoff)),
        ],
        projection: None,
    };
    let mut all: Vec<_> = super::team_runs::matching(state, "PR watch", &filter)
        .await
        .iter()
        .filter_map(candidate_of)
        .collect();
    for c in all.iter_mut().filter(|c| c.merged_red) {
        if settle_merged(state, c).await {
            c.status = common::run_status::MERGED.to_string();
        }
    }
    // A merged pull request whose deploy is already watched needs no look.
    all.retain(|c| c.status != "merged" || c.marks.deploy_sha.is_empty());
    // A run a person ended is looked at only for its merge (the scan reads
    // only merged ones), and only until its deploy is followed.
    all.retain(|c| watched(&c.status) || c.marks.deploy_sha.is_empty());
    report.candidates = all.len();
    let mut clients: HashMap<u64, GitHubClient> = HashMap::new();
    // Asked before each look: the sweep never spends the runs' share of
    // GitHub's budget nor more than its own hour's, and an installation it
    // skips is said once. The others' pull requests are still reached.
    let mut budget = crate::clients::github_budget::SweepGate::new(
        common::github_budget::caller::SWEEP_PR_WATCH,
    );
    for c in order(all, usize::MAX) {
        if report.looked_at >= SWEEP_MAX_LOOKS {
            break;
        }
        let need = look_requests(&c);
        if !budget.allows(state, c.installation_id, need).await {
            continue;
        }
        if let std::collections::hash_map::Entry::Vacant(v) = clients.entry(c.installation_id) {
            match client(state, c.installation_id) {
                Some(g) => {
                    v.insert(g);
                }
                None => continue,
            }
        }
        report.looked_at += 1;
        let act = look(state, &clients[&c.installation_id], &c).await;
        super::own_problems::check(state, &c).await;
        if act != Act::Nothing {
            report
                .acted
                .push(format!("{}/{}#{}: {act:?}", c.owner, c.repo, c.pr));
        }
    }
    // Every pull request's merge gate, a run's or not: one approved and
    // green that no event re-evaluated is woken once for its head.
    report.merges_woken = super::await_merge::sweep_stalled(state, &mut budget, &mut clients).await;
    report.caught_up = catch_up(state, &mut budget, &mut clients).await;
    // Open pull requests whose executables or links an earlier CoderHelm
    // commit turned into plain files get their modes back, once each.
    report.modes_restored = super::mode_repair::sweep(state, &mut budget, &mut clients).await;
    // Pull requests still based on a branch that already merged move to its
    // base, and a change merged into such a branch gets its landing pull
    // request.
    report.stacks_mended = super::dead_base::sweep(state, &mut budget, &mut clients).await;
    report.skipped_installations = budget.skipped();
    report.retry_in = budget.retry_in();
    report
}

/// How one catch-up of a description ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CaughtUp {
    /// Rebuilt by this writer, or already was, or not CoderHelm's to
    /// rebuild (no stamp, a person's edit, closed): marked done.
    Done(bool),
    /// GitHub refused for a while: the next sweep tries again. Any other
    /// failure (a pull request gone, a write refused) is a real answer and
    /// marks it done, so one pull request never holds its team's turn; the
    /// paths that move its head still rebuild it.
    Again,
}

/// Brings the descriptions of open pull requests CoderHelm opened to this
/// writer: one built by an earlier writer on a head that has not moved is
/// otherwise never rebuilt, and keeps the old layout and wording for good.
/// A few per team each sweep, inside the sweep's GitHub budget; each one
/// done is marked on its run, so it is read once per writer version.
/// Returns `owner/repo#pr` for each rebuilt.
async fn catch_up(
    state: &WorkerState,
    budget: &mut crate::clients::github_budget::SweepGate,
    clients: &mut HashMap<u64, GitHubClient>,
) -> Vec<String> {
    let writer = super::description::WRITER.to_string();
    let filter = super::team_runs::Filter {
        expr: "pr_number > :zero AND attribute_not_exists(pr_outcome) \
               AND (attribute_not_exists(#w) OR #w <> :w)",
        names: vec![("#w", DESCRIPTION_WRITER)],
        values: vec![(":zero", attr_n(0)), (":w", attr_s(&writer))],
        projection: None,
    };
    let all: Vec<_> = super::team_runs::matching(state, "Description catch-up", &filter)
        .await
        .iter()
        .filter_map(candidate_of)
        .collect();
    let mut rebuilt = Vec::new();
    for c in catch_up_picks(all, CATCH_UP_PER_TEAM, CATCH_UP_MAX) {
        if !budget
            .allows(state, c.installation_id, CATCH_UP_REQUESTS)
            .await
        {
            continue;
        }
        if let std::collections::hash_map::Entry::Vacant(v) = clients.entry(c.installation_id) {
            match client(state, c.installation_id) {
                Some(g) => {
                    v.insert(g);
                }
                None => continue,
            }
        }
        let github = &clients[&c.installation_id];
        match catch_up_one(state, github, &c).await {
            CaughtUp::Done(was_rebuilt) => {
                mark_writer(state, &c).await;
                if was_rebuilt {
                    rebuilt.push(format!("{}/{}#{}", c.owner, c.repo, c.pr));
                }
            }
            CaughtUp::Again => {}
        }
    }
    if !rebuilt.is_empty() {
        info!(prs = ?rebuilt, writer = super::description::WRITER, "Description catch-up: rebuilt by this writer");
    }
    rebuilt
}

async fn catch_up_one(state: &WorkerState, github: &GitHubClient, c: &Candidate) -> CaughtUp {
    use super::description::{self, CatchUp, Reconciled};
    let pr = match github.get_pull_request(&c.owner, &c.repo, c.pr).await {
        Ok(p) => p,
        Err(e) => {
            warn!(run_id = %c.run_id, pr = c.pr, error = %e, "Description catch-up: could not read the pull request");
            return again_or_done(github);
        }
    };
    if pr["state"].as_str() != Some("open") {
        return CaughtUp::Done(false);
    }
    let body = pr["body"].as_str().unwrap_or("");
    let head = pr["head"]["sha"].as_str().unwrap_or("");
    match description::catch_up(body, head) {
        CatchUp::Current => CaughtUp::Done(false),
        CatchUp::Leave => {
            info!(run_id = %c.run_id, pr = c.pr, "Description catch-up: no CoderHelm stamp, or a person edited it; left as it is");
            CaughtUp::Done(false)
        }
        // Wholly CoderHelm's: built again from the facts of the head alone,
        // nothing of the old text kept; its save runs the final review.
        CatchUp::Rebuild => match description::catch_up_run(
            state, github, &c.team_id, &c.run_id, &c.owner, &c.repo, c.pr,
        )
        .await
        {
            Reconciled::Rebuilt => CaughtUp::Done(true),
            Reconciled::Current => CaughtUp::Done(false),
            Reconciled::Failed(why) => {
                warn!(run_id = %c.run_id, pr = c.pr, why, "Description catch-up: not rebuilt");
                again_or_done(github)
            }
        },
    }
}

fn again_or_done(github: &GitHubClient) -> CaughtUp {
    if github.outside().is_some() {
        CaughtUp::Again
    } else {
        CaughtUp::Done(false)
    }
}

/// Marks the run's pull request as brought to this writer.
async fn mark_writer(state: &WorkerState, c: &Candidate) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("SET #w = :w")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#w", DESCRIPTION_WRITER)
        .expression_attribute_values(":w", attr_s(&super::description::WRITER.to_string()))
        .send()
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &str = "9f8e7d6c5b4a39281706f5e4d3c2b1a098765432";
    const OLD: &str = "1111111aaaaaaa2222222bbbbbbb3333333ccccc";
    const BASE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn open() -> Seen {
        Seen {
            open: true,
            head: HEAD.into(),
            base_sha: BASE.into(),
            reviewer_on: true,
            own_verdict: Some(("APPROVE".into(), HEAD.into())),
            ..Default::default()
        }
    }

    /// A finished run's pull request whose preview checks were skipped
    /// (its run ended before CoderHelm started previews) is picked back
    /// up: once nothing else is needed, the watch starts its preview,
    /// reads it and captures its pages, on every look until it is settled.
    #[test]
    fn an_unchecked_preview_is_picked_up_after_the_run_ended() {
        let mut seen = open();
        let now = "2026-11-17T10:00:00Z";
        seen.preview_due = preview_due("", &seen.head, true, now);
        assert!(seen.preview_due);
        assert_eq!(
            decide_all("completed", &seen, &Marks::default()),
            Act::Preview
        );
        // A conflict or red checks come first.
        let mut red = seen.clone();
        red.failing = vec!["test".into()];
        assert!(matches!(
            decide_all("completed", &red, &Marks::default()),
            Act::FixCi(_)
        ));
        // Settled on this head: nothing; a new head: again.
        let done = common::preview::State {
            head: seen.head.clone(),
            stage: common::preview::Stage::Checked,
            ..Default::default()
        }
        .to_json();
        assert!(!preview_due(&done, &seen.head, true, now));
        assert!(preview_due(&done, "another", false, now));
        // Pending and nothing new on the pull request: looked at again once
        // a poll's time has passed since its last look.
        let pending = common::preview::State {
            head: seen.head.clone(),
            stage: common::preview::Stage::Deploying,
            looked_at: "2026-11-17T09:59:30Z".into(),
            ..Default::default()
        }
        .to_json();
        assert!(!preview_due(&pending, &seen.head, false, now));
        assert!(preview_due(&pending, &seen.head, true, now));
        assert!(preview_due(
            &pending,
            &seen.head,
            false,
            "2026-11-17T10:02:00Z"
        ));
        // Never for a run still in flight.
        assert_eq!(
            decide_all("running", &seen, &Marks::default()),
            Act::Nothing
        );
    }

    #[test]
    fn a_settled_pull_request_needs_nothing() {
        assert_eq!(
            decide("completed", &open(), &Marks::default()),
            Act::Nothing
        );
    }

    #[test]
    fn only_a_finished_run_is_watched() {
        let mut seen = open();
        seen.conflict = true;
        for status in [
            "running",
            "awaiting_ci",
            "needs_input",
            "cancelled",
            "closed",
            "failed",
        ] {
            assert_eq!(
                decide(status, &seen, &Marks::default()),
                Act::Nothing,
                "{status}"
            );
        }
        assert_eq!(
            decide("completed", &seen, &Marks::default()),
            Act::ResolveConflict
        );
    }

    #[test]
    fn a_conflict_is_resolved_once_per_base_commit() {
        let mut seen = open();
        seen.conflict = true;
        // Red checks and a stale verdict wait: nothing is judged on a
        // branch that can't merge.
        seen.failing = vec!["unit".into()];
        seen.own_verdict = None;
        let act = decide("completed", &seen, &Marks::default());
        assert_eq!(act, Act::ResolveConflict);
        assert_eq!(act.claim(&seen), Some((Marks::CONFLICT, BASE.to_string())));
        let done = Marks {
            conflict_base: BASE.into(),
            ..Default::default()
        };
        assert_eq!(decide("completed", &seen, &done), Act::Nothing);
        // The base moved again: a new conflict is a new round.
        seen.base_sha = "cccccccccccccccccccccccccccccccccccccccc".into();
        assert_eq!(decide("completed", &seen, &done), Act::ResolveConflict);
    }

    #[test]
    fn late_red_checks_go_to_the_fix_loop_once_per_head() {
        let mut seen = open();
        seen.failing = vec!["ci/build".into()];
        assert_eq!(
            decide("completed", &seen, &Marks::default()),
            Act::FixCi(vec!["ci/build".into()])
        );
        // Still running: the full set decides, not the first failure.
        seen.checks_running = true;
        assert_eq!(decide("completed", &seen, &Marks::default()), Act::Nothing);
        seen.checks_running = false;
        let done = Marks {
            ci_head: HEAD.into(),
            ..Default::default()
        };
        assert_eq!(decide("completed", &seen, &done), Act::Nothing);
    }

    #[test]
    fn a_verdict_missing_on_the_head_asks_for_a_review_once() {
        let mut seen = open();
        seen.own_verdict = Some(("REQUEST_CHANGES".into(), OLD.into()));
        let act = decide("completed", &seen, &Marks::default());
        assert_eq!(act, Act::ReviewHead);
        assert_eq!(act.claim(&seen), Some((Marks::REVIEW, HEAD.to_string())));
        let asked = Marks {
            review_head: HEAD.into(),
            ..Default::default()
        };
        // The same head is never reviewed twice by this path.
        assert_eq!(decide("completed", &seen, &asked), Act::Nothing);
        seen.own_verdict = None;
        assert_eq!(
            decide("completed", &seen, &Marks::default()),
            Act::ReviewHead
        );
        // No reviewer for the repository: no verdict to wait for.
        seen.reviewer_on = false;
        assert_eq!(decide("completed", &seen, &Marks::default()), Act::Nothing);
    }

    #[test]
    fn changes_requested_on_the_head_get_a_fix_round_once() {
        let mut seen = open();
        seen.own_verdict = Some(("REQUEST_CHANGES".into(), HEAD.into()));
        assert_eq!(
            decide("completed", &seen, &Marks::default()),
            Act::FixFindings
        );
        let done = Marks {
            findings_head: HEAD.into(),
            ..Default::default()
        };
        assert_eq!(decide("completed", &seen, &done), Act::Nothing);
    }

    #[test]
    fn a_merge_by_anyone_gets_its_deploy_watched_once() {
        let seen = Seen {
            merged: true,
            merge_sha: "abcabcabc".into(),
            ..Default::default()
        };
        assert_eq!(decide("merged", &seen, &Marks::default()), Act::WatchDeploy);
        let done = Marks {
            deploy_sha: "abcabcabc".into(),
            ..Default::default()
        };
        assert_eq!(decide("merged", &seen, &done), Act::Nothing);
        // Closed without merging: nothing.
        assert_eq!(
            decide("completed", &Seen::default(), &Marks::default()),
            Act::Nothing
        );
    }

    #[test]
    fn the_sweep_reaches_every_pull_request() {
        let c = |run: &str, at: &str| Candidate {
            run_id: run.into(),
            looked_at: at.into(),
            ..Default::default()
        };
        let picked = order(
            vec![
                c("r3", "2026-03-02T10:00:00Z"),
                c("r1", ""),
                c("r2", "2026-03-01T10:00:00Z"),
            ],
            2,
        );
        let ids: Vec<&str> = picked.iter().map(|c| c.run_id.as_str()).collect();
        assert_eq!(ids, vec!["r1", "r2"]);
    }

    /// The catch-up picks open pull requests whose description an earlier
    /// writer built, a few per team, the most recently changed first, and
    /// never one already brought to this writer or a run still working.
    #[test]
    fn the_catch_up_picks_a_few_stale_descriptions_per_team() {
        let now = crate::passes::description::WRITER.to_string();
        let c = |team: &str, run: &str, status: &str, writer: &str, at: &str| Candidate {
            team_id: team.into(),
            run_id: run.into(),
            status: status.into(),
            writer: writer.into(),
            updated_at: at.into(),
            pr: 1,
            installation_id: 1,
            ..Default::default()
        };
        let mut all = vec![];
        for i in 0..6 {
            all.push(c(
                "t1",
                &format!("a{i}"),
                "completed",
                "",
                &format!("2026-11-0{}", i + 1),
            ));
        }
        all.push(c("t2", "b0", "needs_input", "1", "2026-10-01"));
        all.push(c("t2", "b1", "completed", &now, "2026-11-09"));
        all.push(c("t2", "b2", "running", "", "2026-11-09"));
        all.push(c("t2", "b3", "cancelled", "", "2026-11-09"));
        all.push(c("t2", "b4", "merged", "", "2026-11-09"));
        all.push(c("t3", "c0", "failed", "", "2026-01-01"));
        let ids = |v: Vec<Candidate>| v.into_iter().map(|c| c.run_id).collect::<Vec<_>>();
        assert_eq!(
            ids(catch_up_picks(all.clone(), CATCH_UP_PER_TEAM, CATCH_UP_MAX)),
            vec!["a5", "a4", "a3", "b0", "c0"],
            "three of t1's six, newest first; t2's stale one; t3's old one"
        );
        // The overall limit holds across teams.
        assert_eq!(catch_up_picks(all.clone(), 3, 2).len(), 2);
        // Once marked, the next sweep reaches the rest of t1.
        let marked: Vec<Candidate> = all
            .into_iter()
            .map(|mut x| {
                if ["a5", "a4", "a3", "b0", "c0"].contains(&x.run_id.as_str()) {
                    x.writer = now.clone();
                }
                x
            })
            .collect();
        assert_eq!(
            ids(catch_up_picks(marked, CATCH_UP_PER_TEAM, CATCH_UP_MAX)),
            vec!["a2", "a1", "a0"]
        );
    }
}
