//! Two attempts at one ticket, as one ticket's work.
//!
//! `rewards::attempts` decides whether two lighter attempts pay for a
//! ticket, splits the earned budget and picks a winner. This module is what
//! carries that decision through a run:
//!
//! - the second attempt is its own run, linked to the first by [`Link`]
//!   (the parent run's id and attempt 1 or 2), on its own branch
//!   ([`suffix_for`]), with its own half of the budget, and on a different
//!   strategy ([`second_arm`]);
//! - the one-run-per-ticket guards treat the two runs as one ticket's work
//!   ([`admits`]): the sibling is never a duplicate to cancel, the other
//!   attempt's pull request and branch are never taken as the ticket's own
//!   ([`is_pair_branch`]), and a third attempt is never started
//!   ([`PairRecord::may_start`]);
//! - both open as draft pull requests labelled [`LABEL`], and only the
//!   winner is marked ready ([`PairRecord::holds_ready`]);
//! - the selection ([`step`]) runs once both have settled CI or hit their
//!   limits, or after [`SELECT_TIMEOUT_SECS`]. One attempt out leaves the
//!   other to go on alone; both out is one ticket outcome;
//! - the ticket hears from one voice ([`PairRecord::muted`]): neither run
//!   posts while the pair is open, and afterwards only the attempt that
//!   was kept does.
//!
//! Everything here is pure; the worker's `passes::two_attempts` reads and
//! writes the records and GitHub around it.

use crate::git_conventions::{self as gc, GitConventions, Tokens};
use crate::rewards::attempts::{self, Attempt, Ci, Why};
use crate::run_status as st;
use aws_sdk_dynamodb::types::AttributeValue as Av;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

type Item = HashMap<String, Av>;

/// The label both pull requests of a pair carry until one is chosen.
pub const LABEL: &str = "coderhelm-attempt";
/// The second attempt's branch suffix: `coderhelm/abc-1-a2`.
pub const SECOND_SUFFIX: &str = "a2";
/// The pair record's sort key prefix on the teams table.
pub const PAIR_SK: &str = "ATTEMPT_PAIR#";
/// A pair that has not settled this long after it started is decided with
/// what each attempt has by then.
pub const SELECT_TIMEOUT_SECS: i64 = 8 * 3600;
/// Settled pairs the board lists.
pub const BOARD_PAIRS: usize = 5;

/// Run record fields that carry the link.
pub const F_OF: &str = "attempt_of";
pub const F_NO: &str = "attempt_no";
pub const F_TOKENS: &str = "attempt_tokens";
pub const F_PAIR: &str = "attempt_pair";
/// Set on a run that lost: when, and the pull request that was kept.
pub const F_LOST_AT: &str = "sibling_lost_at";
pub const F_LOST_TO: &str = "sibling_lost_to";

/// Where a run stands in a pair: the first run's id, which attempt this
/// run is, the tokens it was given and the pair's key.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Link {
    pub parent: String,
    pub attempt: u8,
    #[serde(default)]
    pub each_tokens: u64,
    #[serde(default)]
    pub pair: String,
}

impl Link {
    pub fn first(parent: &str, each_tokens: u64, pair: &str) -> Link {
        Link {
            parent: parent.to_string(),
            attempt: 1,
            each_tokens,
            pair: pair.to_string(),
        }
    }

    pub fn second(parent: &str, each_tokens: u64, pair: &str) -> Link {
        Link {
            attempt: 2,
            ..Link::first(parent, each_tokens, pair)
        }
    }

    pub fn is_second(&self) -> bool {
        self.attempt == 2
    }

    /// The fields kept on the run's record.
    pub fn run_fields(&self) -> Vec<(&'static str, Av)> {
        vec![
            (F_OF, Av::S(self.parent.clone())),
            (F_NO, Av::N(self.attempt.to_string())),
            (F_TOKENS, Av::N(self.each_tokens.to_string())),
            (F_PAIR, Av::S(self.pair.clone())),
        ]
    }
}

/// The link a run's record carries, if it is one of a pair.
pub fn link_of_item(item: &Item) -> Option<Link> {
    let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
    };
    let parent = s(F_OF).filter(|p| !p.is_empty())?;
    let attempt = n(F_NO).filter(|a| matches!(a, 1 | 2))? as u8;
    Some(Link {
        parent,
        attempt,
        each_tokens: n(F_TOKENS).unwrap_or(0),
        pair: s(F_PAIR).unwrap_or_default(),
    })
}

/// The branch suffix a run works under: the repository's own (a
/// multi-repository run's `-{repo}`), plus `a2` for the second attempt.
pub fn suffix_for(link: Option<&Link>, repo_suffix: &str) -> String {
    match link {
        Some(l) if l.is_second() && repo_suffix.is_empty() => SECOND_SUFFIX.to_string(),
        Some(l) if l.is_second() => format!("{repo_suffix}-{SECOND_SUFFIX}"),
        _ => repo_suffix.to_string(),
    }
}

/// Both attempts' branch names for a ticket in a repository: the first on
/// the team's pattern, the second with `-a2`.
pub fn pair_branches(conv: &GitConventions, tokens: &Tokens, repo_suffix: &str) -> [String; 2] {
    let tpl = conv.branch_template();
    [
        gc::branch(tpl, tokens, repo_suffix),
        gc::branch(
            tpl,
            tokens,
            &suffix_for(Some(&Link::second("", 0, "")), repo_suffix),
        ),
    ]
}

/// Whether `head` is the other attempt's branch (or either branch, when
/// `me` is not in a pair and the pair is open): a pull request on it is
/// never this run's own work, and never a duplicate of it.
pub fn is_pair_branch(
    head: &str,
    conv: &GitConventions,
    tokens: &Tokens,
    repo_suffix: &str,
    me: Option<&Link>,
) -> bool {
    let [first, second] = pair_branches(conv, tokens, repo_suffix);
    // The default pattern too: a team that changed its pattern mid-pair.
    let default_first = gc::branch(gc::DEFAULT_BRANCH, tokens, repo_suffix);
    let default_second = gc::branch(
        gc::DEFAULT_BRANCH,
        tokens,
        &suffix_for(Some(&Link::second("", 0, "")), repo_suffix),
    );
    let is = |b: &str, names: [&String; 2]| names.iter().any(|n| n.as_str() == b);
    match me {
        Some(l) if l.is_second() => is(head, [&first, &default_first]),
        Some(_) => is(head, [&second, &default_second]),
        None => false,
    }
}

/// The strategy the second attempt runs: a prompt arm that is not the
/// standard one, the one whose settled record returns the most per dollar
/// (`records`: `(key, value per dollar)`), else the first built-in arm that
/// is not standard. Always different from the first attempt's, which is the
/// lighter-model strategy with the standard prompt.
pub fn second_arm(arms: &[&str], records: &[(String, Option<f64>)], standard: &str) -> String {
    let mut best: Option<(&str, f64)> = None;
    for a in arms.iter().filter(|a| **a != standard) {
        if let Some(Some(v)) = records.iter().find(|(k, _)| k == a).map(|(_, v)| *v) {
            if best.is_none_or(|(_, b)| v > b) {
                best = Some((a, v));
            }
        }
    }
    best.map(|(a, _)| a.to_string())
        .or_else(|| arms.iter().find(|a| **a != standard).map(|a| a.to_string()))
        .unwrap_or_else(|| standard.to_string())
}

/// What an attempt may spend: the half the pair was given, held to what the
/// run's own pick allows now (the caps may have moved since the pair
/// started). Never more than half the earned budget the pair was made from.
pub fn attempt_budget(link: &Link, picked_now: u64, caps_lowest: Option<u64>) -> u64 {
    let mut b = link.each_tokens;
    if picked_now > 0 {
        b = b.min(picked_now);
    }
    if let Some(c) = caps_lowest {
        b = b.min(c / 2);
    }
    b
}

/// How the pair stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairState {
    Open,
    Settled,
}

/// How a settled pair came out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Both made pull requests; one was kept.
    Picked,
    /// One attempt stopped; the other went on alone.
    Alone,
    /// Neither made a pull request.
    BothFailed,
}

impl Outcome {
    pub fn code(self) -> &'static str {
        match self {
            Outcome::Picked => "picked",
            Outcome::Alone => "alone",
            Outcome::BothFailed => "both_failed",
        }
    }

    pub fn from_code(c: &str) -> Option<Outcome> {
        [Outcome::Picked, Outcome::Alone, Outcome::BothFailed]
            .into_iter()
            .find(|o| o.code() == c)
    }
}

/// The pair's record on the teams table, one per ticket.
#[derive(Debug, Clone, PartialEq)]
pub struct PairRecord {
    pub team: String,
    /// The ticket's canonical key (`one_run::canonical`).
    pub key: String,
    pub ticket: String,
    pub repo: String,
    /// Where the ticket came from: `jira`, `github` or `alert`.
    pub source: String,
    /// The GitHub issue number of a GitHub ticket; `0` otherwise.
    pub issue: u64,
    pub first: String,
    pub second: String,
    pub each_tokens: u64,
    pub started_at: String,
    pub state: PairState,
    pub outcome: Option<Outcome>,
    pub winner: String,
    pub why: String,
    pub settled_at: String,
    /// Pull requests of the first and second attempt, as last seen.
    pub prs: [u64; 2],
    /// The run that speaks for the ticket once the pair is settled.
    pub speaker: String,
    /// The one comment about the pair, once it was said.
    pub said: bool,
}

impl PairRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        team: &str,
        key: &str,
        ticket: &str,
        repo: &str,
        first: &str,
        second: &str,
        each_tokens: u64,
        now: &str,
    ) -> Self {
        PairRecord {
            team: team.to_string(),
            key: key.to_string(),
            ticket: ticket.to_string(),
            repo: repo.to_string(),
            source: String::new(),
            issue: 0,
            first: first.to_string(),
            second: second.to_string(),
            each_tokens,
            started_at: now.to_string(),
            state: PairState::Open,
            outcome: None,
            winner: String::new(),
            why: String::new(),
            settled_at: String::new(),
            prs: [0, 0],
            speaker: first.to_string(),
            said: false,
        }
    }

    pub fn sk(&self) -> String {
        pair_sk(&self.key)
    }

    pub fn to_item(&self) -> Item {
        let s = |v: &str| Av::S(v.to_string());
        let mut i = Item::new();
        i.insert("team_id".into(), s(&self.team));
        i.insert("sk".into(), s(&self.sk()));
        i.insert("pair_key".into(), s(&self.key));
        i.insert("ticket".into(), s(&self.ticket));
        i.insert("repo".into(), s(&self.repo));
        i.insert("source".into(), s(&self.source));
        i.insert("issue".into(), Av::N(self.issue.to_string()));
        i.insert("first".into(), s(&self.first));
        i.insert("second".into(), s(&self.second));
        i.insert("each_tokens".into(), Av::N(self.each_tokens.to_string()));
        i.insert("started_at".into(), s(&self.started_at));
        i.insert(
            "state".into(),
            s(match self.state {
                PairState::Open => "open",
                PairState::Settled => "settled",
            }),
        );
        i.insert("outcome".into(), s(self.outcome.map_or("", Outcome::code)));
        i.insert("winner".into(), s(&self.winner));
        i.insert("why".into(), s(&self.why));
        i.insert("settled_at".into(), s(&self.settled_at));
        i.insert("pr_first".into(), Av::N(self.prs[0].to_string()));
        i.insert("pr_second".into(), Av::N(self.prs[1].to_string()));
        i.insert("speaker".into(), s(&self.speaker));
        i.insert("said".into(), Av::Bool(self.said));
        i
    }

    pub fn from_item(i: &Item) -> Option<Self> {
        let s = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let n = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
        };
        let first = s("first");
        let second = s("second");
        if first.is_empty() || second.is_empty() {
            return None;
        }
        Some(PairRecord {
            team: s("team_id"),
            key: s("pair_key"),
            ticket: s("ticket"),
            repo: s("repo"),
            source: s("source"),
            issue: n("issue"),
            first,
            second,
            each_tokens: n("each_tokens"),
            started_at: s("started_at"),
            state: if s("state") == "settled" {
                PairState::Settled
            } else {
                PairState::Open
            },
            outcome: Outcome::from_code(&s("outcome")),
            winner: s("winner"),
            why: s("why"),
            settled_at: s("settled_at"),
            prs: [n("pr_first"), n("pr_second")],
            speaker: s("speaker"),
            said: i.get("said").and_then(|v| v.as_bool().ok()).copied() == Some(true),
        })
    }

    pub fn runs(&self) -> [&str; 2] {
        [self.first.as_str(), self.second.as_str()]
    }

    pub fn has(&self, run_id: &str) -> bool {
        !run_id.is_empty() && self.runs().contains(&run_id)
    }

    /// Which attempt a run is, `0` or `1`.
    pub fn index_of(&self, run_id: &str) -> Option<usize> {
        self.runs().iter().position(|r| *r == run_id)
    }

    /// Whether a new pair may be made for the ticket: none exists, or the
    /// last one settled. A ticket never has two pairs open and a pair never
    /// has a third attempt.
    pub fn may_start(existing: Option<&PairRecord>) -> bool {
        existing.is_none_or(|p| p.state == PairState::Settled)
    }

    /// The pull request of `run_id` waits for the choice: it is one of an
    /// open pair's, or it is the loser of a settled pair that has not been
    /// closed yet. Only the winner is ever marked ready.
    pub fn holds_ready(&self, run_id: &str) -> bool {
        match self.state {
            PairState::Open => self.has(run_id),
            PairState::Settled => self.has(run_id) && self.winner != run_id,
        }
    }

    /// Whether `run_id` says nothing on the ticket: both attempts are quiet
    /// while the pair is open, and afterwards only the one that was kept (or
    /// the first, when neither was) speaks.
    pub fn muted(&self, run_id: &str) -> bool {
        match self.state {
            PairState::Open => self.has(run_id),
            PairState::Settled => self.has(run_id) && self.speaker != run_id,
        }
    }

    /// A sibling run is admitted as the pair's second attempt, exactly once:
    /// the pair names this run and is still open.
    pub fn admits(&self, run_id: &str) -> bool {
        self.state == PairState::Open && self.second == run_id
    }
}

/// The one-run guards' question: may `run_id`, a run with `link`, start
/// beside the live run that holds its ticket? Only when the link names the
/// holder as its parent and the pair names this run as its second attempt.
pub fn admits(link: Option<&Link>, holder: &str, pair: Option<&PairRecord>, run_id: &str) -> bool {
    let (Some(l), Some(p)) = (link, pair) else {
        return false;
    };
    l.is_second() && l.parent == holder && p.first == holder && p.admits(run_id)
}

pub fn pair_sk(key: &str) -> String {
    format!("{PAIR_SK}{key}")
}

// ── Where each attempt stands ───────────────────────────────────────────

/// What the selection reads about one attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct SideView {
    pub run_id: String,
    pub status: String,
    pub pr: u64,
    pub ci: Ci,
    /// The run stopped at its earned budget or a limit.
    pub limit_hit: bool,
    pub cost_usd: f64,
    /// A person merged it, marked it ready or asked for it.
    pub person_chose: bool,
    /// Lines the change adds and removes.
    pub lines: u64,
    /// The pull request's branch.
    pub branch: String,
}

impl SideView {
    pub fn blank(run_id: &str) -> Self {
        SideView {
            run_id: run_id.to_string(),
            status: st::RUNNING.to_string(),
            pr: 0,
            ci: Ci::Pending,
            limit_hit: false,
            cost_usd: 0.0,
            person_chose: false,
            lines: 0,
            branch: String::new(),
        }
    }

    pub fn working(&self) -> bool {
        matches!(
            self.status.as_str(),
            st::PENDING
                | st::QUEUED
                | st::RUNNING
                | st::AWAITING_CI
                | st::AWAITING_SETUP
                | st::AWAITING_CHANGE
        )
    }

    fn attempt(&self) -> Attempt {
        Attempt {
            pr: self.pr,
            ci: self.ci,
            cost_usd: self.cost_usd,
            person_chose: self.person_chose,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// Still working, or its CI still running.
    InFlight,
    /// Stopped without a pull request (failed, cancelled, closed, nothing to
    /// change, waiting on a person).
    Out,
    /// Has a pull request and its CI has said, or it hit its limit.
    Settled,
}

pub fn standing(v: &SideView) -> Standing {
    if v.pr == 0 {
        return if v.working() {
            Standing::InFlight
        } else {
            Standing::Out
        };
    }
    match v.ci {
        Ci::Passed => Standing::Settled,
        // Red while the run still fixes it is not an answer yet.
        Ci::Failed if v.working() && !v.limit_hit => Standing::InFlight,
        Ci::Failed => Standing::Settled,
        Ci::Pending if v.limit_hit => Standing::Settled,
        Ci::Pending => Standing::InFlight,
    }
}

/// What the selection pass does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Neither has settled and the pair is within its time.
    Wait,
    /// Both have a pull request: `winner` is kept (`0` or `1`).
    Select { winner: usize, why: Why },
    /// One attempt is out, so `winner` goes on alone.
    Alone { winner: usize },
    /// Neither made a pull request.
    BothFailed,
}

/// Whether the choice needs the separate judge: both settled, no person
/// chose, and CI cannot tell them apart.
pub fn needs_judge(a: &SideView, b: &SideView) -> bool {
    standing(a) == Standing::Settled
        && standing(b) == Standing::Settled
        && !a.person_chose
        && !b.person_chose
        && a.ci == b.ci
}

/// The selection: from each attempt's view, the seconds since the pair
/// started, and the judge's preference when it was asked.
pub fn step(a: &SideView, b: &SideView, age_secs: i64, judge: Option<usize>) -> Step {
    let timed_out = age_secs >= SELECT_TIMEOUT_SECS;
    // A person's choice outranks every wait: someone merged or marked one
    // ready while the other went on.
    let (sa, sb) = (standing(a), standing(b));
    let out = |s: Standing, v: &SideView| s == Standing::Out || (timed_out && v.pr == 0);
    match (out(sa, a), out(sb, b)) {
        (true, true) => return Step::BothFailed,
        (true, false) => return Step::Alone { winner: 1 },
        (false, true) => return Step::Alone { winner: 0 },
        _ => {}
    }
    let both_settled = sa == Standing::Settled && sb == Standing::Settled;
    let person = a.person_chose || b.person_chose;
    if both_settled || timed_out || person {
        let (winner, why) = attempts::choose(&a.attempt(), &b.attempt(), judge);
        return Step::Select { winner, why };
    }
    Step::Wait
}

// ── What is said ────────────────────────────────────────────────────────

/// The one short line on the pull request that was not kept.
pub fn loser_line(winner_pr: u64, why: Why, smaller: bool) -> String {
    match why {
        Why::Person => format!("Closed: a person chose the other attempt (#{winner_pr})"),
        Why::Ci => format!("Closed: the other attempt (#{winner_pr}) did better on CI"),
        Why::Judge => format!(
            "Closed: the other attempt (#{winner_pr}) passed CI and was judged the better change"
        ),
        Why::Cheaper if smaller => {
            format!("Closed: the other attempt (#{winner_pr}) passed CI with a smaller change")
        }
        Why::Cheaper => {
            format!("Closed: the other attempt (#{winner_pr}) passed CI at a lower cost")
        }
    }
}

/// The pair's one comment on the ticket.
pub fn ticket_line(outcome: Outcome, winner_pr: u64, loser_pr: u64, reasons: &[String]) -> String {
    match outcome {
        Outcome::Picked => format!(
            "CoderHelm tried this ticket twice and kept #{winner_pr}. The other attempt (#{loser_pr}) was closed."
        ),
        Outcome::Alone if winner_pr > 0 => format!(
            "CoderHelm tried this ticket twice. One attempt stopped, so #{winner_pr} is the pull request for it."
        ),
        Outcome::Alone => {
            "CoderHelm tried this ticket twice. One attempt stopped, so the other goes on alone."
                .to_string()
        }
        Outcome::BothFailed => {
            let mut s = "CoderHelm tried this ticket twice and neither attempt reached a pull request."
                .to_string();
            for r in reasons.iter().filter(|r| !r.trim().is_empty()) {
                s.push(' ');
                s.push_str(r.trim());
            }
            s
        }
    }
}

/// What the run page of the winner says.
pub fn winner_note(winner_pr: u64, why: Option<Why>) -> String {
    let because = match why {
        Some(Why::Person) => "a person chose it",
        Some(Why::Ci) => "its checks did better",
        Some(Why::Judge) => "a separate Claude model, reading only the two changes, preferred it and the checks could not tell them apart",
        Some(Why::Cheaper) => "the two could not be told apart, so the cheaper one was kept",
        None => "the other attempt stopped",
    };
    format!("This attempt's pull request (#{winner_pr}) was kept: {because}.")
}

/// What the board says about two attempts: on or off, then the last pair
/// results.
pub fn board_line(off: bool, supported: bool, last: &[PairRecord]) -> String {
    let state = if off {
        "off, turned off by an admin"
    } else if supported {
        "on"
    } else {
        "on when the record supports it"
    };
    let settled: Vec<&PairRecord> = last
        .iter()
        .filter(|p| p.state == PairState::Settled)
        .collect();
    if settled.is_empty() {
        return format!("Two attempts: {state}. No pair has finished yet.");
    }
    let results: Vec<String> = settled
        .iter()
        .take(BOARD_PAIRS)
        .map(|p| result_text(p))
        .collect();
    format!("Two attempts: {state}. Last pairs: {}.", results.join("; "))
}

/// One finished pair in a few words.
pub fn result_text(p: &PairRecord) -> String {
    let what = match p.outcome {
        Some(Outcome::Picked) => {
            let kept = if p.winner == p.first {
                p.prs[0]
            } else {
                p.prs[1]
            };
            format!("kept #{kept}")
        }
        Some(Outcome::Alone) => "one stopped, the other went on".to_string(),
        Some(Outcome::BothFailed) => "both stopped".to_string(),
        None => "open".to_string(),
    };
    format!("{} {what}", p.ticket)
}

/// The pairs the board lists: the team's last ones, newest first.
pub async fn last_pairs(
    dynamo: &aws_sdk_dynamodb::Client,
    teams_table: &str,
    team: &str,
) -> Vec<PairRecord> {
    let Ok(out) = dynamo
        .query()
        .table_name(teams_table)
        .key_condition_expression("team_id = :t AND begins_with(sk, :p)")
        .expression_attribute_values(":t", Av::S(team.to_string()))
        .expression_attribute_values(":p", Av::S(PAIR_SK.to_string()))
        .send()
        .await
    else {
        return Vec::new();
    };
    let mut v: Vec<PairRecord> = out
        .items()
        .iter()
        .filter_map(PairRecord::from_item)
        .collect();
    v.sort_by(|a, b| {
        b.settled_at
            .cmp(&a.settled_at)
            .then(b.started_at.cmp(&a.started_at))
    });
    v.truncate(BOARD_PAIRS);
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conv() -> GitConventions {
        GitConventions::default()
    }

    fn tokens() -> Tokens {
        Tokens::new("ABC-1", "ABC-1", "Fix the export")
    }

    fn view(run: &str, status: &str, pr: u64, ci: Ci) -> SideView {
        SideView {
            pr,
            ci,
            status: status.to_string(),
            ..SideView::blank(run)
        }
    }

    #[test]
    fn the_second_attempt_has_its_own_branch() {
        let [a, b] = pair_branches(&conv(), &tokens(), "");
        assert_eq!(a, "coderhelm/abc-1");
        assert_eq!(b, "coderhelm/abc-1-a2");
        let [_, b] = pair_branches(&conv(), &tokens(), "web");
        assert_eq!(b, "coderhelm/abc-1-web-a2");
        assert_eq!(suffix_for(None, "web"), "web");
        let l2 = Link::second("p", 1, "k");
        assert_eq!(suffix_for(Some(&l2), ""), "a2");
        assert_eq!(suffix_for(Some(&Link::first("p", 1, "k")), "web"), "web");
    }

    #[test]
    fn a_siblings_branch_is_never_this_runs_own_pull_request() {
        let first = Link::first("p", 1, "k");
        let second = Link::second("p", 1, "k");
        assert!(is_pair_branch(
            "coderhelm/abc-1-a2",
            &conv(),
            &tokens(),
            "",
            Some(&first)
        ));
        assert!(is_pair_branch(
            "coderhelm/abc-1",
            &conv(),
            &tokens(),
            "",
            Some(&second)
        ));
        assert!(!is_pair_branch(
            "coderhelm/abc-1",
            &conv(),
            &tokens(),
            "",
            Some(&first)
        ));
        assert!(!is_pair_branch(
            "coderhelm/abc-1-a2",
            &conv(),
            &tokens(),
            "",
            Some(&second)
        ));
        assert!(!is_pair_branch(
            "coderhelm/abc-1-a2",
            &conv(),
            &tokens(),
            "",
            None
        ));
    }

    #[test]
    fn the_second_arm_differs_from_the_first_and_follows_the_record() {
        let arms = ["standard", "read_first", "smallest_change"];
        let rec = vec![
            ("read_first".to_string(), Some(0.4)),
            ("smallest_change".to_string(), Some(0.9)),
        ];
        assert_eq!(second_arm(&arms, &rec, "standard"), "smallest_change");
        assert_eq!(second_arm(&arms, &[], "standard"), "read_first");
        assert_eq!(second_arm(&["standard"], &[], "standard"), "standard");
    }

    #[test]
    fn an_attempt_never_gets_more_than_its_half_or_the_caps_half() {
        let l = Link::second("p", 450_000, "k");
        assert_eq!(attempt_budget(&l, 900_000, None), 450_000);
        assert_eq!(attempt_budget(&l, 300_000, None), 300_000);
        assert_eq!(attempt_budget(&l, 900_000, Some(400_000)), 200_000);
        assert_eq!(attempt_budget(&l, 0, None), 450_000);
    }

    #[test]
    fn a_pair_is_the_tickets_and_a_third_attempt_is_never_admitted() {
        let mut p = PairRecord::new("t", "ticket:ABC-1", "ABC-1", "o/r", "r1", "r2", 100, "now");
        let l2 = Link::second("r1", 100, "ticket:ABC-1");
        // The sibling starts beside the live first run, once.
        assert!(admits(Some(&l2), "r1", Some(&p), "r2"));
        // A different run with the same link is not the second attempt.
        assert!(!admits(Some(&l2), "r1", Some(&p), "r3"));
        // No link, no pair: the ordinary guard.
        assert!(!admits(None, "r1", Some(&p), "r2"));
        assert!(!admits(Some(&l2), "r1", None, "r2"));
        // Another holder is not the parent.
        assert!(!admits(Some(&l2), "rX", Some(&p), "r2"));
        // No second pair while one is open.
        assert!(!PairRecord::may_start(Some(&p)));
        p.state = PairState::Settled;
        assert!(PairRecord::may_start(Some(&p)));
        assert!(PairRecord::may_start(None));
        assert!(!p.admits("r2"));
    }

    #[test]
    fn only_the_winner_is_ever_ready_and_one_voice_speaks() {
        let mut p = PairRecord::new("t", "k", "ABC-1", "o/r", "r1", "r2", 100, "now");
        assert!(p.holds_ready("r1") && p.holds_ready("r2"));
        assert!(p.muted("r1") && p.muted("r2"));
        assert!(!p.holds_ready("other") && !p.muted("other"));
        p.state = PairState::Settled;
        p.winner = "r2".into();
        p.speaker = "r2".into();
        assert!(p.holds_ready("r1") && !p.holds_ready("r2"));
        assert!(p.muted("r1") && !p.muted("r2"));
    }

    #[test]
    fn the_pair_record_round_trips() {
        let mut p = PairRecord::new(
            "t",
            "ticket:ABC-1",
            "ABC-1",
            "o/r",
            "r1",
            "r2",
            450_000,
            "n",
        );
        p.outcome = Some(Outcome::Picked);
        p.state = PairState::Settled;
        p.winner = "r2".into();
        p.prs = [11, 12];
        p.said = true;
        assert_eq!(PairRecord::from_item(&p.to_item()), Some(p));
    }

    #[test]
    fn a_run_carries_its_link_on_its_record() {
        let l = Link::second("r1", 450_000, "ticket:ABC-1");
        let mut item = Item::new();
        for (k, v) in l.run_fields() {
            item.insert(k.into(), v);
        }
        assert_eq!(link_of_item(&item), Some(l));
        assert_eq!(link_of_item(&Item::new()), None);
    }

    #[test]
    fn standing_reads_a_runs_pull_request_and_ci() {
        use Standing::*;
        assert_eq!(standing(&view("r", "running", 0, Ci::Pending)), InFlight);
        assert_eq!(standing(&view("r", "failed", 0, Ci::Pending)), Out);
        assert_eq!(standing(&view("r", "needs_input", 0, Ci::Pending)), Out);
        assert_eq!(standing(&view("r", "no_change", 0, Ci::Pending)), Out);
        assert_eq!(standing(&view("r", "running", 5, Ci::Passed)), Settled);
        assert_eq!(standing(&view("r", "running", 5, Ci::Failed)), InFlight);
        assert_eq!(standing(&view("r", "completed", 5, Ci::Failed)), Settled);
        assert_eq!(
            standing(&view("r", "awaiting_ci", 5, Ci::Pending)),
            InFlight
        );
        let mut hit = view("r", "completed", 5, Ci::Pending);
        hit.limit_hit = true;
        assert_eq!(standing(&hit), Settled);
    }

    #[test]
    fn selection_waits_for_both_then_picks_by_ci() {
        let a = view("r1", "awaiting_ci", 11, Ci::Passed);
        let pending = view("r2", "running", 12, Ci::Pending);
        assert_eq!(step(&a, &pending, 60, None), Step::Wait);
        let b = view("r2", "awaiting_ci", 12, Ci::Failed);
        let b = SideView {
            status: "completed".into(),
            ..b
        };
        assert_eq!(
            step(&a, &b, 60, Some(1)),
            Step::Select {
                winner: 0,
                why: Why::Ci
            }
        );
    }

    #[test]
    fn one_attempt_out_leaves_the_other_alone_and_both_out_is_one_outcome() {
        let ok = view("r1", "running", 0, Ci::Pending);
        let failed = view("r2", "failed", 0, Ci::Pending);
        assert_eq!(step(&ok, &failed, 10, None), Step::Alone { winner: 0 });
        assert_eq!(step(&failed, &ok, 10, None), Step::Alone { winner: 1 });
        let failed1 = view("r1", "cancelled", 0, Ci::Pending);
        assert_eq!(step(&failed1, &failed, 10, None), Step::BothFailed);
    }

    #[test]
    fn a_timeout_decides_with_what_each_has() {
        let a = view("r1", "awaiting_ci", 11, Ci::Pending);
        let b = view("r2", "running", 0, Ci::Pending);
        // Before the timeout the second may still make its pull request.
        assert_eq!(step(&a, &b, 100, None), Step::Wait);
        // After it, the one with a pull request goes on alone.
        assert_eq!(
            step(&a, &b, SELECT_TIMEOUT_SECS, None),
            Step::Alone { winner: 0 }
        );
        // Two pending pull requests at the timeout: the cheaper one.
        let mut c = view("r2", "awaiting_ci", 12, Ci::Pending);
        c.cost_usd = 1.0;
        let mut a2 = a.clone();
        a2.cost_usd = 2.0;
        assert_eq!(
            step(&a2, &c, SELECT_TIMEOUT_SECS, None),
            Step::Select {
                winner: 1,
                why: Why::Cheaper
            }
        );
        // Neither has a pull request at the timeout.
        let n1 = view("r1", "running", 0, Ci::Pending);
        assert_eq!(step(&n1, &b, SELECT_TIMEOUT_SECS, None), Step::BothFailed);
    }

    #[test]
    fn a_person_who_chose_one_ends_the_wait() {
        let mut a = view("r1", "completed", 11, Ci::Failed);
        a.person_chose = true;
        let b = view("r2", "running", 12, Ci::Pending);
        assert_eq!(
            step(&a, &b, 5, None),
            Step::Select {
                winner: 0,
                why: Why::Person
            }
        );
    }

    #[test]
    fn the_judge_is_asked_only_when_ci_cannot_tell_them_apart() {
        let a = view("r1", "completed", 11, Ci::Passed);
        let b = view("r2", "completed", 12, Ci::Passed);
        assert!(needs_judge(&a, &b));
        let c = view("r2", "completed", 12, Ci::Failed);
        assert!(!needs_judge(&a, &c));
        let mut p = a.clone();
        p.person_chose = true;
        assert!(!needs_judge(&p, &b));
        let pending = view("r2", "running", 12, Ci::Pending);
        assert!(!needs_judge(&a, &pending));
    }

    #[test]
    fn what_is_said_is_short_and_plain() {
        let l = loser_line(11, Why::Cheaper, true);
        assert_eq!(
            l,
            "Closed: the other attempt (#11) passed CI with a smaller change"
        );
        for why in [Why::Person, Why::Ci, Why::Judge, Why::Cheaper] {
            for smaller in [true, false] {
                let l = loser_line(7, why, smaller);
                assert!(l.starts_with("Closed: ") && l.contains("#7") && !l.contains('\n'));
                assert!(!l.contains('\u{2192}'));
            }
        }
        let t = ticket_line(Outcome::Picked, 11, 12, &[]);
        assert!(t.contains("#11") && t.contains("#12"));
        let both = ticket_line(
            Outcome::BothFailed,
            0,
            0,
            &["First: the checks stayed red.".into(), "".into()],
        );
        assert!(both.contains("neither attempt") && both.contains("stayed red"));
    }

    #[test]
    fn the_board_line_says_on_or_off_and_the_last_results() {
        assert_eq!(
            board_line(false, false, &[]),
            "Two attempts: on when the record supports it. No pair has finished yet."
        );
        let mut p = PairRecord::new("t", "k", "ABC-1", "o/r", "r1", "r2", 1, "n");
        p.state = PairState::Settled;
        p.outcome = Some(Outcome::Picked);
        p.winner = "r1".into();
        p.prs = [11, 12];
        let line = board_line(true, true, &[p]);
        assert!(line.starts_with("Two attempts: off, turned off by an admin."));
        assert!(line.contains("ABC-1 kept #11"));
    }
}
