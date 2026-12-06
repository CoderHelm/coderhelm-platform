//! One GitHub budget per installation, spent in order of who is waiting.
//!
//! GitHub gives an app installation a fixed number of REST requests an hour
//! (5,000 at the least). An install once used all of it: sweeps on timers
//! (a look at every finished run's pull request every 15 minutes, a read of
//! every pull request a security finding records, a description rebuilt
//! after every push) spent it beside the runs, and when it was gone a fix
//! round that had worked for two hours was left unfinished and its review
//! findings were deferred to a person. Nothing said where the requests went.
//!
//! The rules:
//!
//! - **Every request is counted** by who made it ([`caller`]): a run's own
//!   work, a fix round, a review, each named sweep. The worker's GitHub
//!   client counts where every request leaves (`send_tracked`), and the
//!   counts go on the analytics table by installation and hour
//!   ([`counts_key`]) and in one `github_budget` log line per message.
//! - **Work a person waits on comes first** ([`Priority::Foreground`]): a
//!   review, a round a person asked for, a chat. It may spend the whole
//!   budget.
//! - **A run's own steps come next** ([`Priority::Run`]): its passes, its
//!   CI wait and CI fix rounds, the merge steps, a description rebuilt. They
//!   spend while at least [`PEOPLE_RESERVE_PCT`] percent of the hour's
//!   budget is left, then wait for the reset, so a busy hour of runs never
//!   leaves a review or a person's answer waiting for it.
//! - **Sweeps come last** ([`Priority::Background`]). A sweep spends only
//!   while at least [`RUN_RESERVE_PCT`] percent of the hour's budget is left
//!   (the rest is the runs'), and never more than its own [`hourly_cap`] an
//!   hour. The caps add up to less than the background share of the smallest
//!   budget, so every sweep together can't reach the runs' share.
//! - **Giving findings back has a floor** ([`caller::FLOOR`]): the security
//!   release (a finding's pull request or run is over) may spend a few
//!   requests an hour inside the runs' share, so a busy hour never leaves a
//!   closed pull request's findings claimed. Its cap is small and its own.
//! - **A spent limit sends nothing**: once GitHub said the hour's budget is
//!   gone, no caller sends another request until the reset ([`decide`]); the
//!   request comes back as the limit it would have met, and the caller waits
//!   (`common::github_wait`).
//! - **A conditional request that comes back unchanged costs nothing**
//!   (GitHub doesn't count a 304), so it isn't counted here either, and a
//!   sweep at its own cap may still ask one ([`decide_read`]).

/// Percent of the hourly budget background work never spends: it stops
/// while less than this is left.
pub const RUN_RESERVE_PCT: u64 = 50;

/// Percent of the hourly budget a run's own steps never spend: kept for the
/// work a person waits on (a review, a person's answer, a chat).
pub const PEOPLE_RESERVE_PCT: u64 = 10;

/// The smallest hourly budget GitHub gives an installation.
pub const SMALLEST_LIMIT: u64 = 5_000;

/// Who a request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Priority {
    /// A person is waiting on it: a review, a round they asked for, a chat.
    Foreground,
    /// A run's own steps: they leave the last of the hour to people.
    Run,
    /// A sweep on a timer, or work nobody is waiting on.
    Background,
}

/// The labels requests are counted under.
pub mod caller {
    /// A ticket run's own steps (plan, implement, the pull request).
    pub const RUN: &str = "run";
    /// A round on an open pull request a person asked for (their review or
    /// comment).
    pub const FIX_ROUND: &str = "fix_round";
    /// A run waiting on its pull request's CI, and the CI fix rounds that
    /// wait leads to.
    pub const CI: &str = "ci";
    /// A pull request review.
    pub const REVIEW: &str = "review";
    /// The ready decision of a pull request.
    pub const READY: &str = "ready";
    /// Merge, release steps, the post-merge check, restacking.
    pub const MERGE: &str = "merge";
    /// End-to-end results and actions.
    pub const TESTS: &str = "tests";
    /// Onboarding, setup, skills, plugins a person started.
    pub const SETUP: &str = "setup";
    /// A security webhook event.
    pub const SECURITY_EVENT: &str = "security_event";
    /// The plan and brain chats' tools.
    pub const CHAT: &str = "chat";
    /// AI tools connected to CoderHelm's MCP server (`/mcp`): someone is
    /// waiting on the answer, so it is foreground like Chat.
    pub const MCP: &str = "mcp";
    /// The description of a pull request rebuilt after CoderHelm's push.
    pub const DESCRIPTION: &str = "description";
    /// Anything not labelled (a spawned task).
    pub const OTHER: &str = "other";

    /// Reviews stuck without a verdict.
    pub const SWEEP_REVIEW: &str = "sweep:review";
    /// Finished runs whose pull request is still a draft.
    pub const SWEEP_DRAFTS: &str = "sweep:drafts";
    /// Finished runs' pull requests through merge and deploy.
    pub const SWEEP_PR_WATCH: &str = "sweep:pr_watch";
    /// Deploy counts.
    pub const SWEEP_DEPLOYS: &str = "sweep:deploys";
    /// Reminders for reviews nobody answered.
    pub const SWEEP_REVIEW_REMINDER: &str = "sweep:review_reminder";
    /// Merged and closed pull requests' outcomes.
    pub const SWEEP_PR_OUTCOMES: &str = "sweep:pr_outcomes";
    /// Skill repositories.
    pub const SWEEP_SKILLS: &str = "sweep:skills";
    /// Stale pull requests.
    pub const SWEEP_STALE_PRS: &str = "sweep:stale_prs";
    /// Agent files gone out of date.
    pub const SWEEP_AGENT_FILES: &str = "sweep:agent_files";
    /// Security findings: sources, the reconcile of their pull requests.
    pub const SWEEP_SECURITY: &str = "sweep:security";
    /// Plugin sources.
    pub const SWEEP_PLUGINS: &str = "sweep:plugins";
    /// Knowledge sources.
    pub const SWEEP_KNOWLEDGE: &str = "sweep:knowledge";
    /// Automatic fixes of log findings.
    pub const SWEEP_LOG_AUTOFIX: &str = "sweep:log_autofix";
    /// The code graph index.
    pub const SWEEP_GRAPH: &str = "sweep:graph";
    /// Lessons and outcomes learned after a pull request closed.
    pub const SWEEP_LEARNING: &str = "sweep:learning";
    /// The weekly summary.
    pub const SWEEP_WEEKLY: &str = "sweep:weekly";
    /// Quarantined tests: releases, followed fixes and removals.
    pub const SWEEP_QUARANTINE: &str = "sweep:quarantine";
    /// Duplicate follow-ups closing themselves.
    pub const SWEEP_FOLLOWUP_DEDUPE: &str = "sweep:followup_dedupe";
    /// The dashboard's pull requests view: the sync of every open pull
    /// request's record (`common::pr_record`), one GraphQL search per
    /// organization, at install and once an hour.
    pub const SWEEP_DASHBOARD_PRS: &str = "sweep:dashboard_prs";

    /// The security release's reads (a finding's pull request or run)
    /// while `sweep:security` is held: a few each sweep, so the release
    /// makes progress whatever the hour's budget (see [`FLOOR`]).
    pub const SWEEP_SECURITY_FLOOR: &str = "sweep:security_floor";

    /// A run's own steps: they spend until [`super::PEOPLE_RESERVE_PCT`]
    /// percent of the hour is left, then wait for the reset.
    pub const RUN_STEPS: &[&str] = &[RUN, CI, MERGE, TESTS, DESCRIPTION, SECURITY_EVENT];

    /// Background callers that may spend inside the runs' share, with their
    /// hourly cap of counted requests per installation. Their caps together
    /// stay a small part of the smallest budget.
    pub const FLOOR: &[(&str, u64)] = &[(SWEEP_SECURITY_FLOOR, 60)];

    /// Every background caller with its hourly cap of counted requests per
    /// installation (see [`super::hourly_cap`]).
    pub const BACKGROUND: &[(&str, u64)] = &[
        (SWEEP_REVIEW, 120),
        (SWEEP_DRAFTS, 120),
        (SWEEP_PR_WATCH, 240),
        (SWEEP_DEPLOYS, 210),
        (SWEEP_REVIEW_REMINDER, 120),
        (SWEEP_PR_OUTCOMES, 120),
        (SWEEP_SKILLS, 60),
        (SWEEP_STALE_PRS, 200),
        (SWEEP_AGENT_FILES, 60),
        (SWEEP_SECURITY, 300),
        (SWEEP_PLUGINS, 60),
        (SWEEP_KNOWLEDGE, 200),
        (SWEEP_LOG_AUTOFIX, 60),
        (SWEEP_GRAPH, 250),
        (SWEEP_LEARNING, 100),
        (SWEEP_WEEKLY, 100),
        (SWEEP_QUARANTINE, 90),
        (SWEEP_FOLLOWUP_DEDUPE, 30),
        (SWEEP_DASHBOARD_PRS, 60),
    ];
}

/// Whether `caller`'s requests are for someone waiting. An unknown label is
/// foreground: work is never held because nobody labelled it.
pub fn priority(caller: &str) -> Priority {
    if capped().any(|(c, _)| c == caller) {
        Priority::Background
    } else if caller::RUN_STEPS.contains(&caller) {
        Priority::Run
    } else {
        Priority::Foreground
    }
}

/// The most counted requests a background caller makes for one installation
/// in one hour. None for foreground work, which has no cap of its own.
pub fn hourly_cap(caller: &str) -> Option<u64> {
    capped().find(|(c, _)| *c == caller).map(|(_, cap)| cap)
}

/// Every caller with an hourly cap: the sweeps, and those with a floor.
pub fn capped() -> impl Iterator<Item = (&'static str, u64)> {
    caller::BACKGROUND
        .iter()
        .chain(caller::FLOOR)
        .map(|(c, cap)| (*c, *cap))
}

/// Whether `caller` may spend inside the runs' share (its cap still holds).
pub fn has_floor(caller: &str) -> bool {
    caller::FLOOR.iter().any(|(c, _)| *c == caller)
}

/// GitHub's hourly REST budget for one installation, as its last response
/// said: requests left, of how many, and when it refills (epoch seconds).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    pub remaining: u64,
    pub limit: u64,
    pub reset: u64,
}

impl Budget {
    /// Requests background work may still spend before it reaches the runs'
    /// share. 0 once the reserve is touched.
    pub fn background_left(&self) -> u64 {
        self.remaining
            .saturating_sub(self.limit * RUN_RESERVE_PCT / 100)
    }

    /// Whether what is left is the share kept for people.
    pub fn people_only(&self) -> bool {
        self.remaining < self.limit * PEOPLE_RESERVE_PCT / 100
    }

    /// Whether this reading is over: the hour it describes has reset, and
    /// the next response tells the new budget.
    pub fn is_past(&self, now: u64) -> bool {
        self.reset > 0 && self.reset <= now
    }
}

/// The structured line each GitHub rate limit is logged with, refused by
/// GitHub or held back here (`source`: "github" or "budget"). The install's
/// alarm (infra/lib/monitoring-stack.ts) reads it against the worker's
/// invocations, so a spent budget is seen while every caller still catches it.
pub const RATE_LIMITED_EVENT: &str = "github_rate_limited";

/// Why a request isn't sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    /// GitHub said the hour's budget is gone: nothing is sent until the
    /// reset, whoever asks.
    LimitSpent,
    /// What is left of the hour is the runs' share.
    ReservedForRuns,
    /// What is left of the hour is kept for work a person waits on.
    ReservedForPeople,
    /// The caller made its hour's requests for this installation.
    HourlyCap,
}

impl Hold {
    pub fn as_str(self) -> &'static str {
        match self {
            Hold::LimitSpent => "GitHub's hourly limit is spent",
            Hold::ReservedForRuns => "what is left of GitHub's hourly budget is kept for runs",
            Hold::ReservedForPeople => {
                "the last of GitHub's hourly budget is kept for reviews and people's answers"
            }
            Hold::HourlyCap => "it made its requests for this hour",
        }
    }
}

/// Whether a request may be sent now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spend {
    Go,
    /// Not sent: why, and how many seconds until it may be.
    Hold {
        why: Hold,
        wait_secs: u64,
    },
}

/// The start of the hour after `now` (epoch seconds).
fn next_hour(now: u64) -> u64 {
    (now / 3600 + 1) * 3600
}

/// The one decision every request takes before it is sent.
///
/// `limited_until`: until when GitHub said the installation's hourly budget
/// is gone (epoch seconds), when it did. `spent_this_hour`: counted requests
/// `caller` already made for the installation in the hour of `now`.
pub fn decide(
    caller: &str,
    budget: Option<Budget>,
    limited_until: Option<u64>,
    spent_this_hour: u64,
    now: u64,
) -> Spend {
    if let Some(until) = limited_until.filter(|u| *u > now) {
        return Spend::Hold {
            why: Hold::LimitSpent,
            wait_secs: until - now,
        };
    }
    match priority(caller) {
        Priority::Foreground => return Spend::Go,
        Priority::Run => {
            return match budget.filter(|b| !b.is_past(now) && b.people_only()) {
                Some(b) => Spend::Hold {
                    why: Hold::ReservedForPeople,
                    wait_secs: b.reset.saturating_sub(now).max(60),
                },
                None => Spend::Go,
            };
        }
        Priority::Background => {}
    }
    if let Some(b) = budget.filter(|b| !b.is_past(now) && !has_floor(caller)) {
        if b.background_left() == 0 {
            return Spend::Hold {
                why: Hold::ReservedForRuns,
                wait_secs: b.reset.saturating_sub(now).max(60),
            };
        }
    }
    if hourly_cap(caller).is_some_and(|cap| spent_this_hour >= cap) {
        return Spend::Hold {
            why: Hold::HourlyCap,
            wait_secs: next_hour(now) - now,
        };
    }
    Spend::Go
}

/// Percent over its hourly cap a sweep's conditional reads may still go.
///
/// A conditional read (one sent with the validator GitHub gave it) that
/// comes back 304 isn't counted by GitHub, so a sweep at its cap that only
/// asks whether things changed costs nothing. Holding those reads at the cap
/// left an idle installation's sweeps refused every hour, each refusal
/// logged as a rate limit, while GitHub had most of the hour left. A read
/// that did change comes back whole and is counted; this grace bounds how
/// many of those a sweep makes past its cap. The share kept for runs and a
/// spent limit hold conditional reads like any other.
pub const CONDITIONAL_GRACE_PCT: u64 = 25;

/// [`decide`] for a request that may be a conditional read: `conditional`
/// when it carries a validator, so an unchanged answer is free.
pub fn decide_read(
    caller: &str,
    budget: Option<Budget>,
    limited_until: Option<u64>,
    spent_this_hour: u64,
    now: u64,
    conditional: bool,
) -> Spend {
    let d = decide(caller, budget, limited_until, spent_this_hour, now);
    match (d, hourly_cap(caller)) {
        (
            Spend::Hold {
                why: Hold::HourlyCap,
                ..
            },
            Some(cap),
        ) if conditional && spent_this_hour < cap + cap * CONDITIONAL_GRACE_PCT / 100 => Spend::Go,
        _ => d,
    }
}

impl Hold {
    /// Whether this hold is a rate limit worth the install's alarm
    /// ([`RATE_LIMITED_EVENT`]): GitHub's limit spent, or a share kept for
    /// runs or people that work had to wait for. A sweep reaching its own
    /// hourly cap is CoderHelm pacing itself, with GitHub's budget left.
    pub fn alarms(self) -> bool {
        !matches!(self, Hold::HourlyCap)
    }
}

/// How many more counted requests a background caller may make for an
/// installation right now: what is left of its hourly cap, and never into
/// the runs' share. A sweep sizes its batch with this. `u64::MAX` for
/// foreground work.
pub fn allowance(
    caller: &str,
    budget: Option<Budget>,
    limited_until: Option<u64>,
    spent_this_hour: u64,
    now: u64,
) -> u64 {
    match decide(caller, budget, limited_until, spent_this_hour, now) {
        Spend::Hold { .. } => 0,
        Spend::Go => {
            let Some(cap) = hourly_cap(caller) else {
                return u64::MAX;
            };
            let of_cap = cap.saturating_sub(spent_this_hour);
            match budget.filter(|b| !b.is_past(now)) {
                Some(b) if has_floor(caller) => of_cap.min(b.remaining),
                Some(b) => of_cap.min(b.background_left()),
                None => of_cap,
            }
        }
    }
}

/// The one line a sweep logs when it skips an installation's cycle.
pub fn skip_line(caller: &str, why: Hold, wait_secs: u64) -> String {
    format!(
        "{caller} skipped this cycle for the installation: {}; it looks again in about {} min",
        why.as_str(),
        wait_secs.div_ceil(60).max(1)
    )
}

/// The analytics table's partition for an installation's GitHub budget.
pub fn partition(installation_id: u64) -> String {
    format!("GITHUB#{installation_id}")
}

/// The sort key of an hour's request counts (`now`: epoch seconds).
pub fn counts_key(now: u64) -> String {
    let t = chrono::DateTime::from_timestamp(now as i64, 0).unwrap_or_default();
    format!("HOUR#{}", t.format("%Y-%m-%dT%H"))
}

/// The sort key of the installation's last known budget.
pub const STATE_KEY: &str = "STATE";

/// How long an hour's counts are kept (seconds).
pub const COUNTS_TTL_SECS: u64 = 14 * 24 * 3600;

/// The attribute an hour's record counts `caller`'s requests under.
pub fn count_attr(caller: &str) -> String {
    format!(
        "req_{}",
        caller
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect::<String>()
    )
}

/// Runs admitted against the installation's hour, before their steps start.
///
/// The per-request rules above hold each request as it leaves, so a fan-out
/// of runs (many tickets started together) used to start every run at once:
/// all of them spent until the share kept for people, then all of them waited
/// for the reset together, each saying "Waiting for GitHub's hourly limit".
/// Admission sits in front: a run's next GitHub-heavy step (a ticket step, a
/// CI round) starts when what it is expected to spend fits what is left of the
/// runs' share, after the steps already running and the runs ahead of it in
/// line. Otherwise it waits its turn, in arrival order, and its page says when
/// it starts.
///
/// - **What is left** is GitHub's own last word: the installation's
///   `remaining` and `reset` from the rate-limit headers, less the share kept
///   for people ([`PEOPLE_RESERVE_PCT`]). No reading yet is a full hour of the
///   smallest budget; a reading past its reset is the full limit again.
/// - **What a step spends** is learned per caller from the counts the worker
///   already keeps ([`Ledger::cost`]): the mean of the steps it saw. A caller
///   with nothing learned yet starts at [`FIRST_GUESS_PCT`] percent of the
///   hour, until its first step reports.
/// - **A running step holds its expected spend** until it ends, or for
///   [`HOLD_SECS`] at most (a killed step). The requests it already sent also
///   show in `remaining`, so a step is counted twice while it runs: admission
///   errs on the side of waiting.
/// - **The line keeps arrival order.** A run ahead in line always starts
///   first; a run that stops coming back (ended, cancelled) leaves the line
///   after [`LINE_STALE_SECS`].
pub mod admission {
    use super::{Budget, PEOPLE_RESERVE_PCT, SMALLEST_LIMIT};

    /// The longest a running step holds its share: one invocation's life and
    /// a minute.
    pub const HOLD_SECS: u64 = 960;

    /// A run in line that hasn't come back for this long left it.
    pub const LINE_STALE_SECS: u64 = 2 * 900 + 120;

    /// What a caller with no step learned is expected to spend, in percent
    /// of the hour's budget.
    pub const FIRST_GUESS_PCT: u64 = 2;

    /// A step running now, holding what it is expected to spend.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Holder {
        pub key: String,
        pub need: u64,
        /// Epoch seconds after which the hold is gone (a killed step).
        pub until: u64,
    }

    /// A run waiting its turn.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Waiting {
        pub key: String,
        pub need: u64,
        /// When it first asked (epoch milliseconds): the line's order.
        pub arrived_ms: u64,
        /// When it last asked (epoch seconds).
        pub seen: u64,
    }

    /// One installation's admissions.
    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    pub struct Ledger {
        pub held: Vec<Holder>,
        pub line: Vec<Waiting>,
    }

    /// Whether a step starts now.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Admit {
        Go,
        /// Not yet: how many runs are ahead of it, and when it is expected
        /// to start (epoch seconds).
        Wait {
            ahead: usize,
            start_at: u64,
        },
    }

    /// What a step of `caller` is expected to spend: the mean of the steps
    /// learned (`sum` requests over `steps` steps), or the first guess.
    pub fn cost(sum: u64, steps: u64, limit: u64) -> u64 {
        if steps == 0 {
            return (limit.max(1) * FIRST_GUESS_PCT / 100).max(1);
        }
        sum.div_ceil(steps).max(1)
    }

    /// The runs' share of a whole hour of this budget.
    fn hour_share(limit: u64) -> u64 {
        limit - limit * PEOPLE_RESERVE_PCT / 100
    }

    /// The reading as it stands at `now`: what the runs may spend now, the
    /// share of a whole hour, and when the next hour starts.
    fn standing(budget: Option<Budget>, now: u64) -> (u64, u64, u64) {
        let b = budget.unwrap_or(Budget {
            remaining: SMALLEST_LIMIT,
            limit: SMALLEST_LIMIT,
            reset: 0,
        });
        let full = hour_share(b.limit);
        if b.reset == 0 {
            return (full, full, (now / 3600 + 1) * 3600);
        }
        if b.is_past(now) {
            // A new hour began since the reading; the one after it starts an
            // hour after that reset.
            let mut next = b.reset + 3600;
            while next <= now {
                next += 3600;
            }
            return (full, full, next);
        }
        let reserve = b.limit * PEOPLE_RESERVE_PCT / 100;
        (b.remaining.saturating_sub(reserve), full, b.reset)
    }

    impl Ledger {
        /// Drops holds of steps that can't still be running and runs that
        /// left the line.
        pub fn prune(&mut self, now: u64) {
            self.held.retain(|h| h.until > now);
            self.line.retain(|w| w.seen + LINE_STALE_SECS > now);
            self.line
                .sort_by(|a, b| (a.arrived_ms, &a.key).cmp(&(b.arrived_ms, &b.key)));
        }

        fn outstanding(&self) -> u64 {
            self.held.iter().map(|h| h.need).sum()
        }

        /// Whether `key`'s next step, expected to spend `need`, starts now.
        /// `limited_until`: GitHub said the hour is spent until then. A step
        /// that starts holds its share; one that waits keeps its place.
        pub fn admit(
            &mut self,
            key: &str,
            need: u64,
            budget: Option<Budget>,
            limited_until: Option<u64>,
            now: u64,
            now_ms: u64,
        ) -> Admit {
            self.prune(now);
            let (left, full, next_hour) = standing(budget, now);
            // A step larger than a whole hour's share still runs, alone.
            let need = need.min(full).max(1);
            // The same run already holding (an overlapping message of it):
            // it is already counted.
            if self.held.iter().any(|h| h.key == key) {
                return Admit::Go;
            }
            let spent_until = limited_until.filter(|u| *u > now);
            // First in line, or no line at all (a run not in it counts the
            // whole line ahead of it).
            let first = self.line.iter().take_while(|w| w.key != key).count() == 0;
            let fits = spent_until.is_none() && self.outstanding() + need <= left;
            if first && fits {
                self.line.retain(|w| w.key != key);
                self.held.push(Holder {
                    key: key.to_string(),
                    need,
                    until: now + HOLD_SECS,
                });
                return Admit::Go;
            }
            match self.line.iter_mut().find(|w| w.key == key) {
                Some(w) => {
                    w.seen = now;
                    w.need = need;
                }
                None => self.line.push(Waiting {
                    key: key.to_string(),
                    need,
                    arrived_ms: now_ms,
                    seen: now,
                }),
            }
            self.prune(now);
            let ahead = self.line.iter().take_while(|w| w.key != key).count();
            let start_at = self.projected_start(key, left, full, next_hour, spent_until, now);
            Admit::Wait { ahead, start_at }
        }

        /// When `key` is expected to start: the line ahead of it starts in
        /// order as running steps end (at their hold's end, at the latest)
        /// and as hours reset.
        fn projected_start(
            &self,
            key: &str,
            left: u64,
            full: u64,
            next_hour: u64,
            spent_until: Option<u64>,
            now: u64,
        ) -> u64 {
            let mut t = now;
            let mut cap = left;
            let mut hour = next_hour;
            if let Some(u) = spent_until {
                // Nothing goes before the reset GitHub named.
                t = u;
                cap = full;
                hour = u + 3600;
            }
            let mut releases: Vec<(u64, u64)> =
                self.held.iter().map(|h| (h.until.max(t), h.need)).collect();
            releases.sort_unstable();
            let mut held: u64 = if spent_until.is_some() {
                0
            } else {
                self.outstanding()
            };
            if spent_until.is_some() {
                releases.clear();
            }
            let mut releases = releases.into_iter().peekable();
            for w in &self.line {
                while held + w.need > cap {
                    match releases.peek().copied() {
                        Some((at, need)) if at < hour => {
                            releases.next();
                            t = t.max(at);
                            held = held.saturating_sub(need);
                        }
                        _ => {
                            t = t.max(hour);
                            hour += 3600;
                            cap = full;
                            held = 0;
                            releases = Vec::new().into_iter().peekable();
                        }
                    }
                }
                if w.key == key {
                    return t;
                }
                held += w.need;
            }
            t
        }

        /// The step of `key` ended: what it held is free again.
        pub fn release(&mut self, key: &str) {
            self.held.retain(|h| h.key != key);
        }

        /// As kept on the installation's record: `key=need:until;...` and
        /// `key=need:arrived_ms:seen;...`.
        pub fn to_attrs(&self) -> (String, String) {
            let held = self
                .held
                .iter()
                .map(|h| format!("{}={}:{}", h.key, h.need, h.until))
                .collect::<Vec<_>>()
                .join(";");
            let line = self
                .line
                .iter()
                .map(|w| format!("{}={}:{}:{}", w.key, w.need, w.arrived_ms, w.seen))
                .collect::<Vec<_>>()
                .join(";");
            (held, line)
        }

        pub fn from_attrs(held: &str, line: &str) -> Self {
            let nums =
                |v: &str| -> Vec<u64> { v.split(':').filter_map(|n| n.parse().ok()).collect() };
            let held = held
                .split(';')
                .filter_map(|p| {
                    let (k, v) = p.rsplit_once('=')?;
                    match nums(v)[..] {
                        [need, until] => Some(Holder {
                            key: k.to_string(),
                            need,
                            until,
                        }),
                        _ => None,
                    }
                })
                .collect();
            let line = line
                .split(';')
                .filter_map(|p| {
                    let (k, v) = p.rsplit_once('=')?;
                    match nums(v)[..] {
                        [need, arrived_ms, seen] => Some(Waiting {
                            key: k.to_string(),
                            need,
                            arrived_ms,
                            seen,
                        }),
                        _ => None,
                    }
                })
                .collect();
            Self { held, line }
        }
    }

    /// What a run's page says while it waits its turn.
    pub fn waiting_text(ahead: usize, start_at: u64) -> String {
        let place = match ahead {
            0 => "next in line".to_string(),
            1 => "1 run ahead".to_string(),
            n => format!("{n} runs ahead"),
        };
        format!(
            "Waiting its turn for GitHub's hourly budget ({place}); starts by itself at about {}",
            crate::github_wait::clock(start_at)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_794_000_000;

    fn budget(remaining: u64) -> Option<Budget> {
        Some(Budget {
            remaining,
            limit: 5_000,
            reset: NOW + 1_800,
        })
    }

    #[test]
    fn work_a_person_waits_on_spends_the_whole_budget() {
        for c in [
            caller::FIX_ROUND,
            caller::REVIEW,
            caller::READY,
            caller::SETUP,
            caller::CHAT,
            caller::MCP,
            caller::OTHER,
            "a label nobody listed",
        ] {
            assert_eq!(priority(c), Priority::Foreground, "{c}");
            assert_eq!(decide(c, budget(1), None, 9_999, NOW), Spend::Go, "{c}");
            assert_eq!(hourly_cap(c), None);
            assert_eq!(allowance(c, budget(1), None, 0, NOW), u64::MAX);
        }
    }

    #[test]
    fn a_runs_own_steps_leave_the_last_of_the_hour_to_people() {
        for c in caller::RUN_STEPS {
            assert_eq!(priority(c), Priority::Run, "{c}");
            assert_eq!(hourly_cap(c), None);
            // Below the sweeps' reserve, a run still goes.
            assert_eq!(decide(c, budget(2_000), None, 9_999, NOW), Spend::Go);
            assert_eq!(decide(c, budget(500), None, 0, NOW), Spend::Go, "{c}");
            // Under a tenth of the hour left: kept for people, until the reset.
            assert_eq!(
                decide(c, budget(499), None, 0, NOW),
                Spend::Hold {
                    why: Hold::ReservedForPeople,
                    wait_secs: 1_800
                },
                "{c}"
            );
            assert_eq!(allowance(c, budget(499), None, 0, NOW), 0);
        }
        // ...while a review and a person's round go on to the last request.
        for c in [caller::REVIEW, caller::FIX_ROUND, caller::CHAT, caller::MCP] {
            assert_eq!(decide(c, budget(1), None, 0, NOW), Spend::Go, "{c}");
        }
        // A reading from before the reset says nothing about this hour.
        let old = Some(Budget {
            remaining: 3,
            limit: 5_000,
            reset: NOW - 10,
        });
        assert_eq!(decide(caller::RUN, old, None, 0, NOW), Spend::Go);
        // No run step is also a sweep.
        assert!(caller::RUN_STEPS
            .iter()
            .all(|r| !capped().any(|(c, _)| c == *r)));
    }

    #[test]
    fn a_sweep_never_spends_the_share_kept_for_runs() {
        for (c, _) in caller::BACKGROUND {
            assert_eq!(priority(c), Priority::Background);
            // Half the budget left: one more request would be the runs'.
            assert_eq!(
                decide(c, budget(2_500), None, 0, NOW),
                Spend::Hold {
                    why: Hold::ReservedForRuns,
                    wait_secs: 1_800
                },
                "{c}"
            );
            assert_eq!(decide(c, budget(2_501), None, 0, NOW), Spend::Go, "{c}");
            assert_eq!(allowance(c, budget(2_500), None, 0, NOW), 0);
            // A batch is sized to stop at the reserve.
            assert_eq!(allowance(c, budget(2_510), None, 0, NOW), 10);
        }
        // A reading from before the reset says nothing about this hour.
        let old = Some(Budget {
            remaining: 3,
            limit: 5_000,
            reset: NOW - 10,
        });
        assert_eq!(decide(caller::SWEEP_PR_WATCH, old, None, 0, NOW), Spend::Go);
        // No reading yet: the first response tells it.
        assert_eq!(
            decide(caller::SWEEP_PR_WATCH, None, None, 0, NOW),
            Spend::Go
        );
    }

    #[test]
    fn each_sweep_has_an_hourly_cap_and_all_of_them_fit_the_background_share() {
        let cap = hourly_cap(caller::SWEEP_PR_WATCH).unwrap();
        assert_eq!(cap, 240);
        assert_eq!(
            decide(caller::SWEEP_PR_WATCH, budget(4_900), None, cap - 1, NOW),
            Spend::Go
        );
        let held = decide(caller::SWEEP_PR_WATCH, budget(4_900), None, cap, NOW);
        assert!(
            matches!(held, Spend::Hold { why: Hold::HourlyCap, wait_secs } if wait_secs <= 3_600),
            "{held:?}"
        );
        assert_eq!(
            allowance(caller::SWEEP_PR_WATCH, budget(4_900), None, cap - 7, NOW),
            7
        );
        // Every sweep at its cap, on the smallest budget GitHub gives, still
        // leaves the runs their share.
        let all: u64 = caller::BACKGROUND.iter().map(|(_, c)| c).sum();
        assert!(
            all <= SMALLEST_LIMIT * (100 - RUN_RESERVE_PCT) / 100,
            "{all}"
        );
        // No label is listed twice.
        let mut names: Vec<&str> = caller::BACKGROUND.iter().map(|(c, _)| *c).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), caller::BACKGROUND.len());
    }

    #[test]
    fn the_release_floor_spends_inside_the_runs_share_up_to_its_own_cap() {
        let c = caller::SWEEP_SECURITY_FLOOR;
        assert_eq!(priority(c), Priority::Background);
        // Below the reserve, where every sweep is held, the floor goes on.
        assert_eq!(
            decide(caller::SWEEP_SECURITY, budget(2_000), None, 0, NOW),
            Spend::Hold {
                why: Hold::ReservedForRuns,
                wait_secs: 1_800
            }
        );
        assert_eq!(decide(c, budget(2_000), None, 0, NOW), Spend::Go);
        assert_eq!(allowance(c, budget(2_000), None, 10, NOW), 50);
        // ...up to its own cap, then it waits for the next hour.
        let cap = hourly_cap(c).unwrap();
        assert!(matches!(
            decide(c, budget(2_000), None, cap, NOW),
            Spend::Hold {
                why: Hold::HourlyCap,
                ..
            }
        ));
        // A spent limit holds it like everyone else.
        assert!(matches!(
            decide(c, budget(0), Some(NOW + 60), 0, NOW),
            Spend::Hold {
                why: Hold::LimitSpent,
                ..
            }
        ));
        // Every floor together is a small part of the smallest budget, and
        // no floor is also a plain sweep.
        let all: u64 = caller::FLOOR.iter().map(|(_, c)| c).sum();
        assert!(all <= SMALLEST_LIMIT / 50, "{all}");
        assert!(caller::FLOOR
            .iter()
            .all(|(f, _)| !caller::BACKGROUND.iter().any(|(b, _)| b == f)));
    }

    #[test]
    fn a_spent_limit_sends_nothing_for_anyone_until_the_reset() {
        for c in [
            caller::RUN,
            caller::CI,
            caller::FIX_ROUND,
            caller::SWEEP_SECURITY,
        ] {
            assert_eq!(
                decide(c, budget(0), Some(NOW + 731), 0, NOW),
                Spend::Hold {
                    why: Hold::LimitSpent,
                    wait_secs: 731
                },
                "{c}"
            );
            // Past the reset it is over.
            assert_eq!(decide(c, None, Some(NOW - 1), 0, NOW), Spend::Go, "{c}");
        }
    }

    #[test]
    fn a_conditional_read_goes_past_a_sweeps_cap_but_never_into_the_runs_share() {
        let c = caller::SWEEP_REVIEW;
        let cap = hourly_cap(c).unwrap();
        let grace = cap + cap * CONDITIONAL_GRACE_PCT / 100;
        // At the cap an unconditional read is held, a conditional one goes.
        assert!(matches!(
            decide_read(c, budget(4_500), None, cap, NOW, false),
            Spend::Hold {
                why: Hold::HourlyCap,
                ..
            }
        ));
        assert_eq!(
            decide_read(c, budget(4_500), None, cap, NOW, true),
            Spend::Go
        );
        assert_eq!(
            decide_read(c, budget(4_500), None, grace - 1, NOW, true),
            Spend::Go
        );
        // Past the grace, reads that kept changing are held too.
        assert!(matches!(
            decide_read(c, budget(4_500), None, grace, NOW, true),
            Spend::Hold {
                why: Hold::HourlyCap,
                ..
            }
        ));
        // The runs' share and a spent limit hold a conditional read.
        assert!(matches!(
            decide_read(c, budget(2_500), None, 0, NOW, true),
            Spend::Hold {
                why: Hold::ReservedForRuns,
                ..
            }
        ));
        assert!(matches!(
            decide_read(c, budget(0), Some(NOW + 60), 0, NOW, true),
            Spend::Hold {
                why: Hold::LimitSpent,
                ..
            }
        ));
        // A sweep's own cap is pacing, not a rate limit worth an alarm.
        assert!(!Hold::HourlyCap.alarms());
        assert!(Hold::LimitSpent.alarms());
        assert!(Hold::ReservedForRuns.alarms());
        assert!(Hold::ReservedForPeople.alarms());
    }

    #[test]
    fn a_skip_is_one_plain_line() {
        let line = skip_line(caller::SWEEP_PR_WATCH, Hold::ReservedForRuns, 1_790);
        assert_eq!(
            line,
            "sweep:pr_watch skipped this cycle for the installation: what is left of GitHub's \
             hourly budget is kept for runs; it looks again in about 30 min"
        );
    }

    #[test]
    fn counts_are_kept_by_installation_and_hour() {
        assert_eq!(partition(7), "GITHUB#7");
        // 2026-11-06 21:05:00 UTC.
        assert_eq!(counts_key(1_793_999_100), "HOUR#2026-11-06T21");
        assert_eq!(count_attr(caller::SWEEP_PR_WATCH), "req_sweep_pr_watch");
        assert_eq!(count_attr(caller::RUN), "req_run");
    }
}
