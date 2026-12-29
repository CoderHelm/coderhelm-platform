//! The fix loop on CoderHelm's own review findings, tracked finding by
//! finding.
//!
//! A run's own review asked for changes on its pull request. Two fix rounds
//! ran; the second one, at the cap of two, "made no progress", and the loop
//! deferred what was open and finished. The rounds had not failed on the
//! code: their edits to the files the fix needed were refused (outside the
//! round's files), their checks were skipped for lack of time, and an edit
//! failed on its own tool input. A blocked round was counted like a round
//! where the model could not solve the finding, the count was per round
//! rather than per finding, and the cap ended the loop before the ladder of
//! approaches was ever climbed. The finding left behind was a one-line
//! config omission, named with its file and line.
//!
//! Here every finding has its own [`Track`], and the loop converges: a
//! round is worth its cost only while it changes what the review finds. A
//! run once took review fix round after round for hours on findings that
//! came back word for word, its pull request already open and green, each
//! fresh step reading the whole context again.
//!
//! - a finding that comes back unchanged after an honest round
//!   ([`MAX_STALLED`]: one) is [`Settled::KeptOpen`]: listed on the pull
//!   request for its reviewer with what the round did, and no round runs on
//!   it again;
//! - once the run's spend reaches its review budget
//!   ([`round_budget_usd`]: a few times what the team's runs usually cost,
//!   never under a floor), every finding still open is kept open the same
//!   way, with a plain note that says so ([`Ledger::stop_at_budget`]);
//!
//! - a round that a tool or a guard blocked ([`Blocker`]) is not a stall:
//!   the next round on that finding removes the block (no file boundary for
//!   a refused edit, a fresh invocation with its full time when checks were
//!   skipped for time, the tool's exact input shape), up to [`MAX_BLOCKED`];
//! - a round where the model tried and the finding is still open is a
//!   stall, and the next one climbs the ladder for that finding alone: one
//!   finding only, a fresh context with small edits, a re-split, the
//!   strongest model, up to [`MAX_STALLED`];
//! - a finding the ticket, its comments or the plan rule out is settled by
//!   the ticket ([`Settled::ByTicket`]) when the round quotes the words and
//!   they are found there: it is dropped, never deferred;
//! - a finding is deferred only with a reason from the person gate
//!   (`common::person_gate`: a credential, a permission only a person grants,
//!   an irreversible choice nothing settles, work someone else holds, an
//!   approval the team requires, an action outside every system CoderHelm
//!   reaches), claimed by two honest rounds or by the round that exhausted
//!   every approach;
//! - a finding that survives every approach without such a reason is
//!   [`Plan::Unfixed`]: CoderHelm's own limit, never a person's to-do. The
//!   pull request is marked ready with it listed as a deferred note.
//!
//! A round that met CoderHelm's own environment ([`Blocker::Tooling`]: the
//! sandbox's network allowlist refused a site, a browser couldn't be
//! installed) is a block, never a person's step: a round that says only a
//! person can add hosts to CoderHelm's allowlist is read as that block. The
//! next round runs on the widened environment and, if the sandbox still
//! can't, changes approach (the repository's CI on its own branch, or the
//! evidence that can be had); after [`MAX_TOOLING`] such rounds the finding
//! is CoderHelm's note and its review no longer holds on it
//! (`review_discipline::unobtainable`).
//!
//! A round cut short by its step's time ([`Blocker::NoTime`]) is neither a
//! stall nor a block: the check it started is owed, and the next round
//! starts in a fresh step with its full time and runs that check first
//! ([`Track::cut_short`], up to [`MAX_CUT_SHORT`]). A security run once
//! answered a proof-only finding with every check passing on the head but
//! one runtime check the sandbox ran out of time for, and the finding was
//! handed to a person as "still open".

use serde::{Deserialize, Serialize};

use super::supervisor::Rung;

/// Run-record field holding the ledger, as JSON.
pub const FIELD: &str = "own_review_ledger";

/// Rounds on one finding where the model tried and it stayed open: one. A
/// finding the review raises again unchanged after an honest round is kept
/// open for the reviewer ([`Settled::KeptOpen`]); another round on the same
/// finding set only re-reads the same context at full price.
pub const MAX_STALLED: u32 = 1;
/// Rounds on one finding that a tool or a guard blocked: the first, and
/// the one after it that removes the block.
pub const MAX_BLOCKED: u32 = 2;
/// Rounds on one finding that CoderHelm's own environment blocked (its
/// sandbox's network allowlist, a browser it couldn't install): the first,
/// and one more on the widened environment or another way.
pub const MAX_TOOLING: u32 = 2;
/// Rounds on one finding cut short by their step's time, each followed by a
/// round in a fresh step with its full time. Only a safety bound: a check
/// cut short is resumed, and a round that keeps being cut short points at
/// something else, which the pull request then lists as a note.
pub const MAX_CUT_SHORT: u32 = 2;
/// The most fix rounds a run takes on its own findings in all: every
/// finding's bound, for the record's claim.
pub const MAX_ROUNDS: u32 = 6;
/// The review budget's floor, in dollars of the run's whole spend.
pub const ROUND_BUDGET_FLOOR_USD: f64 = 15.0;
/// The review budget, in multiples of what the team's runs usually cost.
pub const ROUND_BUDGET_TIMES_USUAL: f64 = 4.0;

/// The run's spend past which no more fix rounds run on its own review's
/// findings: [`ROUND_BUDGET_TIMES_USUAL`] times what the team's runs
/// usually cost (`usual_usd`, from the earned budget's records of settled
/// work), never under [`ROUND_BUDGET_FLOOR_USD`], and never over the run's
/// ceiling (`ceiling_usd`).
pub fn round_budget_usd(usual_usd: Option<f64>, ceiling_usd: f64) -> f64 {
    let usual = usual_usd
        .filter(|u| u.is_finite() && *u > 0.0)
        .unwrap_or(0.0);
    (usual * ROUND_BUDGET_TIMES_USUAL)
        .max(ROUND_BUDGET_FLOOR_USD)
        .min(ceiling_usd)
}
/// Times the completion guard sends a finished run back to its checks
/// because its own review still asks for changes on the head.
pub const MAX_CONTINUES: u32 = 2;

/// The person gate's reason for `code` (`common::person_gate::Reason`):
/// the only reasons a finding is deferred for, in the words a person reads.
fn person_label(code: &str) -> Option<&'static str> {
    common::person_gate::REASONS
        .iter()
        .find(|r| r.code() == code.trim())
        .map(|r| r.label())
}

/// What blocked a round, read from the round itself: not the model failing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Blocker {
    /// An edit was refused as outside the round's files.
    Scope,
    /// An edit was refused for another reason.
    Refused,
    /// A check was cut short, or the round stopped, by its step's time:
    /// never a block, the check is owed to a fresh step.
    NoTime,
    /// A tool call failed on its own input (an `edits` sent as a string).
    ToolInput,
    /// CoderHelm's own environment couldn't run what the finding needs: the
    /// sandbox's network allowlist refused a site, or a browser couldn't be
    /// installed. CoderHelm's setup, never a person's.
    Tooling,
}

impl Blocker {
    pub fn words(self) -> &'static str {
        match self {
            Blocker::Scope => "an edit the fix needed was refused as outside the round's files",
            Blocker::Refused => "an edit the fix needed was refused",
            Blocker::NoTime => {
                "a check it started was cut short by its step's time, before it finished"
            }
            Blocker::ToolInput => "an edit failed on the tool's input shape",
            Blocker::Tooling => {
                "CoderHelm's sandbox couldn't run what the finding needs (its network allowlist \
                 refused a site, or a browser couldn't be installed)"
            }
        }
    }
}

/// The blockers a round met: its refused edits (`write_guard`) and the
/// markers its tool results carry in the log.
pub fn blockers_of(
    refused: &[super::write_guard::Refusal],
    log: &[serde_json::Value],
) -> Vec<Blocker> {
    let mut out = Vec::new();
    let mut add = |b: Blocker| {
        if !out.contains(&b) {
            out.push(b);
        }
    };
    for r in refused {
        if r.why.contains("outside the round") {
            add(Blocker::Scope);
        } else {
            add(Blocker::Refused);
        }
    }
    for v in log {
        let text = v.to_string();
        if text.contains("outside the round's files") {
            add(Blocker::Scope);
        }
        if text.contains("not run: not enough time left")
            || text.contains("not run yet: owed to the next step")
        {
            add(Blocker::NoTime);
        }
        if text.contains("edit_file not applied") {
            add(Blocker::ToolInput);
        }
    }
    use common::stop_rules::tooling;
    if tooling::tool_outputs(log).iter().any(|o| {
        !tooling::blocked_hosts(o).is_empty() || tooling::runner_never_started(o).is_some()
    }) {
        add(Blocker::Tooling);
    }
    out
}

/// How a finding was settled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Settled {
    /// The next review no longer raised it.
    Fixed,
    /// The ticket, a comment on it or the plan rules it out, in these words.
    ByTicket { quote: String },
    /// A person-gate reason: only a person can do it.
    Deferred { reason: String, what: String },
    /// CoderHelm's own rounds left it open after every approach they have
    /// (`why`): listed on the pull request as CoderHelm's note, and the pull
    /// request goes ready for review. Never a person's to-do, and never
    /// approved over: CoderHelm's verdict on the head stays as it is, so
    /// nothing merges on it.
    Noted { why: String },
    /// Its round changed nothing the review could see (it came back
    /// unchanged), or the run reached its review budget (`why`): listed on
    /// the pull request for its reviewer, and no round runs on it again.
    KeptOpen { why: String },
}

/// One finding of the run's own review and every round taken on it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Track {
    /// The finding as the review last listed it.
    pub item: String,
    /// Rounds taken on it.
    #[serde(default)]
    pub attempts: u32,
    /// Honest rounds after which it stayed open.
    #[serde(default)]
    pub stalled: u32,
    /// Rounds a tool or a guard blocked.
    #[serde(default)]
    pub blocked: u32,
    /// Rounds cut short by their step's time ([`Blocker::NoTime`]): neither
    /// a stall nor a block, the next round resumes in a fresh step.
    #[serde(default)]
    pub cut_short: u32,
    /// Rounds CoderHelm's own environment blocked ([`Blocker::Tooling`]).
    #[serde(default)]
    pub tooling: u32,
    /// What blocked the last round on it (empty when nothing did).
    #[serde(default)]
    pub last_blocked: Vec<Blocker>,
    /// Rounds that said only a person can do it, with the gate's reason.
    #[serde(default)]
    pub person_claims: u32,
    #[serde(default)]
    pub person_reason: String,
    #[serde(default)]
    pub person_what: String,
    #[serde(default)]
    pub settled: Option<Settled>,
}

/// The round in flight: which findings it took and what it met.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRound {
    pub taken: Vec<String>,
    #[serde(default)]
    pub blocked: Vec<Blocker>,
    /// The round's own account (its closing notes).
    #[serde(default)]
    pub account: String,
    /// The round ended: what it met is recorded.
    #[serde(default)]
    pub ended: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ledger {
    #[serde(default)]
    pub findings: Vec<Track>,
    #[serde(default)]
    pub last: Option<LastRound>,
    /// Times the completion guard sent the run back ([`MAX_CONTINUES`]).
    #[serde(default)]
    pub continues: u32,
}

/// What the loop does next.
#[derive(Debug, Clone, PartialEq)]
pub enum Plan {
    /// Nothing the review raised is open.
    Ready,
    /// Another round, on `focus`.
    Round {
        focus: Vec<String>,
        approach: Approach,
        /// No file boundary: the last round's edit was refused.
        unscoped: bool,
        /// Start in a fresh invocation with its full time.
        fresh: bool,
    },
    /// Everything left is settled with a reason: the deferred ones (item,
    /// the gate's words and what the person does) and those the ticket
    /// rules out (item, the ticket's words). The review judges the head
    /// again with them settled.
    Settle {
        deferred: Vec<(String, String)>,
        by_ticket: Vec<(String, String)>,
        /// CoderHelm's notes: item, and what its rounds left ([`Settled::Noted`]).
        noted: Vec<(String, String)>,
        /// Kept open for the reviewer: item, and why ([`Settled::KeptOpen`]).
        kept: Vec<(String, String)>,
    },
    /// Findings that survived every approach without a person-gate reason:
    /// the run is not finished and says so.
    Unfixed { why: String },
}

/// The approach a round takes.
#[derive(Debug, Clone, PartialEq)]
pub enum Approach {
    /// Every open finding, as before: nothing stalled.
    All,
    /// The last round was blocked: these blocks are removed.
    Unblock(Vec<Blocker>),
    /// The finding stalled: the ladder's next approach for it alone.
    Ladder(Rung),
}

/// The words of a finding line without where it is: `Title (`path:line`)`.
fn split_line(line: &str) -> (String, String) {
    match line.rsplit_once("(`") {
        Some((title, at)) => {
            let at = at.trim_end().trim_end_matches(')').trim_end_matches('`');
            let path = at.split(':').next().unwrap_or(at).trim().to_string();
            (title.trim().to_string(), path)
        }
        None => (line.trim().to_string(), String::new()),
    }
}

fn words(text: &str) -> Vec<String> {
    let mut out: Vec<String> = text
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric() && c != '-' && c != '_' && c != '.')
        .map(|w| w.trim_matches('.').to_string())
        .filter(|w| w.len() >= 4)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The style-level findings the review's own checks raise
/// (`minimal_change`): the same finding wherever the code moved, and a
/// note, not a block, after [`MAX_STYLE_ATTEMPTS`] rounds on it.
pub const STYLE_TITLES: &[&str] = &[
    "A parallel structure next to an existing one",
    "Near-identical helpers added together",
];

/// Rounds on one style-level finding before it is CoderHelm's note: each
/// round moved the duplicate somewhere the next review found it again (one
/// run took four rounds and $39 on "a parallel structure").
pub const MAX_STYLE_ATTEMPTS: u32 = 2;

/// Whether a finding line is one of the style-level findings.
pub fn is_style(line: &str) -> bool {
    let (title, _) = split_line(line);
    STYLE_TITLES
        .iter()
        .any(|t| norm(&title).starts_with(&norm(t)))
}

/// Whether two finding lines are the same finding: the same file and most
/// of the significant words. A later review words a finding differently and
/// its line moves with the code; it is still the same finding. A
/// style-level finding is the same finding in any file: a fix round that
/// moved the duplicate elsewhere didn't settle it.
pub fn same_finding(a: &str, b: &str) -> bool {
    let (ta, pa) = split_line(a);
    let (tb, pb) = split_line(b);
    if is_style(a) && is_style(b) {
        return norm(&ta) == norm(&tb);
    }
    if pa != pb {
        return false;
    }
    let (wa, wb) = (words(&ta), words(&tb));
    let small = wa.len().min(wb.len());
    if small == 0 {
        return ta.eq_ignore_ascii_case(&tb);
    }
    let shared = wa.iter().filter(|w| wb.contains(w)).count();
    shared * 2 >= small
}

fn norm(text: &str) -> String {
    text.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// A round's structured lines, after `marker`: `<finding> :: <rest>`.
fn marked<'a>(account: &'a str, marker: &str) -> Vec<(&'a str, Vec<&'a str>)> {
    account
        .lines()
        .filter_map(|l| {
            let l = l.trim().trim_start_matches(['-', '*', ' ']);
            let rest = l.strip_prefix(marker)?.trim();
            let mut parts = rest.split("::").map(str::trim);
            let finding = parts.next()?;
            Some((finding, parts.collect()))
        })
        .collect()
}

pub const TICKET_CONFLICT: &str = "TICKET CONFLICT:";
pub const NEEDS_A_PERSON: &str = "NEEDS A PERSON:";

/// What a fix round is told about the ticket and about what it can't do:
/// a finding the ticket rules out is never coded around, and only a person
/// gate reason makes a finding a person's.
pub fn round_rules(ticket: &str) -> String {
    let codes: Vec<&str> = common::person_gate::REASONS
        .iter()
        .map(|r| r.code())
        .collect();
    let ticket = ticket.trim();
    let ticket = if ticket.is_empty() {
        String::new()
    } else {
        format!(
            "\n\n## The ticket, its comments and the plan\nThe review must not ask for what \
             these rule out; the newest comment wins over the ticket's first words.\n\n{}",
            common::truncate_str(ticket, 12_000)
        )
    };
    format!(
        "\n\n## When a finding can't be fixed in the code\nFix every finding in the code when \
         you can; a tool error or a refused edit is a reason to try the edit another way, \
         never a reason to stop.\n- A finding that asks for something the ticket, a comment on \
         it or the plan rules out: don't change the code for it. Write one line `{TICKET_CONFLICT} \
         <the finding as listed> :: <the exact words from the ticket, a comment or the plan>`.\n- \
         A finding only a person can settle: write one line `{NEEDS_A_PERSON} <the finding as \
         listed> :: <one of: {}> :: <exactly what the person does>`. Nothing else makes a \
         finding a person's.\n- CoderHelm's own sandbox is never a person's: when its network \
         allowlist refuses a site, a browser won't install or a tool is missing, say so in one \
         line with the exact error, then get the proof another way (the repository's CI on this \
         branch, read with `github_history`; a page check with `check_url`) and write what is \
         proven and what is not. A repeat run is never a person's either: CoderHelm runs it in \
         the sandbox against the preview, staging or the app started from the repository's own \
         script, and else on CI by starting the end-to-end workflow as many times as the count \
         needs. Proving the fix is the ticket's work, never a CI change outside it.{ticket}",
        codes.join(", ")
    )
}

impl Ledger {
    pub fn of_json(json: &str) -> Ledger {
        serde_json::from_str(json).unwrap_or_default()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    fn find_mut(&mut self, item: &str) -> Option<&mut Track> {
        self.findings
            .iter_mut()
            .find(|t| same_finding(&t.item, item))
    }

    /// The round about to run takes `focus`.
    pub fn start_round(&mut self, focus: &[String]) {
        self.last = Some(LastRound {
            taken: focus.to_vec(),
            ..Default::default()
        });
    }

    /// The round's change was refused because it undoes an earlier review
    /// fix (`round_agree::UNDO_MARK`): two reviews asked for opposite
    /// changes. The findings it took are kept open for the people on the
    /// pull request ([`Settled::KeptOpen`]), never another round that flips
    /// the code back. Returns how many were.
    pub fn keep_undoing_open(&mut self) -> usize {
        let taken: Vec<String> = self
            .last
            .as_ref()
            .map(|l| l.taken.clone())
            .unwrap_or_default();
        let mut n = 0;
        for t in self
            .findings
            .iter_mut()
            .filter(|t| t.settled.is_none())
            .filter(|t| taken.iter().any(|x| same_finding(x, &t.item)))
        {
            t.settled = Some(Settled::KeptOpen {
                why: UNDO_WHY.to_string(),
            });
            n += 1;
        }
        n
    }

    /// The round ended: what it met and its own account.
    pub fn end_round(&mut self, blocked: Vec<Blocker>, account: &str) {
        let last = self.last.get_or_insert_with(LastRound::default);
        last.blocked = blocked;
        last.account = common::truncate_str(account, 6_000).to_string();
        last.ended = true;
    }

    /// A review listed `open` after the last round: what it fixed, what
    /// blocked it, what the ticket rules out, and what only a person can do.
    /// `ticket` is the ticket, its comments and the plan, to check quotes in.
    pub fn observe(&mut self, open: &[String], ticket: &str) {
        let last = self.last.take();
        for t in self.findings.iter_mut().filter(|t| t.settled.is_none()) {
            if !open.iter().any(|o| same_finding(&t.item, o)) {
                t.settled = Some(Settled::Fixed);
            }
        }
        let ticket_n = norm(ticket);
        for item in open {
            if self.find_mut(item).is_none() {
                self.findings.push(Track {
                    item: item.clone(),
                    ..Default::default()
                });
            }
            let t = self.find_mut(item).expect("tracked above");
            t.item = item.clone();
            if matches!(t.settled, Some(Settled::Fixed)) {
                // Raised again after it was fixed: open again.
                t.settled = None;
            }
            let Some(l) = last.as_ref().filter(|l| l.ended) else {
                continue;
            };
            if !l.taken.iter().any(|x| same_finding(x, item)) {
                continue;
            }
            t.attempts += 1;
            let mut blocked = l.blocked.clone();
            let says =
                |finding: &str| same_finding(finding, item) || norm(item).contains(&norm(finding));
            let quote = marked(&l.account, TICKET_CONFLICT)
                .into_iter()
                .filter(|(f, _)| says(f))
                .filter_map(|(_, rest)| {
                    rest.first()
                        .map(|q| q.trim_matches(['"', '`', '\'']).to_string())
                })
                .find(|q| {
                    let q = norm(q);
                    q.len() >= 12 && ticket_n.contains(&q)
                });
            if let Some(quote) = quote {
                t.settled = Some(Settled::ByTicket { quote });
                continue;
            }
            if let Some((code, what)) = marked(&l.account, NEEDS_A_PERSON)
                .into_iter()
                .filter(|(f, _)| says(f))
                .find_map(|(_, rest)| {
                    let code = rest.first()?.to_string();
                    person_label(&code)?;
                    Some((code, rest.get(1).map(|w| w.to_string()).unwrap_or_default()))
                })
            {
                // The one parser for a written hand-off (`person_only`):
                // "add the hosts to CoderHelm's sandbox allowlist", "run it
                // 20 times yourself", "a CI change outside this ticket" make
                // no hand-off.
                if common::person_only::parse(&code, &what).is_err() {
                    // CoderHelm's own setup, a block the next round removes.
                    if !blocked.contains(&Blocker::Tooling) {
                        blocked.push(Blocker::Tooling);
                    }
                } else {
                    t.person_claims += 1;
                    t.person_reason = code;
                    t.person_what = what;
                }
            }
            if blocked.contains(&Blocker::Tooling) {
                t.tooling += 1;
            }
            match round_ending(&blocked) {
                RoundEnding::Honest => {
                    t.stalled += 1;
                    t.last_blocked.clear();
                }
                RoundEnding::CutShort => {
                    t.cut_short += 1;
                    t.last_blocked = vec![Blocker::NoTime];
                }
                RoundEnding::Blocked => {
                    t.blocked += 1;
                    t.last_blocked = blocked.clone();
                }
            }
            // A style-level finding the rounds addressed and the review
            // raised again: a note, not a block.
            if is_style(item)
                && (t.attempts >= MAX_STYLE_ATTEMPTS || t.stalled >= MAX_STALLED)
                && t.settled.is_none()
            {
                t.settled = Some(Settled::Noted {
                    why: format!(
                        "a style-level finding CoderHelm's rounds addressed {} times; each time                          the review found it again where the code moved, so it is a note for                          the reviewer, not a blocker",
                        t.attempts
                    ),
                });
                continue;
            }
            // Two honest rounds that said the same person-gate reason.
            if t.person_claims >= 2 && t.last_blocked.is_empty() {
                t.settled = Some(Settled::Deferred {
                    reason: t.person_reason.clone(),
                    what: t.person_what.clone(),
                });
                continue;
            }
            // Back unchanged after an honest round, or after its rounds ran
            // out of time: kept open for the reviewer, never another round
            // on the same finding set. (A round CoderHelm's own tools or
            // sandbox blocked is retried once with the block removed, then
            // is CoderHelm's own limit, as before.)
            if t.settled.is_none()
                && t.person_reason.is_empty()
                && (t.stalled >= MAX_STALLED || t.cut_short >= MAX_CUT_SHORT)
            {
                t.settled = Some(Settled::KeptOpen { why: kept_why(t) });
            }
        }
    }

    /// The run's spend reached its review budget: every finding still open
    /// on `open` is kept open for the reviewer with `why`, and no round runs.
    /// Returns whether any was.
    pub fn stop_at_budget(&mut self, open: &[String], why: &str) -> bool {
        let mut any = false;
        for t in self
            .findings
            .iter_mut()
            .filter(|t| t.settled.is_none())
            .filter(|t| open.iter().any(|o| same_finding(&t.item, o)))
        {
            t.settled = Some(Settled::KeptOpen {
                why: why.to_string(),
            });
            any = true;
        }
        any
    }

    fn exhausted(t: &Track) -> bool {
        t.stalled >= MAX_STALLED
            || t.blocked >= MAX_BLOCKED
            || t.cut_short >= MAX_CUT_SHORT
            || t.tooling >= MAX_TOOLING
    }

    /// A round ended and no review has read it yet: its account (proof it
    /// gave, a check it ran) is what the next review of the head judges.
    /// A round that pushed nothing leaves the head where it was, so only a
    /// review of that same head can read it.
    pub fn round_unread(&self) -> bool {
        self.last.as_ref().is_some_and(|l| l.ended)
    }

    /// What follows for the findings `open` now, by each one's own record.
    pub fn decide(&self, open: &[String], spent_usd: f64, cap_usd: f64) -> Plan {
        let tracks: Vec<&Track> = open
            .iter()
            .filter_map(|o| self.findings.iter().find(|t| same_finding(&t.item, o)))
            .collect();
        let live: Vec<&Track> = tracks
            .iter()
            .copied()
            .filter(|t| t.settled.is_none())
            .collect();
        if open.is_empty() {
            return Plan::Ready;
        }
        // Every finding left with its reason: settled, or exhausted with a
        // person-gate reason claimed.
        let settle = || {
            let mut deferred = Vec::new();
            let mut by_ticket = Vec::new();
            let mut noted = Vec::new();
            let mut kept = Vec::new();
            for t in tracks.iter().copied() {
                match &t.settled {
                    Some(Settled::Noted { why }) => noted.push((t.item.clone(), why.clone())),
                    Some(Settled::KeptOpen { why }) => kept.push((t.item.clone(), why.clone())),
                    Some(Settled::ByTicket { quote }) => {
                        by_ticket.push((t.item.clone(), quote.clone()))
                    }
                    Some(Settled::Deferred { reason, what }) => {
                        deferred.push((t.item.clone(), deferred_words(reason, what)))
                    }
                    None if !t.person_reason.is_empty() => deferred.push((
                        t.item.clone(),
                        deferred_words(&t.person_reason, &t.person_what),
                    )),
                    _ => {}
                }
            }
            Plan::Settle {
                deferred,
                by_ticket,
                noted,
                kept,
            }
        };
        if live.is_empty() {
            return settle();
        }
        if super::supervisor::near_spend_cap(spent_usd, cap_usd) {
            return Plan::Unfixed {
                why: format!(
                    "the run reached its spend ceiling with {} still open: {}",
                    count(live.len()),
                    names(&live)
                ),
            };
        }
        let Some(target) = live.iter().copied().find(|t| !Self::exhausted(t)) else {
            // Every approach was taken on every finding left.
            let (gated, not): (Vec<&Track>, Vec<&Track>) = live
                .iter()
                .copied()
                .partition(|t| !t.person_reason.is_empty());
            if !not.is_empty() {
                return Plan::Unfixed {
                    why: format!(
                        "CoderHelm's review still asks for changes after every approach on {} \
                         ({}): {}",
                        count(not.len()),
                        not.iter()
                            .map(|t| format!(
                                "{} rounds, {} blocked by tools or guards, {} cut short by time",
                                t.attempts, t.blocked, t.cut_short
                            ))
                            .collect::<Vec<_>>()
                            .join("; "),
                        names(&not)
                    ),
                };
            }
            debug_assert!(!gated.is_empty());
            return settle();
        };
        let items = |ts: &[&Track]| ts.iter().map(|t| t.item.clone()).collect::<Vec<_>>();
        if !target.last_blocked.is_empty() {
            let b = target.last_blocked.clone();
            return Plan::Round {
                focus: items(&[target]),
                unscoped: b
                    .iter()
                    .any(|x| matches!(x, Blocker::Scope | Blocker::Refused)),
                fresh: b.contains(&Blocker::NoTime),
                approach: Approach::Unblock(b),
            };
        }
        if live.iter().all(|t| t.stalled == 0) {
            let fresh: Vec<&Track> = live
                .iter()
                .copied()
                .filter(|t| !Self::exhausted(t))
                .collect();
            return Plan::Round {
                focus: items(&fresh),
                approach: Approach::All,
                unscoped: false,
                fresh: false,
            };
        }
        let rung = match target.stalled {
            0 => Rung::Continue,
            1 => Rung::Narrow,
            2 => Rung::SwitchTools,
            3 => Rung::Resplit,
            _ => Rung::Escalate,
        };
        Plan::Round {
            focus: items(&[target]),
            approach: Approach::Ladder(rung),
            unscoped: false,
            fresh: false,
        }
    }

    /// Records `items` as CoderHelm's notes ([`Settled::Noted`]): its own
    /// rounds left them open for `why`. The pull request lists them and goes
    /// ready; the review no longer holds the draft on them.
    #[cfg(test)]
    pub fn note(&mut self, items: &[String], why: &str) {
        for item in items {
            if self.find_mut(item).is_none() {
                self.findings.push(Track {
                    item: item.clone(),
                    ..Default::default()
                });
            }
            let t = self.find_mut(item).expect("tracked above");
            if !matches!(
                t.settled,
                Some(Settled::ByTicket { .. } | Settled::Deferred { .. })
            ) {
                t.settled = Some(Settled::Noted {
                    why: why.to_string(),
                });
            }
        }
    }

    /// The findings whose proof CoderHelm's own environment kept it from
    /// running (a round met [`Blocker::Tooling`]) and that ask for a repeat
    /// run: their proof is owed, along every route
    /// (`common::e2e::proof_routes`), never a person's.
    pub fn owed_proofs(&self) -> Vec<String> {
        self.findings
            .iter()
            .filter(|t| matches!(t.settled, None | Some(Settled::Noted { .. })))
            .filter(|t| t.tooling > 0 || t.last_blocked.contains(&Blocker::Tooling))
            .filter(|t| common::e2e::proof_routes::asks_repeat(&t.item))
            .map(|t| t.item.clone())
            .collect()
    }

    /// The owed proof of `items` gave its result (`account`): it is the
    /// round the next review of the head reads, and the findings are open
    /// again for that review to settle on the result.
    pub fn proof_given(&mut self, items: &[String], account: &str) {
        for t in self
            .findings
            .iter_mut()
            .filter(|t| items.iter().any(|i| same_finding(&t.item, i)))
        {
            t.tooling = 0;
            t.last_blocked.retain(|b| *b != Blocker::Tooling);
            if matches!(t.settled, Some(Settled::Noted { .. })) {
                t.settled = None;
            }
        }
        self.last = Some(LastRound {
            taken: items.to_vec(),
            blocked: Vec::new(),
            account: common::truncate_str(account, 6_000).to_string(),
            ended: true,
        });
    }

    /// Whether every finding still open on `open` is settled with a reason
    /// (a person-gate reason, or the ticket), so the review's verdict on the
    /// head must not hold on it.
    pub fn settled_item(&self, line: &str) -> Option<&Settled> {
        self.findings
            .iter()
            .find(|t| same_finding(&t.item, line))
            .and_then(|t| match &t.settled {
                Some(Settled::Fixed) | None => None,
                Some(s) => Some(s),
            })
    }
}

/// How a round ended, from what it met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoundEnding {
    /// Nothing blocked it: the model tried.
    Honest,
    /// Only its step's time cut it short: the check is owed, not blocked.
    CutShort,
    /// A tool or a guard blocked it.
    Blocked,
}

fn round_ending(blocked: &[Blocker]) -> RoundEnding {
    if blocked.is_empty() {
        RoundEnding::Honest
    } else if blocked.iter().all(|b| *b == Blocker::NoTime) {
        RoundEnding::CutShort
    } else {
        RoundEnding::Blocked
    }
}

/// The deferred note for findings CoderHelm's own rounds left open (`why`):
/// listed on the pull request, which is marked ready. Never a person's
/// to-do: it says what CoderHelm did and what is left.
#[cfg(test)]
pub fn note_lines(items: &[String], why: &str) -> Vec<String> {
    items
        .iter()
        .map(|i| format!("{i}: CoderHelm's note, left open after its own rounds ({why})"))
        .collect()
}

fn deferred_words(code: &str, what: &str) -> String {
    let label = person_label(code).unwrap_or("only a person can do it");
    if what.trim().is_empty() {
        label.to_string()
    } else {
        format!("{label}: {}", what.trim())
    }
}

fn count(n: usize) -> String {
    if n == 1 {
        "1 finding".to_string()
    } else {
        format!("{n} findings")
    }
}

fn names(ts: &[&Track]) -> String {
    ts.iter()
        .map(|t| t.item.as_str())
        .collect::<Vec<_>>()
        .join("; ")
}

/// What a round on `approach` is told, after the findings.
pub fn instruction(approach: &Approach, focus: &[String]) -> String {
    let what = format!("CoderHelm's own review findings ({})", focus.join("; "));
    match approach {
        Approach::All => String::new(),
        Approach::Ladder(r) => super::supervisor::round_instruction(*r, &what),
        Approach::Unblock(b) if b.iter().all(|x| *x == Blocker::NoTime) => format!(
            "\n\n## This round's approach\nThe last round on {what} was cut short by its step's \
             time before a check it started finished. That check is owed: this round starts in a \
             fresh step with its full time. Run the check the last round's account names as not \
             confirmed first, as its own `bash` call, then finish what is left. Write a result \
             only from output you have here."
        ),
        Approach::Unblock(b) if b.contains(&Blocker::Tooling) => format!(
            "\n\n## This round's approach\nThe last round on {what} didn't fail on the code: \
             {}. That is CoderHelm's own environment, never a person's step, and the sandbox now \
             reaches the team's own sites and Playwright's browser downloads. Run what the finding \
             asks for again first, as its own `bash` call, and if the staging site or the preview \
             is refused, against the app started in the sandbox from the repository's own dev or \
             start script. If the sandbox still can't, write the exact error, read what the end-to-end workflow \
             already shows on this head with `github_history` and check the pages with \
             `check_url`: \
             CoderHelm runs the proof on CI itself (the end-to-end workflow started or re-run on \
             this head until the repeat count is reached) and the review reads its result. \
             Proving the fix is this ticket's work, never a CI change outside it. Never write a \
             {NEEDS_A_PERSON} line for CoderHelm's sandbox, its allowlist, its tools or a repeat \
             run.",
            b.iter().map(|x| x.words()).collect::<Vec<_>>().join("; ")
        ),
        Approach::Unblock(b) => format!(
            "\n\n## This round's approach\nThe last round on {what} didn't fail on the code: {}. \
             This round removes that: it has no file boundary (edit the file the fix needs, and \
             say why in one line), it starts with its full time, and `edit_file` takes `edits` as \
             a JSON array of {{\"old_text\", \"new_text\"}} objects, never a string. Make the \
             change, save it, and run the checks that cover it.",
            b.iter().map(|x| x.words()).collect::<Vec<_>>().join("; ")
        ),
    }
}

/// The deferred lines for the pull request: each item with its person-gate
/// reason, and each item the ticket rules out with its words.
#[cfg(test)]
pub fn settled_lines(
    deferred: &[(String, String)],
    by_ticket: &[(String, String)],
    noted: &[(String, String)],
) -> Vec<String> {
    deferred
        .iter()
        .map(|(i, why)| format!("{i}: needs a person ({why})"))
        .chain(
            by_ticket
                .iter()
                .map(|(i, q)| format!("{i}: not done, the ticket rules it out (\"{q}\")")),
        )
        .chain(
            noted
                .iter()
                .flat_map(|(i, why)| note_lines(std::slice::from_ref(i), why)),
        )
        .collect()
}

/// What a settle comes to under the rule that only a typed person-only
/// reason defers (`common::person_only::PersonOnly`, from the person gate's
/// code and words). `Ok`: the lines to list, every deferral typed (the ones
/// the ticket rules out are settled, not deferred). `Err`: CoderHelm's own
/// lines: a finding whose words name no reason only a person has, or that
/// CoderHelm's rounds left open (a note). Those are never deferred and never
/// a person's: the run keeps its review open as its own limit and its
/// maintainers are alerted.
pub fn typed_settle(
    ledger: &Ledger,
    deferred: &[(String, String)],
    by_ticket: &[(String, String)],
    noted: &[(String, String)],
    kept: &[(String, String)],
) -> Result<Vec<String>, Vec<String>> {
    let mut lines = Vec::new();
    let mut own = Vec::new();
    for (item, words) in deferred {
        match ledger.person_of(item) {
            Some(Ok(p)) => lines.push(format!("{item}: needs a person ({})", p.line())),
            Some(Err(o)) => own.push(format!("{item}: {}", o.line())),
            None => own.push(format!(
                "{item}: CoderHelm's own to finish, no reason only a person has ({words})"
            )),
        }
    }
    for (item, why) in noted {
        own.push(format!(
            "{item}: CoderHelm's own to finish, left open after its rounds ({why})"
        ));
    }
    if !own.is_empty() {
        return Err(own);
    }
    lines.extend(
        by_ticket
            .iter()
            .map(|(i, q)| format!("{i}: not done, the ticket rules it out (\"{q}\")")),
    );
    lines.extend(kept.iter().map(|(i, why)| kept_line(i, why)));
    Ok(lines)
}

/// Why a finding whose fix would undo an earlier review fix is kept open.
pub const UNDO_WHY: &str = "fixing it would undo an earlier review fix: two reviews asked for \
     opposite changes, so the people on the pull request decide";

/// The pull request's line for a finding kept open ([`Settled::KeptOpen`]).
pub fn kept_line(item: &str, why: &str) -> String {
    format!("{item}: kept open for the reviewer ({why})")
}

/// Why a finding is kept open after its rounds, from its record.
fn kept_why(t: &Track) -> String {
    if t.cut_short >= MAX_CUT_SHORT {
        format!(
            "its {} rounds ran out of time before their checks finished",
            t.attempts
        )
    } else {
        "CoderHelm's fix round on it changed nothing the review could see, so the same round \
         isn't run again"
            .to_string()
    }
}

impl Ledger {
    /// The typed hand-off for `item`'s person-gate reason, when its track
    /// claims one: `Err` when the words name CoderHelm's own limit.
    pub fn person_of(
        &self,
        item: &str,
    ) -> Option<Result<common::person_only::PersonOnly, common::person_only::OwnProblem>> {
        let t = self.findings.iter().find(|t| same_finding(&t.item, item))?;
        let (code, what) = match &t.settled {
            Some(Settled::Deferred { reason, what }) => (reason.as_str(), what.as_str()),
            _ if !t.person_reason.is_empty() => (t.person_reason.as_str(), t.person_what.as_str()),
            _ => return None,
        };
        let what = if what.trim().is_empty() { item } else { what };
        Some(common::person_only::parse(code, what))
    }
}

/// What the completion guard decides for a run about to be marked
/// completed with its pull request, from its own review's latest verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Completion {
    /// Its review approves the head (or has nothing on it to hold).
    Complete,
    /// Its review still asks for changes on the head: the run goes back to
    /// its checks and its review, not to "completed".
    Continue(String),
    /// Never "completed": a deferred finding has no reason only a person
    /// can give, or its review still asks for changes after every approach
    /// CoderHelm has. CoderHelm's own limit, never a person's to-do and
    /// never deferred: the run stops naming what its review still asks for
    /// (`Stop::ReviewOpen`), and its maintainers are alerted.
    Hold(String),
}

/// The completion guard: a run never reaches "completed" while its own
/// review's latest verdict on the pull request's head is "changes
/// requested", nor with a deferred finding that has no person-gate reason.
pub fn completion(verdict: Option<(&str, &str)>, head: &str, ledger: &Ledger) -> Completion {
    let unreasoned: Vec<&Track> = ledger
        .findings
        .iter()
        .filter(|t| matches!(&t.settled, Some(Settled::Deferred { reason, .. }) if person_label(reason).is_none()))
        .collect();
    if !unreasoned.is_empty() {
        return Completion::Hold(format!(
            "deferred without a reason only a person can give: {}",
            names(&unreasoned)
        ));
    }
    let changes = matches!(verdict, Some((v, sha)) if v == "REQUEST_CHANGES" && (sha == head || head.is_empty()));
    if !changes {
        return Completion::Complete;
    }
    let short = head.get(..7).unwrap_or(head);
    // What the review still asks for is only CoderHelm's own notes: never
    // "completed" over it, and never deferred (only a person-only reason
    // defers).
    let noted: Vec<&Track> = ledger
        .findings
        .iter()
        .filter(|t| matches!(t.settled, Some(Settled::Noted { .. })))
        .collect();
    if !noted.is_empty() && ledger.findings.iter().all(|t| t.settled.is_some()) {
        return Completion::Hold(format!(
            "CoderHelm's review still asks for changes on `{short}` on what its own rounds left \
             open: {}",
            names(&noted)
        ));
    }
    // What the review still asks for was kept open for the reviewer (or is
    // otherwise settled): the rounds are over, and the run completes with
    // it listed on the pull request.
    if ledger.findings.iter().all(|t| t.settled.is_some())
        && ledger
            .findings
            .iter()
            .any(|t| matches!(t.settled, Some(Settled::KeptOpen { .. })))
    {
        return Completion::Complete;
    }
    if ledger.continues >= MAX_CONTINUES {
        return Completion::Hold(format!(
            "CoderHelm's review still asks for changes on `{short}` after the run went back to \
             its checks {} times",
            ledger.continues
        ));
    }
    if let Some(t) = ledger
        .findings
        .iter()
        .find(|t| t.settled.is_none() && Ledger::exhausted(t) && t.person_reason.is_empty())
    {
        return Completion::Hold(format!(
            "CoderHelm's review still asks for changes on `{short}` and every approach on this \
             finding was taken: {}",
            t.item
        ));
    }
    Completion::Continue(format!(
        "CoderHelm's review asks for changes on `{short}`: the run goes back to its checks and \
         its review, and fixes what is open before it finishes"
    ))
}

// ── The record ──────────────────────────────────────────────────────────────

use crate::WorkerState;
use aws_sdk_dynamodb::types::AttributeValue;
use std::collections::HashMap;

pub fn of_item(item: &HashMap<String, AttributeValue>) -> Ledger {
    item.get(FIELD)
        .and_then(|v| v.as_s().ok())
        .map(|j| Ledger::of_json(j))
        .unwrap_or_default()
}

pub async fn load(state: &WorkerState, team_id: &str, run_id: &str) -> Ledger {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team_id))
        .key("run_id", super::attr_s(run_id))
        .projection_expression("#l")
        .expression_attribute_names("#l", FIELD)
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .map(|i| of_item(&i))
        .unwrap_or_default()
}

pub async fn save(state: &WorkerState, team_id: &str, run_id: &str, ledger: &Ledger) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::attr_s(team_id))
        .key("run_id", super::attr_s(run_id))
        .update_expression("SET #l = :l")
        .expression_attribute_names("#l", FIELD)
        .expression_attribute_values(":l", super::attr_s(&ledger.to_json()))
        .send()
        .await
    {
        tracing::warn!(run_id, error = %e, "Could not record the own review's findings ledger");
    }
}

/// A review-fix round ended: what blocked it and its account, on the
/// ledger, for the next review to read.
pub async fn record_round_end(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    blocked: Vec<Blocker>,
    account: &str,
) {
    let mut l = load(state, team_id, run_id).await;
    l.end_round(blocked, account);
    save(state, team_id, run_id, &l).await;
    // A hand-off the round wrote about CoderHelm's own limits is its own
    // problem: an internal alert and one run-page line (`person_only`).
    for p in own_problems_in(account) {
        super::own_problems::record(state, team_id, run_id, &p).await;
    }
}

/// The `NEEDS A PERSON` lines of a round's account that name no reason only
/// a person has (`person_only::parse`): CoderHelm's own problems.
pub fn own_problems_in(account: &str) -> Vec<common::person_only::OwnProblem> {
    marked(account, NEEDS_A_PERSON)
        .into_iter()
        .filter_map(|(_, rest)| {
            let code = rest.first().copied().unwrap_or("");
            let what = rest.get(1).copied().unwrap_or(code);
            common::person_only::parse(code, what).err()
        })
        .collect()
}

/// The ticket, the comments people wrote on it, what they asked for after the
/// plan and the plan's cause, from the run's record: what the review and the fix rounds hold findings to.
pub async fn ticket_text(
    state: &WorkerState,
    team_id: &str,
    item: &HashMap<String, AttributeValue>,
) -> String {
    use common::ticket_comments::Store;
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    // First: a reader with little room cuts the end.
    let mut out = common::steer::asked_section(&common::steer::of_item(item));
    if !out.is_empty() {
        out.push_str("\n\n");
    }
    out.push_str(&format!("### Ticket: {}\n{}", s("title"), s("ticket_body")));
    let ticket_id = s("ticket_id");
    if !ticket_id.is_empty() {
        let store = common::ticket_comments::Dynamo {
            client: &state.dynamo,
            table: &state.config.settings_table_name,
        };
        if let Ok(comments) = store.of_ticket(team_id, &ticket_id).await {
            for c in comments.iter().filter(|c| !c.text.trim().is_empty()) {
                out.push_str(&format!(
                    "\n\n### Comment on the ticket by {}\n{}",
                    if c.author.is_empty() {
                        "a person"
                    } else {
                        &c.author
                    },
                    c.text.trim()
                ));
            }
        }
    }
    let plan = s("fix_decision");
    if let Some(cause) = serde_json::from_str::<serde_json::Value>(&plan)
        .ok()
        .and_then(|v| v["cause"].as_str().map(str::to_string))
    {
        out.push_str(&format!("\n\n### The plan\n{cause}"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shape of the finding the run deferred: a one-line config
    /// omission, with its file and line. The second review words it
    /// differently and its line moved.
    const NAV: &str = "Site navbar and footer still render on the gift card page; gift-card-checkout isn't in settings.bareLayout (`apps/shop/src/lib/layout/pages.tsx:48`)";
    const NAV_LATER: &str = "The site navbar and footer still render on the gift card pages because `gift-card-checkout` isn't in settings.bareLayout (`apps/shop/src/lib/layout/pages.tsx:52`)";
    const LINT: &str = "e2e lint fails on the two new files (`e2e/tests/gift-card.spec.ts:40`)";

    fn ended(l: &mut Ledger, focus: &[&str], blocked: Vec<Blocker>, account: &str) {
        l.start_round(&focus.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        l.end_round(blocked, account);
    }

    #[test]
    fn the_same_finding_is_known_across_reviews_that_word_it_differently() {
        assert!(same_finding(NAV, NAV_LATER));
        assert!(!same_finding(NAV, LINT));
        assert!(!same_finding(
            NAV,
            "Site navbar and footer still render (`apps/web/src/other.tsx:3`)"
        ));
    }

    #[test]
    fn a_blocked_round_is_not_a_stall_and_the_next_one_removes_the_block() {
        let mut l = Ledger::default();
        let open = vec![NAV.to_string(), LINT.to_string()];
        l.observe(&open, "");
        assert!(matches!(
            l.decide(&open, 0.0, 200.0),
            Plan::Round {
                approach: Approach::All,
                ..
            }
        ));
        // The round's edits were refused and its checks skipped for time.
        ended(
            &mut l,
            &[NAV, LINT],
            vec![Blocker::Scope, Blocker::NoTime],
            "",
        );
        let open = vec![NAV_LATER.to_string()];
        l.observe(&open, "");
        let t = l
            .findings
            .iter()
            .find(|t| same_finding(&t.item, NAV))
            .unwrap();
        assert_eq!((t.stalled, t.blocked), (0, 1));
        assert_eq!(
            l.findings
                .iter()
                .find(|t| same_finding(&t.item, LINT))
                .unwrap()
                .settled,
            Some(Settled::Fixed)
        );
        match l.decide(&open, 0.0, 200.0) {
            Plan::Round {
                focus,
                approach: Approach::Unblock(b),
                unscoped,
                fresh,
            } => {
                assert_eq!(focus, vec![NAV_LATER.to_string()]);
                assert!(unscoped && fresh, "{b:?}");
                let said = instruction(&Approach::Unblock(b), &focus);
                assert!(said.contains("no file boundary") && said.contains("never a string"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_finding_back_unchanged_after_an_honest_round_is_kept_open_not_looped() {
        let mut l = Ledger::default();
        let open = vec![NAV.to_string()];
        l.observe(&open, "");
        match l.decide(&open, 0.0, 200.0) {
            Plan::Round {
                approach, focus, ..
            } => {
                assert_eq!(approach, Approach::All);
                ended(&mut l, &[focus[0].as_str()], vec![], "Tried.");
            }
            other => panic!("{other:?}"),
        }
        // The review raises it again, unchanged: no second round.
        l.observe(&open, "");
        match l.decide(&open, 0.0, 200.0) {
            Plan::Settle { kept, noted, .. } => {
                assert!(noted.is_empty());
                assert_eq!(kept.len(), 1);
                assert!(kept[0].1.contains("changed nothing"), "{}", kept[0].1);
            }
            other => panic!("{other:?}"),
        }
        // Listed for the reviewer, and the run completes: never a hold
        // that sends it back to another round.
        match typed_settle(&l, &[], &[], &[], &[(NAV.to_string(), "w".to_string())]) {
            Ok(lines) => assert!(lines[0].contains("kept open for the reviewer"), "{lines:?}"),
            Err(own) => panic!("{own:?}"),
        }
        assert_eq!(
            completion(Some(("REQUEST_CHANGES", "abcdef1234")), "abcdef1234", &l),
            Completion::Complete
        );
    }

    #[test]
    fn the_review_budget_is_a_few_usual_runs_with_a_floor() {
        assert_eq!(round_budget_usd(None, 200.0), ROUND_BUDGET_FLOOR_USD);
        assert_eq!(round_budget_usd(Some(2.0), 200.0), ROUND_BUDGET_FLOOR_USD);
        assert_eq!(round_budget_usd(Some(10.0), 200.0), 40.0);
        assert_eq!(round_budget_usd(Some(90.0), 200.0), 200.0);
        assert_eq!(
            round_budget_usd(Some(f64::NAN), 200.0),
            ROUND_BUDGET_FLOOR_USD
        );
        // At the budget every open finding is kept open and no round runs.
        let mut l = Ledger::default();
        let open = vec![NAV.to_string()];
        l.observe(&open, "");
        assert!(l.stop_at_budget(&open, "the run reached its review budget"));
        assert!(!l.stop_at_budget(&open, "again"), "once");
        assert!(matches!(
            l.decide(&open, 20.0, 200.0),
            Plan::Settle { ref kept, .. } if kept.len() == 1
        ));
    }

    #[test]
    fn a_located_one_line_omission_is_fixed_by_the_loop_not_deferred() {
        // Round 1: blocked by the scope guard; round 2: unscoped, it lands
        // and the next review no longer raises it.
        let mut l = Ledger::default();
        let open = vec![NAV.to_string()];
        l.observe(&open, "");
        ended(&mut l, &[NAV], vec![Blocker::Scope], "");
        l.observe(&[NAV_LATER.to_string()], "");
        let Plan::Round {
            unscoped: true,
            focus,
            ..
        } = l.decide(&[NAV_LATER.to_string()], 0.0, 200.0)
        else {
            panic!("an unscoped round on the finding");
        };
        ended(
            &mut l,
            &[focus[0].as_str()],
            vec![],
            "Added it to the list.",
        );
        l.observe(&[], "");
        assert_eq!(l.decide(&[], 0.0, 200.0), Plan::Ready);
        assert_eq!(l.findings[0].settled, Some(Settled::Fixed));
        assert_eq!(
            completion(Some(("APPROVE", "abcdef1234")), "abcdef1234", &l),
            Completion::Complete
        );
    }

    #[test]
    fn a_finding_the_ticket_rules_out_is_settled_by_the_ticket_not_deferred() {
        let ticket = "### Ticket: Gift card pages\nAdd the gift card checkout.\n\n### Comment on the ticket by a person\nKeep the site's own header and footer on these pages. The footer can stay.";
        let mut l = Ledger::default();
        let open = vec![NAV.to_string()];
        l.observe(&open, ticket);
        ended(
            &mut l,
            &[NAV],
            vec![],
            &format!("{TICKET_CONFLICT} {NAV} :: \"Keep the site's own header and footer\""),
        );
        l.observe(&open, ticket);
        match l.decide(&open, 0.0, 200.0) {
            Plan::Settle {
                deferred,
                by_ticket,
                noted,
                ..
            } => {
                assert!(deferred.is_empty());
                assert_eq!(by_ticket.len(), 1);
                let lines = settled_lines(&deferred, &by_ticket, &noted);
                assert!(lines[0].contains("the ticket rules it out"), "{lines:?}");
            }
            other => panic!("{other:?}"),
        }
        assert!(l.settled_item(NAV_LATER).is_some());
        // A quote the ticket doesn't hold settles nothing: it is a stall.
        let mut m = Ledger::default();
        m.observe(&open, ticket);
        ended(
            &mut m,
            &[NAV],
            vec![],
            &format!("{TICKET_CONFLICT} {NAV} :: \"remove the navbar everywhere\""),
        );
        m.observe(&open, ticket);
        assert!(!matches!(
            m.settled_item(NAV),
            Some(Settled::ByTicket { .. })
        ));
        assert_eq!(m.findings[0].stalled, 1);
    }

    #[test]
    fn only_a_person_gate_reason_defers_and_it_must_hold_twice() {
        let mut l = Ledger::default();
        let open = vec![NAV.to_string()];
        l.observe(&open, "");
        let claim =
            format!("{NEEDS_A_PERSON} {NAV} :: grant :: give the app write access to the CMS");
        ended(&mut l, &[NAV], vec![], &claim);
        l.observe(&open, "");
        assert!(l.settled_item(NAV).is_none(), "one claim is not enough");
        ended(&mut l, &[NAV], vec![], &claim);
        l.observe(&open, "");
        match l.decide(&open, 0.0, 200.0) {
            Plan::Settle { deferred, .. } => {
                assert!(deferred[0]
                    .1
                    .contains("a permission only a person can grant"));
            }
            other => panic!("{other:?}"),
        }
        // A made-up reason is no reason.
        let mut m = Ledger::default();
        m.observe(&open, "");
        for _ in 0..2 {
            ended(
                &mut m,
                &[NAV],
                vec![],
                &format!("{NEEDS_A_PERSON} {NAV} :: too hard :: x"),
            );
            m.observe(&open, "");
        }
        assert!(!matches!(
            m.settled_item(NAV),
            Some(Settled::Deferred { .. })
        ));
    }

    #[test]
    fn the_completion_guard_never_completes_on_changes_requested() {
        let l = Ledger::default();
        assert_eq!(completion(None, "h", &l), Completion::Complete);
        assert_eq!(
            completion(Some(("APPROVE", "h")), "h", &l),
            Completion::Complete
        );
        // A verdict of an older head is not this head's.
        assert_eq!(
            completion(Some(("REQUEST_CHANGES", "old")), "h", &l),
            Completion::Complete
        );
        assert!(matches!(
            completion(Some(("REQUEST_CHANGES", "h")), "h", &l),
            Completion::Continue(_)
        ));
        let spent = Ledger {
            continues: MAX_CONTINUES,
            ..Default::default()
        };
        assert!(matches!(
            completion(Some(("REQUEST_CHANGES", "h")), "h", &spent),
            Completion::Hold(_)
        ));
        let bad = Ledger {
            findings: vec![Track {
                item: NAV.into(),
                settled: Some(Settled::Deferred {
                    reason: "no progress".into(),
                    what: String::new(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(matches!(
            completion(Some(("APPROVE", "h")), "h", &bad),
            Completion::Hold(_)
        ));
    }

    #[test]
    fn blockers_are_read_from_the_refusals_and_the_log() {
        let refused = vec![super::super::write_guard::Refusal {
            path: "a.tsx".into(),
            why: "refused: outside the round's files".into(),
        }];
        let log = vec![
            serde_json::json!({"content": "not run: not enough time left"}),
            serde_json::json!({"content": "Error: edit_file not applied: `edits` was a string"}),
        ];
        assert_eq!(
            blockers_of(&refused, &log),
            vec![Blocker::Scope, Blocker::NoTime, Blocker::ToolInput]
        );
        assert!(blockers_of(&[], &[]).is_empty());
    }

    #[test]
    fn the_round_is_told_the_ticket_and_the_only_reasons() {
        let r = round_rules("### Ticket: x\nKeep the footer.");
        assert!(r.contains("Keep the footer."));
        for reason in common::person_gate::REASONS {
            assert!(r.contains(reason.code()));
        }
        assert!(r.contains(TICKET_CONFLICT) && r.contains(NEEDS_A_PERSON));
    }
}
