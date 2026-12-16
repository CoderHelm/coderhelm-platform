//! Whether a ticket is ready for work, and why not.
//!
//! Navigator answers, for every sprint ticket that hasn't started, one of
//! four verdicts: Ready, Needs a plan, Needs a decision, or Too big (split
//! it). Each comes with its reasons in plain words, each reason with the
//! fact behind it and what clears it.
//!
//! Everything here is pure and deterministic: the same facts always give the
//! same verdict, and no model is asked. The facts are what Navigator already
//! reads (the board, the ticket's details, the app map's reach, CoderHelm's
//! runs) plus the plan a person attached or the approach CoderHelm made on
//! request (`ticket_plan`, `ticket_approach`). A model's view counts only
//! where a person already asked for one: a saved approach's open questions
//! and the files it couldn't place are "the planner's own confidence".
//!
//! What wasn't read is never taken as fine: comments that weren't read say
//! nothing either way, and a description that couldn't be read is a reason.
//!
//! The team's definition of ready ([`Rules`]) turns a few signals on or off
//! and sets the size limits; nothing else is configurable.

use serde::{Deserialize, Serialize};

/// A ticket's verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Ready,
    NeedsPlan,
    NeedsDecision,
    TooBig,
}

impl Verdict {
    /// The chip's words.
    pub fn label(self) -> &'static str {
        match self {
            Verdict::Ready => "Ready",
            Verdict::NeedsPlan => "Needs a plan",
            Verdict::NeedsDecision => "Needs a decision",
            Verdict::TooBig => "Too big: split it",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Verdict::Ready => "ready",
            Verdict::NeedsPlan => "needs_plan",
            Verdict::NeedsDecision => "needs_decision",
            Verdict::TooBig => "too_big",
        }
    }
}

/// What clears a reason.
pub mod fix {
    pub const PLAN: &str = "plan";
    pub const DECIDE: &str = "decide";
    pub const SPLIT: &str = "split";
    pub const REPO: &str = "repo";
    pub const DESIGN: &str = "link_design";
    pub const ASSIGN: &str = "assign";
    pub const ESTIMATE: &str = "estimate";
    pub const REPLAN: &str = "replan";
}

/// One reason a ticket isn't ready.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reason {
    /// Stable: tests, filters and other surfaces read it.
    pub code: String,
    pub verdict: Verdict,
    /// Plain words, with the fact behind it.
    pub text: String,
    /// What clears it ([`fix`]).
    pub fix: String,
}

/// The team's definition of ready. Saved as `READY_RULES` on the team's
/// settings rows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Rules {
    /// A ticket needs acceptance criteria (or a plan).
    pub require_criteria: bool,
    /// A ticket needs story points.
    pub require_estimate: bool,
    /// A ticket needs someone assigned.
    pub require_owner: bool,
    /// The largest estimate one ticket may carry.
    pub max_points: f64,
    /// The most app map parts one ticket may reach.
    pub max_parts: usize,
    /// Post a short note on the Jira ticket when a plan is attached.
    pub jira_note: bool,
    /// Who changed these last, and when (unix seconds).
    pub updated_by: String,
    pub updated_at: i64,
}

impl Default for Rules {
    fn default() -> Self {
        Rules {
            require_criteria: true,
            require_estimate: false,
            require_owner: false,
            max_points: 8.0,
            max_parts: 4,
            jira_note: false,
            updated_by: String::new(),
            updated_at: 0,
        }
    }
}

impl Rules {
    /// The rules as a person sent them, held to sane bounds.
    pub fn clamped(mut self) -> Rules {
        if !self.max_points.is_finite() || self.max_points < 1.0 {
            self.max_points = 1.0;
        }
        self.max_points = self.max_points.min(100.0);
        self.max_parts = self.max_parts.clamp(2, 20);
        self
    }
}

/// The settings row's sort key.
pub const RULES_SK: &str = "READY_RULES";

/// One comment, as read from Jira.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Comment {
    pub author: String,
    pub created: String,
    pub text: String,
}

/// The plan a ticket has: attached by a person, or the approach CoderHelm
/// made on request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PlanFacts {
    /// `attached` or `approach`.
    pub kind: String,
    /// The attached version (0 for an approach).
    pub version: u32,
    /// The ticket changed after it was made or attached.
    pub stale: bool,
    pub steps: usize,
    pub files: usize,
    pub questions: usize,
    /// Files the approach named that neither map showed (approach only).
    pub dropped_files: usize,
    /// Who attached or asked for it, and when (rfc3339).
    pub by: String,
    pub at: String,
    /// `coderhelm`, `upload`, `claude` or `link` for an attached plan.
    pub source: String,
}

/// Everything readiness reads about one ticket.
#[derive(Debug, Clone, Default)]
pub struct Facts {
    pub key: String,
    pub title: String,
    pub description: String,
    /// Whether the description could be read at all.
    pub description_read: bool,
    /// Acceptance criteria lines (`jira_text::acceptance`).
    pub criteria: usize,
    /// Navigator's stage: only `to_plan` and `ready` (not started) are judged.
    pub stage: String,
    pub assignee: String,
    pub points: Option<f64>,
    pub repos: Vec<String>,
    /// App map parts it reaches ("Checkout journey", "Orders API").
    pub touches: Vec<String>,
    /// The newest comments, oldest first; `None` when they weren't read.
    pub comments: Option<Vec<Comment>>,
    /// Links on the ticket (URLs), to tell whether a design is linked.
    pub links: Vec<String>,
    /// CoderHelm's runs in the same repository: merged, failed.
    pub runs_merged: u32,
    pub runs_failed: u32,
    pub plan: Option<PlanFacts>,
    /// Another ticket that looks the same: (key, title).
    pub duplicate_of: Option<(String, String)>,
    /// What it waits on ("ACME-3 to merge"): shown, never a verdict.
    pub waits_on: Vec<String>,
}

/// The answer for one ticket.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Readiness {
    pub key: String,
    /// `None` when the ticket has started (readiness is about work that
    /// hasn't).
    pub verdict: Option<Verdict>,
    pub label: String,
    /// Worst first.
    pub reasons: Vec<Reason>,
    /// What is fine, in a line each ("Acceptance criteria (3)").
    pub fine: Vec<String>,
    pub waits_on: Vec<String>,
    pub plan: Option<PlanFacts>,
    /// Comments were read (the sprint view reads them only when a ticket
    /// is opened).
    pub comments_read: bool,
}

// ── Signals ─────────────────────────────────────────────────────────────────

/// Verbs that say a change is wanted without saying what it is.
const VAGUE: &[&str] = &[
    "improve",
    "clean up",
    "cleanup",
    "look into",
    "investigate",
    "refactor",
    "make better",
    "revisit",
    "tweak",
    "polish",
    "misc",
    "various",
    "rework",
    "optimize",
    "enhance",
    "fix issues",
    "explore",
];

/// A description shorter than this, with no criteria, says too little.
pub const THIN_DESCRIPTION: usize = 120;

fn lower(s: &str) -> String {
    s.trim().to_ascii_lowercase()
}

/// Whether the words name something concrete: a path, an endpoint, a
/// number, code, or a named screen.
fn concrete(text: &str) -> bool {
    let t = text;
    t.contains('/')
        || t.contains('`')
        || t.contains("::")
        || t.chars().any(|c| c.is_ascii_digit())
        || t.contains(".ts")
        || t.contains(".rs")
        || t.contains(".py")
}

/// The vague verb a ticket leads with, when it names nothing concrete.
pub fn vague(title: &str, description: &str) -> Option<&'static str> {
    let t = lower(title);
    let first = lower(description.split(['.', '\n']).next().unwrap_or(""));
    let lead = VAGUE
        .iter()
        .copied()
        .find(|v| t.starts_with(v) || first.starts_with(v))?;
    if concrete(title) || (description.len() >= THIN_DESCRIPTION && concrete(description)) {
        return None;
    }
    Some(lead)
}

/// Words that say a design exists somewhere.
const DESIGN_WORDS: &[&str] = &[
    "figma",
    "mockup",
    "mock-up",
    "wireframe",
    "the design",
    "per design",
    "see design",
    "see the design",
    "designs",
];

/// Where designs live.
const DESIGN_HOSTS: &[&str] = &[
    "figma.com",
    "sketch.com",
    "invisionapp.com",
    "zeplin.io",
    "miro.com",
];

/// The ticket mentions a design but links none.
pub fn design_missing(title: &str, description: &str, links: &[String]) -> bool {
    let text = format!("{} {}", lower(title), lower(description));
    if !DESIGN_WORDS.iter().any(|w| text.contains(w)) {
        return false;
    }
    let linked = |s: &str| {
        DESIGN_HOSTS
            .iter()
            .any(|h| s.to_ascii_lowercase().contains(h))
    };
    !(linked(description) || links.iter().any(|l| linked(l)))
}

/// A sentence that asks something.
fn asks(text: &str) -> Option<String> {
    let mut start = 0;
    for (i, c) in text.char_indices() {
        if matches!(c, '\n' | '.' | '!' | '?') {
            let end = i + c.len_utf8();
            let sentence = text[start..end].trim();
            start = end;
            if c == '?' && sentence.len() > 3 {
                return Some(sentence.to_string());
            }
        }
    }
    None
}

/// The newest question in the comments nobody else answered after: the
/// comment and the question in it.
pub fn open_question(comments: &[Comment]) -> Option<(Comment, String)> {
    for (i, c) in comments.iter().enumerate().rev() {
        let Some(q) = asks(&c.text) else {
            continue;
        };
        let answered = comments[i + 1..].iter().any(|later| {
            !later.author.eq_ignore_ascii_case(&c.author) && !later.text.trim().is_empty()
        });
        return (!answered).then(|| (c.clone(), q));
    }
    None
}

/// The words of a title, for comparing two titles.
fn words(title: &str) -> std::collections::BTreeSet<String> {
    title
        .split(|c: char| !c.is_alphanumeric())
        .map(|w| w.to_ascii_lowercase())
        .filter(|w| {
            w.len() > 2 && !["the", "and", "for", "with", "from", "into"].contains(&w.as_str())
        })
        .collect()
}

/// Pairs of tickets whose titles share most of their words: for each key,
/// the other ticket it looks like. Keys are compared in the order given, so
/// the later one points at the earlier one.
pub fn duplicates(tickets: &[(String, String)]) -> Vec<(String, (String, String))> {
    let sets: Vec<_> = tickets.iter().map(|(_, t)| words(t)).collect();
    let mut out = Vec::new();
    for i in 0..tickets.len() {
        for j in 0..i {
            let (a, b) = (&sets[i], &sets[j]);
            if a.len() < 3 || b.len() < 3 {
                continue;
            }
            let shared = a.intersection(b).count() as f64;
            let union = a.union(b).count() as f64;
            if union > 0.0 && shared / union >= 0.8 {
                out.push((tickets[i].0.clone(), tickets[j].clone()));
                break;
            }
        }
    }
    out
}

fn first_name(s: &str) -> &str {
    s.split_whitespace().next().unwrap_or(s)
}

fn day(created: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(created)
        .map(|d| d.format("%b %-d").to_string())
        .or_else(|_| {
            chrono::NaiveDate::parse_from_str(created.get(..10).unwrap_or(""), "%Y-%m-%d")
                .map(|d| d.format("%b %-d").to_string())
        })
        .unwrap_or_default()
}

fn clip(s: &str, n: usize) -> String {
    let t = s.trim();
    if t.chars().count() <= n {
        t.to_string()
    } else {
        format!("{}…", t.chars().take(n).collect::<String>().trim_end())
    }
}

fn reason(code: &str, verdict: Verdict, text: String, fix: &str) -> Reason {
    Reason {
        code: code.into(),
        verdict,
        text,
        fix: fix.into(),
    }
}

/// Whether the stage is work that hasn't started.
pub fn not_started(stage: &str) -> bool {
    matches!(stage, "to_plan" | "ready" | "")
}

/// Most steps or files a plan can name and still be one ticket.
pub const PLAN_MAX_STEPS: usize = 10;
pub const PLAN_MAX_FILES: usize = 12;

/// The verdict for one ticket, with its reasons, worst first.
pub fn assess(f: &Facts, rules: &Rules) -> Readiness {
    let comments_read = f.comments.is_some();
    let mut out = Readiness {
        key: f.key.clone(),
        verdict: None,
        label: String::new(),
        reasons: Vec::new(),
        fine: Vec::new(),
        waits_on: f.waits_on.clone(),
        plan: f.plan.clone(),
        comments_read,
    };
    if !not_started(&f.stage) {
        return out;
    }
    let plan = f.plan.as_ref();
    // A plan that is current is the writing the "needs a plan" signals ask
    // for. A stale one isn't.
    let current_plan = plan.is_some_and(|p| !p.stale);
    let mut r: Vec<Reason> = Vec::new();

    // Too big.
    if f.touches.len() >= rules.max_parts.max(2) {
        r.push(reason(
            "many_parts",
            Verdict::TooBig,
            format!(
                "Reaches {} parts of the app: {}.",
                f.touches.len(),
                f.touches
                    .iter()
                    .take(4)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
                    + &if f.touches.len() > 4 {
                        format!(" and {} more", f.touches.len() - 4)
                    } else {
                        String::new()
                    }
            ),
            fix::SPLIT,
        ));
    }
    if f.repos.len() >= 3 {
        r.push(reason(
            "many_repos",
            Verdict::TooBig,
            format!(
                "Names {} repositories: {}.",
                f.repos.len(),
                f.repos.join(", ")
            ),
            fix::SPLIT,
        ));
    }
    if let Some(p) = f.points.filter(|p| *p > rules.max_points) {
        r.push(reason(
            "large_estimate",
            Verdict::TooBig,
            format!(
                "{} points; the team's limit for one ticket is {}.",
                trim_num(p),
                trim_num(rules.max_points)
            ),
            fix::SPLIT,
        ));
    }
    if let Some(p) = plan.filter(|p| p.steps > PLAN_MAX_STEPS || p.files > PLAN_MAX_FILES) {
        r.push(reason(
            "large_plan",
            Verdict::TooBig,
            format!(
                "Its plan has {} steps and names {} files.",
                p.steps, p.files
            ),
            fix::SPLIT,
        ));
    }

    // Needs a decision.
    if f.repos.is_empty() {
        r.push(reason(
            "unknown_repo",
            Verdict::NeedsDecision,
            "No repository: add a repository label, or name it in the ticket.".into(),
            fix::REPO,
        ));
    }
    if let Some((c, q)) = f.comments.as_deref().and_then(open_question) {
        let when = day(&c.created);
        r.push(reason(
            "open_question",
            Verdict::NeedsDecision,
            format!(
                "{} asked{}: \"{}\" Nobody answered.",
                first_name(&c.author),
                if when.is_empty() {
                    String::new()
                } else {
                    format!(" on {when}")
                },
                clip(&q, 140)
            ),
            fix::DECIDE,
        ));
    }
    if let Some(p) = plan.filter(|p| p.questions >= 3) {
        r.push(reason(
            "plan_questions",
            Verdict::NeedsDecision,
            format!(
                "{} has {} open questions.",
                if p.kind == "approach" {
                    "CoderHelm's plan"
                } else {
                    "The plan"
                },
                p.questions
            ),
            fix::DECIDE,
        ));
    }
    if design_missing(&f.title, &f.description, &f.links) {
        r.push(reason(
            "design_missing",
            Verdict::NeedsDecision,
            "Mentions a design, but none is linked.".into(),
            fix::DESIGN,
        ));
    }
    if let Some((k, t)) = &f.duplicate_of {
        r.push(reason(
            "duplicate",
            Verdict::NeedsDecision,
            format!("Looks like {k} {}.", clip(t, 80)),
            fix::DECIDE,
        ));
    }
    if rules.require_owner && f.assignee.trim().is_empty() {
        r.push(reason(
            "no_owner",
            Verdict::NeedsDecision,
            "Nobody has it.".into(),
            fix::ASSIGN,
        ));
    }
    if rules.require_estimate && f.points.is_none() {
        r.push(reason(
            "no_estimate",
            Verdict::NeedsDecision,
            "No estimate.".into(),
            fix::ESTIMATE,
        ));
    }

    // Needs a plan: what a current plan answers.
    if !current_plan {
        if !f.description_read {
            r.push(reason(
                "unread",
                Verdict::NeedsPlan,
                "CoderHelm couldn't read the description, so it can't say this is clear.".into(),
                fix::PLAN,
            ));
        } else {
            let thin = f.criteria == 0 && f.description.trim().len() < THIN_DESCRIPTION;
            if rules.require_criteria && f.criteria == 0 {
                r.push(reason(
                    "no_criteria",
                    Verdict::NeedsPlan,
                    "No acceptance criteria in the ticket.".into(),
                    fix::PLAN,
                ));
            }
            if thin {
                let n = f.description.trim().len();
                r.push(reason(
                    "thin",
                    Verdict::NeedsPlan,
                    if n == 0 {
                        "No description.".into()
                    } else {
                        format!("The description is short ({n} characters).")
                    },
                    fix::PLAN,
                ));
            }
            if let Some(v) = vague(&f.title, &f.description) {
                r.push(reason(
                    "vague",
                    Verdict::NeedsPlan,
                    format!(
                        "\"{}\" leads with \"{v}\" and says what to change but not how to tell it is done.",
                        clip(&f.title, 60)
                    ),
                    fix::PLAN,
                ));
            }
        }
        if f.runs_failed >= 2 && f.runs_failed > f.runs_merged {
            r.push(reason(
                "runs_failed",
                Verdict::NeedsPlan,
                format!(
                    "{} of {} CoderHelm runs in {} failed: write the plan first.",
                    f.runs_failed,
                    f.runs_failed + f.runs_merged,
                    f.repos
                        .first()
                        .map(String::as_str)
                        .unwrap_or("its repository")
                ),
                fix::PLAN,
            ));
        }
    }
    if let Some(p) = plan {
        if p.stale {
            r.push(reason(
                "plan_stale",
                Verdict::NeedsPlan,
                format!(
                    "The ticket changed after {} was {}.",
                    if p.kind == "approach" {
                        "CoderHelm's plan"
                    } else {
                        "its plan"
                    },
                    if p.kind == "approach" {
                        "made"
                    } else {
                        "attached"
                    }
                ),
                fix::REPLAN,
            ));
        } else if p.kind == "approach" && p.dropped_files >= 3 && p.files == 0 {
            r.push(reason(
                "plan_unplaced",
                Verdict::NeedsPlan,
                "CoderHelm's plan couldn't place the change in the code map.".into(),
                fix::PLAN,
            ));
        }
    }

    // What is fine.
    if f.criteria > 0 {
        out.fine
            .push(format!("Acceptance criteria ({}).", f.criteria));
    }
    if !f.repos.is_empty() {
        out.fine.push(format!("Repository {}.", f.repos.join(", ")));
    }
    if !f.touches.is_empty() && f.touches.len() < rules.max_parts {
        out.fine.push(format!(
            "{} {} of the app.",
            f.touches.len(),
            if f.touches.len() == 1 {
                "part"
            } else {
                "parts"
            }
        ));
    }
    if let Some(p) = plan.filter(|p| !p.stale) {
        out.fine.push(if p.kind == "approach" {
            "CoderHelm's plan is made.".to_string()
        } else {
            format!("Plan v{} is attached.", p.version)
        });
    }

    r.sort_by_key(|x| std::cmp::Reverse(x.verdict));
    let verdict = r.first().map_or(Verdict::Ready, |x| x.verdict);
    out.verdict = Some(verdict);
    out.label = verdict.label().to_string();
    out.reasons = r;
    out
}

fn trim_num(n: f64) -> String {
    if n.fract() == 0.0 {
        format!("{}", n as i64)
    } else {
        format!("{n}")
    }
}

/// The counts the summary line reads, in verdict order.
pub fn counts(all: &[Readiness]) -> serde_json::Value {
    let n = |v: Verdict| all.iter().filter(|r| r.verdict == Some(v)).count();
    serde_json::json!({
        "ready": n(Verdict::Ready),
        "needs_plan": n(Verdict::NeedsPlan),
        "needs_decision": n(Verdict::NeedsDecision),
        "too_big": n(Verdict::TooBig),
    })
}

/// The summary line: "6 ready · 3 need a plan · 1 too big". Zero counts are
/// left out.
pub fn summary(all: &[Readiness]) -> String {
    let n = |v: Verdict| all.iter().filter(|r| r.verdict == Some(v)).count();
    let mut parts: Vec<String> = Vec::new();
    let ready = n(Verdict::Ready);
    if ready > 0 {
        parts.push(format!("{ready} ready"));
    }
    let plan = n(Verdict::NeedsPlan);
    if plan > 0 {
        parts.push(format!(
            "{plan} {} a plan",
            if plan == 1 { "needs" } else { "need" }
        ));
    }
    let dec = n(Verdict::NeedsDecision);
    if dec > 0 {
        parts.push(format!(
            "{dec} {} a decision",
            if dec == 1 { "needs" } else { "need" }
        ));
    }
    let big = n(Verdict::TooBig);
    if big > 0 {
        parts.push(format!("{big} too big"));
    }
    parts.join(" · ")
}

/// What another surface (the give-all preview) reads: whether CoderHelm can
/// take it as it is, and the one line why.
pub fn for_give(r: &Readiness) -> Option<(bool, String)> {
    let v = r.verdict?;
    Some(match r.reasons.first() {
        Some(first) => (
            false,
            format!("{}: {}", v.label(), first.text.trim_end_matches('.')),
        ),
        None => (true, "Ready: clear criteria and a known repository".into()),
    })
}

#[cfg(test)]
mod tests;
