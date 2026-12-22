//! The voyage's project manager: what is stuck and the one click on, what
//! needs a person, each lane's now and next, since yesterday, the risks,
//! the scope, who is on it, the computed status, the capacity strip, For you
//! cards, nudges, notifications and what a finished voyage teaches.
//!
//! Pure functions over [`crate::voyage`] types and facts the gateway reads
//! (runs and pull requests, machines from local runs, events, decisions).
//! Stuck detection is Navigator's ([`crate::course_stuck::item_stuck`]) on
//! the voyage's items, plus the voyage's own limits (failed checks and runs).
//!
//! Model cost is tokens everywhere here: cards, lanes, emails and chat
//! messages never name dollars. Lock screens and chat notifications carry
//! only the voyage's name and a fixed phrase.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Utc, Weekday};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::course_facts::{
    Assignee, AssigneeKind, Board, ItemFacts, PlanFacts, PrFacts, RunFacts, Stage,
};
use crate::course_stuck::{human, item_stuck, StuckDetail, Thresholds};
use crate::voyage::{
    Decision, DecisionKind, Event, Forecast, Health, Item, ItemState, Lane, Milestone,
    MilestoneState, NeedsYou, QuestionOption, Risk, RunWhere, Runner, Scope, Voyage, VoyageState,
};

const HOUR: i64 = 3_600;
const DAY: i64 = 86_400;

/// The cloud's label everywhere.
pub const CLOUD: &str = "CoderHelm cloud";
/// A lane with nothing running and nothing ready.
pub const FREE_NOTE: &str = "Free. Nothing is ready for this lane.";
/// A person holds "many" items from this many open ones.
pub const MANY_ITEMS: usize = 3;
/// A machine is "often asleep" after this many of its runs moved to the
/// cloud in the last week.
pub const OFTEN_ASLEEP: u32 = 2;
/// Lines shown under "Since yesterday".
pub const SINCE_MAX: usize = 12;

fn opt(id: &str, label: impl Into<String>) -> QuestionOption {
    QuestionOption {
        id: id.into(),
        label: label.into(),
    }
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// RFC 3339 in UTC, to the second.
pub fn iso(t: i64) -> String {
    DateTime::<Utc>::from_timestamp(t, 0)
        .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}

fn ts(s: &str) -> i64 {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

/// "Wed 16 Dec 10:00" in the team's time zone.
pub fn when_text(at: i64, tz: &str) -> String {
    let Some(d) = DateTime::<Utc>::from_timestamp(at, 0) else {
        return String::new();
    };
    match tz.parse::<chrono_tz::Tz>() {
        Ok(z) => d.with_timezone(&z).format("%a %-d %b %H:%M").to_string(),
        Err(_) => d.format("%a %-d %b %H:%M").to_string(),
    }
}

/// The local date at `t` (epoch seconds) in the team's time zone.
pub fn local_date(t: i64, tz: &str) -> chrono::NaiveDate {
    let d = DateTime::<Utc>::from_timestamp(t, 0).unwrap_or_default();
    match tz.parse::<chrono_tz::Tz>() {
        Ok(z) => d.with_timezone(&z).date_naive(),
        Err(_) => d.date_naive(),
    }
}

/// The team's time zone for voyages. CoderHelm keeps no team-wide zone;
/// the nearest are what people already chose: the voyage owner's own zone
/// (their notification choices for runs on their machine), else the zone
/// most of the team's scheduled skill runs use, else UTC. Only zones chrono
/// knows count.
pub fn pick_zone(owner: Option<&str>, schedules: &[String]) -> String {
    let ok = |z: &str| !z.trim().is_empty() && z.trim().parse::<chrono_tz::Tz>().is_ok();
    if let Some(z) = owner.filter(|z| ok(z)) {
        return z.trim().to_string();
    }
    let mut count: BTreeMap<&str, usize> = BTreeMap::new();
    for z in schedules
        .iter()
        .map(|z| z.trim())
        .filter(|z| ok(z) && *z != "UTC")
    {
        *count.entry(z).or_default() += 1;
    }
    count
        .into_iter()
        .max_by(|a, b| a.1.cmp(&b.1).then(b.0.cmp(a.0)))
        .map(|(z, _)| z.to_string())
        .unwrap_or_else(|| "UTC".into())
}

/// Reads what [`pick_zone`] needs from the settings table.
pub async fn team_time_zone(
    dynamo: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team: &str,
    owner: &str,
) -> String {
    use aws_sdk_dynamodb::types::AttributeValue;
    let owner_zone = dynamo
        .get_item()
        .table_name(settings_table)
        .key("pk", AttributeValue::S(team.to_string()))
        .key(
            "sk",
            AttributeValue::S(format!(
                "{}{owner}",
                crate::local_runs::notify::NOTIFY_PREFIX
            )),
        )
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| i.get("data").and_then(|v| v.as_s().ok()).cloned())
        .and_then(|d| serde_json::from_str::<serde_json::Value>(&d).ok())
        .and_then(|d| d["time_zone"].as_str().map(str::to_string));
    let kv = crate::plugins::kv::Dynamo {
        client: dynamo.clone(),
        table: settings_table.to_string(),
    };
    let schedules: Vec<String> = crate::skill_runs::list(&kv, team)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|s| s.timezone)
        .collect();
    pick_zone(owner_zone.as_deref(), &schedules)
}

/// "18:40" in the team's time zone.
pub fn clock_text(at: i64, tz: &str) -> String {
    let Some(d) = DateTime::<Utc>::from_timestamp(at, 0) else {
        return String::new();
    };
    match tz.parse::<chrono_tz::Tz>() {
        Ok(z) => d.with_timezone(&z).format("%H:%M").to_string(),
        Err(_) => d.format("%H:%M").to_string(),
    }
}

/// Tokens as people say them: "310k", "2.1M".
pub fn tokens_text(n: u64) -> String {
    if n >= 1_000_000 {
        let m = n as f64 / 1_000_000.0;
        if m >= 10.0 || (m - m.round()).abs() < 0.05 {
            format!("{}M", m.round() as u64)
        } else {
            format!("{m:.1}M")
        }
    } else if n >= 1_000 {
        format!("{}k", (n as f64 / 1_000.0).round() as u64)
    } else {
        n.to_string()
    }
}

// ── Facts the gateway reads ─────────────────────────────────────────────────

/// One of the team's machines (local runs), as lanes and the strip need it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Machine {
    pub device_id: String,
    pub person_id: String,
    pub person_name: String,
    /// "Dana's MacBook".
    pub label: String,
    /// Heard from within a minute.
    pub online: bool,
    /// Epoch seconds of the last heartbeat (its "asleep since").
    pub last_seen: i64,
    /// Slots it has, and those free.
    pub slots: u32,
    pub free_slots: u32,
    pub paused: bool,
    /// When a queued item of this person's goes to the cloud (0: none).
    pub cloud_at: i64,
    /// Its runs that moved to the cloud in the last week because it slept.
    pub fell_back_week: u32,
}

/// What CoderHelm knows of one item's run and pull requests, for stuck
/// detection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ItemRun {
    pub run: Option<RunFacts>,
    pub prs: Vec<PrFacts>,
    /// The failing check in plain words, when checks fail ("Checks fail on
    /// cart_totals.spec.ts, a test this change doesn't touch").
    pub failure: String,
    /// The failing test also failed on the default branch lately.
    pub fails_on_main: bool,
}

/// An item of another voyage, for overlap and cross-voyage waits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OtherItem {
    pub voyage_id: String,
    pub voyage_title: String,
    pub item_id: String,
    pub key: String,
    pub touches: Vec<String>,
    pub finished: bool,
}

/// A tracker change both sides made, from the sync builder.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Conflict {
    pub item_id: String,
    pub text: String,
    pub at: i64,
}

/// Everything the project manager reads besides the voyage itself.
#[derive(Debug, Clone, Default)]
pub struct Facts {
    pub now: i64,
    /// The team's time zone (IANA), for times in words.
    pub tz: String,
    pub machines: Vec<Machine>,
    pub runs: BTreeMap<String, ItemRun>,
    pub thresholds: Option<Thresholds>,
    pub events: Vec<Event>,
    pub decisions: Vec<Decision>,
    pub others: Vec<OtherItem>,
    pub conflicts: Vec<Conflict>,
    /// Tokens used yesterday (for the digest).
    pub tokens_yesterday: u64,
    /// The token budget in use (the voyage's, else the team default).
    pub budget: u64,
}

// ── Stuck ───────────────────────────────────────────────────────────────────

/// One stuck signal on a voyage item, with its one-click ways on.
#[derive(Debug, Clone, PartialEq)]
pub struct ItemStuck {
    pub item_id: String,
    pub key: String,
    /// Navigator's kind (`run_stalled`, `checks_red`...) or the voyage's own
    /// (`failed_checks`, `failed_runs`).
    pub kind: String,
    pub since: i64,
    pub reason: String,
    /// The suggested way on first.
    pub actions: Vec<QuestionOption>,
    /// The people it concerns (Navigator's slice).
    pub people: Vec<String>,
    pub url: String,
}

fn stage_of(s: ItemState) -> Stage {
    match s {
        ItemState::Merged => Stage::Merged,
        ItemState::InReview => Stage::InReview,
        ItemState::Running | ItemState::Stuck | ItemState::Failed => Stage::Building,
        ItemState::Ready | ItemState::AwaitingApproval | ItemState::NeedsAnswer => Stage::Ready,
        _ => Stage::ToPlan,
    }
}

/// The item as Navigator's stuck detection reads it.
pub fn item_facts(it: &Item, r: &ItemRun) -> ItemFacts {
    ItemFacts {
        key: it.key.clone(),
        title: it.title.clone(),
        url: if !it.pr_url.is_empty() {
            it.pr_url.clone()
        } else if let Some(p) = r.prs.iter().find(|p| !p.url.is_empty()) {
            p.url.clone()
        } else {
            it.ticket
                .as_ref()
                .map(|t| t.url.clone())
                .unwrap_or_default()
        },
        repos: vec![it.repo.clone()],
        stage: stage_of(it.state),
        assignee: if it.assignee.is_empty() {
            Assignee {
                kind: AssigneeKind::Coderhelm,
                ..Assignee::default()
            }
        } else {
            Assignee {
                kind: AssigneeKind::Person,
                name: it.assignee.clone(),
                ..Assignee::default()
            }
        },
        run: r.run.clone(),
        plan: PlanFacts {
            exists: true,
            approved: it.state != ItemState::AwaitingApproval,
            ..PlanFacts::default()
        },
        prs: r.prs.clone(),
        ..ItemFacts::default()
    }
}

/// The one-click ways on for a stuck item, the suggested one first. The ids
/// are the run handlers' `act` choices.
pub fn stuck_actions(it: &Item, kind: &str, r: &ItemRun) -> Vec<QuestionOption> {
    let unrelated = r.fails_on_main || {
        let f = r.failure.to_ascii_lowercase();
        f.contains("doesn't touch") || f.contains("does not touch") || f.contains("flaky")
    };
    let mut out = Vec::new();
    match kind {
        "failed_checks" | "checks_red" if unrelated => {
            out.push(opt("mark_flaky", "Mark the test flaky and go on"))
        }
        "failed_checks" | "checks_red" | "failed_runs" | "run_failed" => {
            out.push(opt("fix", "Try a fix from what failed"))
        }
        "run_stalled" => out.push(opt("fix", "Retry the run")),
        "needs_input_unanswered" => out.push(opt("open_run", "Answer the run")),
        "review_waiting" => out.push(opt("nudge", "Remind the reviewer")),
        "approved_not_merged" | "merge_queue_failed" => {
            out.push(opt("open_pr", "Open the pull request"))
        }
        _ => out.push(opt("fix", "Try a fix")),
    }
    let other = |p: &str| {
        let first = p.split_whitespace().next().unwrap_or(p);
        format!("Give it to {first}")
    };
    if !it.assignee.is_empty() && it.runner.as_ref().is_some_and(|r| r.kind == "cloud") {
        out.push(opt("give", other(&it.assignee)));
    } else {
        out.push(opt("give", "Give it to a person"));
    }
    if !it.run_id.is_empty() && !out.iter().any(|o| o.id == "open_run") {
        out.push(opt("open_run", "Open the run"));
    }
    out
}

/// Stuck signals on the voyage's open items: Navigator's, then the
/// voyage's own limits on failed checks and runs. One item may have more
/// than one; [`top_stuck`] picks the one to show.
pub fn stuck(v: &Voyage, f: &Facts) -> Vec<ItemStuck> {
    let th = f
        .thresholds
        .clone()
        .unwrap_or_else(|| Thresholds::learn(&Default::default()));
    let board = Board {
        team: String::new(),
        ..Board::default()
    };
    let mut out = Vec::new();
    let empty = ItemRun::default();
    for it in v.items.iter().filter(|i| !i.state.is_finished()) {
        let r = f.runs.get(&it.id).unwrap_or(&empty);
        let facts = item_facts(it, r);
        let mut found: Vec<StuckDetail> = item_stuck(&board, &facts, &th, f.now);
        // The voyage's own limits, said with the setting.
        if it.failed_checks >= v.settings.fail_checks {
            let why = if r.failure.is_empty() {
                format!(
                    "Its checks failed {} times; the voyage stops trying after {}.",
                    it.failed_checks, v.settings.fail_checks
                )
            } else {
                format!(
                    "{}. CoderHelm reran it {} times.",
                    r.failure.trim_end_matches('.'),
                    it.failed_checks
                )
            };
            found.push(StuckDetail {
                key: it.key.clone(),
                kind: "failed_checks".into(),
                since: r
                    .prs
                    .iter()
                    .map(|p| p.red_since)
                    .max()
                    .filter(|t| *t > 0)
                    .unwrap_or(f.now),
                reason: why,
                action: None,
                people: vec![],
                evidence: vec![],
                url: facts.url.clone(),
            });
        }
        if it.failed_runs >= v.settings.fail_runs {
            found.push(StuckDetail {
                key: it.key.clone(),
                kind: "failed_runs".into(),
                since: r.run.as_ref().map(|x| x.last_event_at).unwrap_or(f.now),
                reason: format!(
                    "{} runs failed; the voyage stops trying after {}.",
                    it.failed_runs, v.settings.fail_runs
                ),
                action: None,
                people: vec![],
                evidence: vec![],
                url: facts.url.clone(),
            });
        }
        if found.is_empty() && it.state == ItemState::Stuck {
            found.push(StuckDetail {
                key: it.key.clone(),
                kind: "stuck".into(),
                since: r
                    .run
                    .as_ref()
                    .map(|x| x.last_event_at)
                    .filter(|t| *t > 0)
                    .unwrap_or(f.now),
                reason: if it.status_line.is_empty() {
                    "It stopped moving.".into()
                } else {
                    format!("{}.", it.status_line.trim_end_matches('.'))
                },
                action: None,
                people: vec![],
                evidence: vec![],
                url: facts.url.clone(),
            });
        }
        for s in found {
            let actions = stuck_actions(it, &s.kind, r);
            out.push(ItemStuck {
                item_id: it.id.clone(),
                key: s.key,
                kind: s.kind,
                since: s.since,
                reason: s.reason,
                actions,
                people: s.people,
                url: s.url,
            });
        }
    }
    out
}

/// One signal per item: the voyage's own limits first (they stopped the
/// item), then the oldest.
pub fn top_stuck(all: &[ItemStuck]) -> Vec<ItemStuck> {
    let mut by: BTreeMap<&str, &ItemStuck> = BTreeMap::new();
    let rank = |k: &str| match k {
        "failed_checks" | "failed_runs" => 0,
        "stuck" => 2,
        _ => 1,
    };
    for s in all {
        let keep = match by.get(s.item_id.as_str()) {
            None => true,
            Some(b) => (rank(&s.kind), s.since) < (rank(&b.kind), b.since),
        };
        if keep {
            by.insert(&s.item_id, s);
        }
    }
    let mut v: Vec<ItemStuck> = by.into_values().cloned().collect();
    v.sort_by_key(|s| s.since);
    v
}

/// The short reason the forecast uses ("its checks failed 3 times on a test
/// it doesn't touch"), by item id.
pub fn stuck_reasons(top: &[ItemStuck], v: &Voyage) -> BTreeMap<String, String> {
    top.iter()
        .map(|s| {
            let it = v.items.iter().find(|i| i.id == s.item_id);
            let short = match (s.kind.as_str(), it) {
                ("failed_checks", Some(i)) if s.reason.contains("doesn't touch") => format!(
                    "its checks failed {} times on a test it doesn't touch",
                    i.failed_checks
                ),
                ("failed_checks", Some(i)) => {
                    format!("its checks failed {} times", i.failed_checks)
                }
                _ => lower_first(s.reason.trim_end_matches('.')),
            };
            (s.item_id.clone(), short)
        })
        .collect()
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_lowercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

fn runner_words(it: &Item) -> &'static str {
    match it.runner.as_ref().map(|r| r.kind.as_str()) {
        Some("cloud") => " in the cloud",
        Some("machine") => " on a laptop",
        Some("person") => " by hand",
        _ => "",
    }
}

fn dependents(v: &Voyage, id: &str) -> Vec<String> {
    v.items
        .iter()
        .filter(|i| !i.state.is_finished() && i.depends_on.iter().any(|d| d.item == id))
        .map(|i| i.id.clone())
        .collect()
}

// ── Needs you ───────────────────────────────────────────────────────────────

fn ago(since: i64, now: i64) -> String {
    format!("{} ago", human(now - since))
}

/// Everything waiting on a person: questions, plans to approve, stuck items,
/// milestone end checks, the budget, tracker conflicts and scope proposals.
/// The most urgent first: questions and plans hold items now.
pub fn needs_you(v: &Voyage, f: &Facts, top: &[ItemStuck]) -> Vec<NeedsYou> {
    let mut out = Vec::new();
    let item = |id: &str| v.items.iter().find(|i| i.id == id);
    let blank = |kind: &str| NeedsYou {
        kind: kind.into(),
        item_id: String::new(),
        item_key: String::new(),
        item_title: String::new(),
        title: String::new(),
        text: String::new(),
        when: String::new(),
        actions: vec![],
        question_id: String::new(),
        waits_on: v.owner_name.clone(),
    };
    // Questions.
    for q in v.questions.iter().filter(|q| q.answer.is_none()) {
        let mut n = blank("question");
        if let Some(i) = q.affects.first().and_then(|id| item(id)) {
            n.item_id = i.id.clone();
            n.item_key = i.key.clone();
            n.item_title = i.title.clone();
        }
        n.question_id = q.id.clone();
        n.title = q.text.clone();
        let default = q
            .default_option
            .as_ref()
            .and_then(|d| q.options.iter().find(|o| &o.id == d));
        n.text = match (default, ts(&q.default_at)) {
            (Some(o), at) if at > 0 => format!(
                "{}{}If nobody answers by {}, CoderHelm takes {}.",
                q.why,
                if q.why.is_empty() { "" } else { " " },
                when_text(at, &f.tz),
                lower_first(&o.label)
            ),
            _ => q.why.clone(),
        };
        n.when = match ts(&q.asked_at) {
            0 => String::new(),
            at => format!("asked {}", ago(at, f.now)),
        };
        n.actions = q
            .options
            .iter()
            .map(|o| opt(&o.id, o.label.clone()))
            .chain([opt("text", "Answer in words")])
            .collect();
        out.push(n);
    }
    // Plans waiting for a yes.
    for i in v
        .items
        .iter()
        .filter(|i| i.state == ItemState::AwaitingApproval)
    {
        let mut n = blank("approve_plan");
        n.item_id = i.id.clone();
        n.item_key = i.key.clone();
        n.item_title = i.title.clone();
        n.title = "Its plan waits for your yes".into();
        let ms = v.milestones.iter().find(|m| m.id == i.milestone_id);
        n.text = match ms {
            Some(m) => format!(
                "One yes covers this item's plan in milestone {}, {}. Nothing starts without it; no timer approves it.",
                m.n, m.title
            ),
            None => "Nothing starts without it; no timer approves it.".into(),
        };
        n.actions = vec![
            opt("approve", "Approve the plan"),
            opt("open_plan", "Read the plan"),
        ];
        out.push(n);
    }
    // Stuck items.
    for s in top {
        let Some(i) = item(&s.item_id) else { continue };
        let mut n = blank("stuck");
        n.item_id = i.id.clone();
        n.item_key = i.key.clone();
        n.item_title = i.title.clone();
        let waiting = dependents(v, &i.id).len();
        n.title = s.reason.clone();
        n.text = match waiting {
            0 => "Nothing else waits on it.".into(),
            1 => "1 item waits on this one.".into(),
            k => format!("{k} items wait on this one."),
        };
        n.when = format!("stuck {}{}", human(f.now - s.since), runner_words(i));
        n.actions = s.actions.clone();
        n.waits_on = if i.assignee.is_empty() {
            v.owner_name.clone()
        } else {
            i.assignee.clone()
        };
        out.push(n);
    }
    // Milestone end checks.
    for m in v.milestones.iter().filter(|m| {
        m.state == MilestoneState::CheckFailed
            || (m.state == MilestoneState::Checking
                && m.end_check.kind == crate::voyage::EndCheckKind::Person)
    }) {
        let mut n = blank("end_check");
        let failed = m.state == MilestoneState::CheckFailed;
        n.title = if failed {
            format!("Milestone {} end check failed", m.n)
        } else {
            format!("Milestone {} waits for you to look", m.n)
        };
        n.text = format!(
            "{}{}",
            m.title,
            if m.end_check.detail.is_empty() {
                String::new()
            } else {
                format!(": {}", m.end_check.detail)
            }
        );
        n.when = match ts(&m.end_check.at) {
            0 => String::new(),
            at => ago(at, f.now),
        };
        n.actions = if failed {
            vec![
                opt("replan", "See what failed"),
                opt("rerun_check", "Run the check again"),
            ]
        } else {
            vec![
                opt("check_passed", "It looks right"),
                opt("check_failed", "Something is wrong"),
            ]
        };
        out.push(n);
    }
    // The budget.
    if v.state == VoyageState::OverBudget {
        let mut n = blank("budget");
        n.title = "The token budget is reached".into();
        n.text = format!(
            "{} tokens used of the {} budget. Running items finish their round; nothing new starts.",
            tokens_text(v.tokens),
            tokens_text(f.budget)
        );
        n.actions = vec![
            opt("raise_budget", "Raise the budget"),
            opt("open_settings", "Open the settings"),
        ];
        out.push(n);
    }
    // Tracker conflicts.
    for c in &f.conflicts {
        let mut n = blank("conflict");
        if let Some(i) = item(&c.item_id) {
            n.item_id = i.id.clone();
            n.item_key = i.key.clone();
            n.item_title = i.title.clone();
        }
        n.title = "Changed in both places".into();
        n.text = c.text.clone();
        n.when = if c.at > 0 {
            ago(c.at, f.now)
        } else {
            String::new()
        };
        n.actions = vec![
            opt("keep_tracker", "Keep the tracker's"),
            opt("keep_coderhelm", "Keep CoderHelm's"),
        ];
        out.push(n);
    }
    // Scope proposals.
    let proposed: Vec<&Item> = proposals(v);
    if !proposed.is_empty() || v.scope.proposal_waiting {
        let mut n = blank("scope_proposal");
        let k = proposed.len().max(1);
        n.title = format!("{} proposed", plural(k, "new item", "new items"));
        n.text = match proposed.first() {
            Some(i) if i.origin == "spec_update" => format!(
                "From the spec update: {}. It waits for your OK; nothing changes until then.",
                i.title
            ),
            Some(i) => format!("{}. It waits for your OK.", i.title),
            None => "It waits for your OK.".into(),
        };
        n.actions = vec![opt("review_proposal", "Review the proposal")];
        out.push(n);
    }
    assignment_needs(v, f.now, &mut out, &blank);
    out
}

/// What assignments ask of people: the assignee's yes or no on each item
/// someone gave them (`accept`); a no, to whoever gave it (`declined`); and
/// a request unanswered for a working day or more, to the voyage's owner
/// (`accept_waiting`).
fn assignment_needs(
    v: &Voyage,
    now: i64,
    out: &mut Vec<NeedsYou>,
    blank: &dyn Fn(&str) -> NeedsYou,
) {
    use crate::voyage::Accept;
    use crate::voyage_assign as va;
    let now_s = chrono::DateTime::from_timestamp(now, 0)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default();
    let fill = |n: &mut NeedsYou, i: &Item| {
        n.item_id = i.id.clone();
        n.item_key = i.key.clone();
        n.item_title = i.title.clone();
    };
    for i in v
        .items
        .iter()
        .filter(|i| !i.state.is_finished() && !i.assignee.is_empty())
    {
        let how = va::how_words(i.runs_where(&v.settings), &i.assignee);
        let by = if i.assigned_by.is_empty() {
            "Someone".to_string()
        } else {
            i.assigned_by.clone()
        };
        match va::answer_now(i) {
            Accept::Pending => {
                let mut n = blank("accept");
                fill(&mut n, i);
                n.title = if va::changed_since_yes(i) {
                    format!("{} changed since you accepted it", i.title)
                } else {
                    format!("{by} gave you {}", i.title)
                };
                n.text = match i.runs_where(&v.settings) {
                    RunWhere::Machine | RunWhere::Assignee => format!(
                        "{how}. It runs on your machine, with your Claude plan, only after you accept; your machine settings still decide."
                    ),
                    RunWhere::Person => "By hand: CoderHelm wrote the brief, you do the work and open the pull request.".into(),
                    _ => "CoderHelm in the cloud: nothing of yours is used. You own it and review it.".into(),
                };
                n.when = match ts(&i.assigned_at) {
                    0 => String::new(),
                    at => format!("given {}", ago(at, now)),
                };
                n.actions = vec![opt("answer", "Accept or decline")];
                n.waits_on = i.assignee.clone();
                out.push(n.clone());
                if va::working_days_since(&i.assigned_at, &now_s) >= 1 {
                    let mut w = blank("accept_waiting");
                    fill(&mut w, i);
                    w.title = format!("{} hasn't answered yet", i.assignee);
                    w.text = format!(
                        "{} waits for their yes. Nothing of theirs runs until then.",
                        i.key
                    );
                    w.when = n.when.clone();
                    w.actions = vec![
                        opt("run_cloud", "Run it in the cloud"),
                        opt("reassign", "Give it to someone else"),
                    ];
                    w.waits_on = v.owner_name.clone();
                    out.push(w);
                }
            }
            Accept::Declined => {
                let mut n = blank("declined");
                fill(&mut n, i);
                n.title = format!("{} declined {}", i.assignee, i.title);
                n.text = if i.decline_reason.is_empty() {
                    "It needs someone else.".into()
                } else {
                    format!("\u{201c}{}\u{201d}", i.decline_reason)
                };
                n.when = match ts(&i.answered_at) {
                    0 => String::new(),
                    at => ago(at, now),
                };
                n.actions = vec![
                    opt("reassign", "Give it to someone else"),
                    opt("run_cloud", "Run it in the cloud"),
                ];
                n.waits_on = if i.assigned_by.is_empty() {
                    v.owner_name.clone()
                } else {
                    i.assigned_by.clone()
                };
                out.push(n);
            }
            _ => {}
        }
    }
}

/// The needs-you entries the tracker sync raised (`conflict`,
/// `scope_proposal`, `ticket_deleted`) added to the computed ones. A deleted
/// ticket shows as a conflict card that says what happened; an entry the
/// computed list already has (same kind and item) is not shown twice, and
/// the sync's own words win.
pub fn merge_sync_needs(
    mine: Vec<NeedsYou>,
    sync: Vec<NeedsYou>,
    owner_name: &str,
) -> Vec<NeedsYou> {
    let mut out = mine;
    for mut n in sync {
        if n.kind == "ticket_deleted" {
            n.kind = "conflict".into();
            if n.title.is_empty() {
                n.title = "Its ticket was deleted".into();
            }
            if n.actions.is_empty() {
                n.actions = vec![
                    opt("recreate", "Make the ticket again"),
                    opt("drop", "Drop the item"),
                ];
            }
        }
        if n.waits_on.is_empty() {
            n.waits_on = owner_name.to_string();
        }
        match out
            .iter_mut()
            .find(|m| m.kind == n.kind && (m.item_id == n.item_id || m.item_id.is_empty()))
        {
            Some(m) => *m = n,
            None => out.push(n),
        }
    }
    out
}

/// Items added after Create that wait for the owner's OK.
pub fn proposals(v: &Voyage) -> Vec<&Item> {
    if matches!(
        v.state,
        VoyageState::Describing | VoyageState::Reading | VoyageState::Breakdown
    ) {
        return Vec::new();
    }
    v.items
        .iter()
        .filter(|i| i.state == ItemState::Draft && i.origin != "breakdown")
        .collect()
}

// ── Lanes ───────────────────────────────────────────────────────────────────

/// Who an item is planned for: `("cloud", "")`, `("machine", person)` or
/// `("person", person)`.
fn planned(v: &Voyage, it: &Item, f: &Facts) -> (String, String) {
    if let Some(r) = &it.runner {
        if r.kind == "cloud" {
            return ("cloud".into(), String::new());
        }
        if !r.kind.is_empty() {
            let who = if r.user.is_empty() {
                it.assignee.clone()
            } else {
                r.user.clone()
            };
            return (r.kind.clone(), who);
        }
    }
    let has_machine = |name: &str| {
        f.machines
            .iter()
            .any(|m| !name.is_empty() && (m.person_name == name || m.person_id == name))
    };
    match it.runs_where(&v.settings) {
        RunWhere::Cloud | RunWhere::Ask => ("cloud".into(), String::new()),
        RunWhere::Person => ("person".into(), it.assignee.clone()),
        RunWhere::Machine => ("machine".into(), it.assignee.clone()),
        RunWhere::Assignee if has_machine(&it.assignee) => ("machine".into(), it.assignee.clone()),
        RunWhere::Assignee => ("cloud".into(), String::new()),
    }
}

fn is_now(s: ItemState) -> bool {
    matches!(
        s,
        ItemState::Running | ItemState::InReview | ItemState::Stuck | ItemState::Failed
    )
}

fn is_next(s: ItemState) -> bool {
    matches!(
        s,
        ItemState::Ready
            | ItemState::Waiting
            | ItemState::NeedsAnswer
            | ItemState::AwaitingApproval
            | ItemState::NotStarted
    )
}

fn line(it: &Item, status: &str) -> String {
    let mut s = format!("{} · {} · {}", it.key, it.repo, it.title);
    if !status.is_empty() {
        s.push_str(" · ");
        s.push_str(status);
    }
    s
}

/// Why a next item has not started.
pub fn next_reason(v: &Voyage, it: &Item) -> String {
    match it.state {
        ItemState::NeedsAnswer => {
            let who = v
                .questions
                .iter()
                .find(|q| q.answer.is_none() && q.affects.contains(&it.id))
                .map(|_| v.owner_name.split_whitespace().next().unwrap_or("someone"))
                .unwrap_or("someone");
            format!("Starts when {who} answers")
        }
        ItemState::AwaitingApproval => "Starts after its plan is approved".into(),
        ItemState::Ready => "Next up".into(),
        _ => {
            let open: Vec<&str> = it
                .depends_on
                .iter()
                .filter_map(|d| v.items.iter().find(|i| i.id == d.item))
                .filter(|i| !i.state.is_finished())
                .map(|i| i.key.as_str())
                .collect();
            if open.is_empty() {
                "Waits for a free slot".into()
            } else {
                format!("After {}", join_and(&open))
            }
        }
    }
}

fn join_and(v: &[&str]) -> String {
    match v.len() {
        0 => String::new(),
        1 => v[0].to_string(),
        _ => format!("{} and {}", v[..v.len() - 1].join(", "), v[v.len() - 1]),
    }
}

fn now_status(it: &Item, f: &Facts, top: &[ItemStuck]) -> String {
    if let Some(s) = top.iter().find(|s| s.item_id == it.id) {
        return format!("Stuck {}", human(f.now - s.since));
    }
    match it.state {
        ItemState::InReview => "In review".into(),
        ItemState::Failed => "Failed".into(),
        _ => it.status_line.clone(),
    }
}

/// Each runner's now and next: the cloud first, then each laptop that has
/// or will have this voyage's work, then people working by hand.
pub fn lanes(v: &Voyage, f: &Facts, top: &[ItemStuck]) -> Vec<Lane> {
    let open: Vec<&Item> = v.items.iter().filter(|i| !i.state.is_finished()).collect();
    let mut by: BTreeMap<(String, String), Vec<&Item>> = BTreeMap::new();
    for it in &open {
        by.entry(planned(v, it, f)).or_default().push(it);
    }
    let mut out = Vec::new();
    let fill = |lane: &mut Lane, items: &[&Item]| {
        for it in items.iter().filter(|i| is_now(i.state)) {
            lane.now.push(line(it, &now_status(it, f, top)));
        }
        for it in items.iter().filter(|i| is_next(i.state)).take(4) {
            lane.next.push(line(it, &next_reason(v, it)));
        }
        let ready = items.iter().any(|i| i.state == ItemState::Ready);
        if lane.now.is_empty() && !ready {
            lane.free_note = FREE_NOTE.into();
        }
    };
    // The cloud.
    let cloud_items = by
        .get(&("cloud".to_string(), String::new()))
        .cloned()
        .unwrap_or_default();
    let busy = cloud_items.iter().filter(|i| is_now(i.state)).count();
    let mut cloud = Lane {
        runner: Runner {
            kind: "cloud".into(),
            label: CLOUD.into(),
            user: String::new(),
            presence: String::new(),
        },
        capacity: format!("{busy} of {} slots", v.settings.parallel),
        now: vec![],
        next: vec![],
        free_note: String::new(),
        cloud_at: String::new(),
    };
    fill(&mut cloud, &cloud_items);
    out.push(cloud);
    // Laptops.
    let people_with_machine_work: BTreeSet<String> = by
        .keys()
        .filter(|(k, _)| k == "machine")
        .map(|(_, p)| p.clone())
        .collect();
    for m in &f.machines {
        let key = [m.person_name.clone(), m.person_id.clone()]
            .into_iter()
            .find(|p| people_with_machine_work.contains(p));
        let Some(person) = key else { continue };
        let items = by
            .get(&("machine".to_string(), person))
            .cloned()
            .unwrap_or_default();
        let busy = items.iter().filter(|i| is_now(i.state)).count() as u32;
        let presence = if m.online {
            "online"
        } else if m.last_seen > 0 {
            "asleep"
        } else {
            "offline"
        };
        let state_words = if m.paused {
            "paused".to_string()
        } else if m.online {
            "online".to_string()
        } else if m.last_seen > 0 {
            format!("asleep since {}", clock_text(m.last_seen, &f.tz))
        } else {
            "offline".to_string()
        };
        let mut lane = Lane {
            runner: Runner {
                kind: "machine".into(),
                label: m.label.clone(),
                user: m.person_id.clone(),
                presence: presence.into(),
            },
            capacity: format!("{busy} of {} · {state_words}", m.slots.max(1)),
            now: vec![],
            next: vec![],
            free_note: String::new(),
            cloud_at: String::new(),
        };
        fill(&mut lane, &items);
        if !m.online && m.cloud_at > 0 && !lane.next.is_empty() {
            lane.cloud_at = iso(m.cloud_at);
        }
        out.push(lane);
    }
    // People by hand.
    for ((kind, person), items) in &by {
        if kind != "person" || person.is_empty() {
            continue;
        }
        let mut lane = Lane {
            runner: Runner {
                kind: "person".into(),
                label: person.clone(),
                user: String::new(),
                presence: String::new(),
            },
            capacity: "by hand".into(),
            now: vec![],
            next: vec![],
            free_note: String::new(),
            cloud_at: String::new(),
        };
        fill(&mut lane, items);
        out.push(lane);
    }
    out
}

/// "Who's on it": one line per runner ("1 running · 1 stuck", "1 running ·
/// online", "1 to do").
pub fn on_it(v: &Voyage, lanes: &[Lane], top: &[ItemStuck]) -> Vec<(Runner, String)> {
    lanes
        .iter()
        .map(|l| {
            let keys: Vec<&str> = l
                .now
                .iter()
                .chain(l.next.iter())
                .filter_map(|s| s.split(" · ").next())
                .collect();
            let items: Vec<&Item> = v
                .items
                .iter()
                .filter(|i| keys.contains(&i.key.as_str()))
                .collect();
            let stuck = items
                .iter()
                .filter(|i| top.iter().any(|s| s.item_id == i.id))
                .count();
            let running = items.iter().filter(|i| is_now(i.state)).count()
                - stuck.min(items.iter().filter(|i| is_now(i.state)).count());
            let todo = items.iter().filter(|i| is_next(i.state)).count();
            let mut parts = Vec::new();
            if running > 0 {
                parts.push(format!("{running} running"));
            }
            if stuck > 0 {
                parts.push(format!("{stuck} stuck"));
            }
            if running == 0 && stuck == 0 {
                parts.push(if todo == 0 {
                    "nothing to do".to_string()
                } else {
                    format!("{todo} to do")
                });
            }
            if l.runner.kind == "machine" && !l.runner.presence.is_empty() {
                parts.push(l.runner.presence.clone());
            }
            (l.runner.clone(), parts.join(" · "))
        })
        .collect()
}

/// The line under the lanes: "At most 3 at once. 1 slot is free; the next
/// item waits on an order rule."
pub fn lanes_note(v: &Voyage) -> String {
    let p = v.settings.parallel as usize;
    let busy = v.items.iter().filter(|i| is_now(i.state)).count();
    let free = p.saturating_sub(busy);
    let head = format!("At most {p} at once.");
    if free == 0 {
        return format!("{head} Every slot is in use.");
    }
    let slots = plural(free, "slot is free", "slots are free");
    let ready = v.items.iter().any(|i| i.state == ItemState::Ready);
    let why = if ready {
        "the next item starts when a lane takes it"
    } else if v.items.iter().any(|i| i.state == ItemState::NeedsAnswer)
        && !v.items.iter().any(|i| i.state == ItemState::Waiting)
    {
        "the next item waits on an answer"
    } else if v.items.iter().any(|i| i.state == ItemState::Waiting) {
        "the next item waits on an order rule"
    } else {
        "nothing else is ready"
    };
    format!("{head} {slots}; {why}.")
}

// ── Since yesterday ─────────────────────────────────────────────────────────

/// When "since yesterday" starts: a day ago, or Friday's same time on a
/// Monday.
pub fn yesterday_from(now: i64) -> i64 {
    let back = match DateTime::<Utc>::from_timestamp(now, 0).map(|d| d.weekday()) {
        Some(Weekday::Mon) => 3,
        Some(Weekday::Sun) => 2,
        _ => 1,
    };
    now - back * DAY
}

/// The events since yesterday, newest first.
pub fn since_yesterday(events: &[Event], now: i64) -> Vec<Event> {
    let from = yesterday_from(now);
    let mut v: Vec<Event> = events
        .iter()
        .filter(|e| ts(&e.at) >= from && ts(&e.at) <= now)
        .cloned()
        .collect();
    v.sort_by_key(|e| std::cmp::Reverse(ts(&e.at)));
    v.truncate(SINCE_MAX);
    v
}

// ── Risks ───────────────────────────────────────────────────────────────────

fn ordered(v: &Voyage, a: &str, b: &str) -> bool {
    // A path either way through the voyage's own order.
    fn reaches(v: &Voyage, from: &str, to: &str, seen: &mut BTreeSet<String>) -> bool {
        if !seen.insert(from.to_string()) {
            return false;
        }
        let Some(it) = v.items.iter().find(|i| i.id == from) else {
            return false;
        };
        it.depends_on
            .iter()
            .any(|d| d.item == to || reaches(v, &d.item, to, seen))
    }
    reaches(v, a, b, &mut BTreeSet::new()) || reaches(v, b, a, &mut BTreeSet::new())
}

/// The risks register.
pub fn risks(v: &Voyage, f: &Facts) -> Vec<Risk> {
    let mut out = Vec::new();
    let open: Vec<&Item> = v.items.iter().filter(|i| !i.state.is_finished()).collect();
    // Shared files with no order between the items.
    let mut seen = BTreeSet::new();
    for (n, a) in open.iter().enumerate() {
        for b in open.iter().skip(n + 1) {
            let Some(file) = a.touches.iter().find(|t| b.touches.contains(t)) else {
                continue;
            };
            if ordered(v, &a.id, &b.id) || !seen.insert((a.id.clone(), b.id.clone())) {
                continue;
            }
            out.push(Risk {
                kind: "shared_files".into(),
                title: format!("{} and {} change the same file", a.key, b.key),
                text: format!(
                    "Both change {}. They never run at the same time; a rule makes the order clear.",
                    short_path(file)
                ),
                tone: "info".into(),
                action: Some(opt(
                    &format!("add_rule:{}:{}", a.id, b.id),
                    format!("{} first, then {}", a.key, b.key),
                )),
            });
        }
    }
    // Other voyages.
    let mut per_voyage: BTreeMap<&str, Vec<(&Item, &OtherItem, &str)>> = BTreeMap::new();
    for a in &open {
        for o in f
            .others
            .iter()
            .filter(|o| !o.finished && o.voyage_id != v.id)
        {
            if let Some(file) = a.touches.iter().find(|t| o.touches.contains(t)) {
                per_voyage
                    .entry(o.voyage_id.as_str())
                    .or_default()
                    .push((a, o, file));
            }
        }
    }
    for hits in per_voyage.values() {
        let (a, o, file) = hits[0];
        out.push(Risk {
            kind: "other_voyage".into(),
            title: format!("{} also changes these files", o.voyage_title),
            text: format!(
                "{} and {}'s {} both change {}{}. The later one waits at run time.",
                a.key,
                o.voyage_title,
                o.key,
                short_path(file),
                if hits.len() > 1 {
                    format!(", and {} more", plural(hits.len() - 1, "pair", "pairs"))
                } else {
                    String::new()
                }
            ),
            tone: "warn".into(),
            action: Some(opt(
                &format!("add_rule:{}:{}/{}", a.id, o.voyage_id, o.item_id),
                "Add the rule",
            )),
        });
    }
    // Open questions, with their default.
    for q in v.questions.iter().filter(|q| q.answer.is_none()) {
        let default = q
            .default_option
            .as_ref()
            .and_then(|d| q.options.iter().find(|o| &o.id == d));
        let (text, tone) = match (default, ts(&q.default_at)) {
            (Some(o), at) if at > 0 => (
                format!(
                    "Unanswered. CoderHelm takes \"{}\" on {}.",
                    o.label,
                    when_text(at, &f.tz)
                ),
                "info",
            ),
            _ => (
                "Unanswered, with no default: what it affects waits until someone answers.".into(),
                "warn",
            ),
        };
        out.push(Risk {
            kind: "open_question".into(),
            title: q.text.clone(),
            text,
            tone: tone.into(),
            action: Some(opt(&format!("answer:{}", q.id), "Answer")),
        });
    }
    // One person holding many items.
    let mut held: BTreeMap<&str, usize> = BTreeMap::new();
    for i in open.iter().filter(|i| !i.assignee.is_empty()) {
        *held.entry(i.assignee.as_str()).or_default() += 1;
    }
    if open.len() >= MANY_ITEMS {
        for (who, n) in &held {
            if *n >= MANY_ITEMS && *n * 2 > open.len() {
                out.push(Risk {
                    kind: "one_person".into(),
                    title: format!("{who} holds {n} of the {} open items", open.len()),
                    text: "When they are away, those items wait. Give some to someone else or to the cloud."
                        .into(),
                    tone: "warn".into(),
                    action: None,
                });
            }
        }
    }
    // Laptops often asleep.
    for m in &f.machines {
        let has_work = open.iter().any(|i| {
            let (k, p) = planned(v, i, f);
            k == "machine" && (p == m.person_name || p == m.person_id)
        });
        if has_work && m.fell_back_week >= OFTEN_ASLEEP {
            out.push(Risk {
                kind: "laptop_asleep".into(),
                title: format!("{} is often asleep", m.label),
                text: format!(
                    "{} of its runs moved to the cloud this week because it was asleep. Its items wait the team's set time first.",
                    m.fell_back_week
                ),
                tone: "info".into(),
                action: None,
            });
        }
    }
    out
}

fn short_path(p: &str) -> &str {
    p.rsplit('/').next().unwrap_or(p)
}

// ── Scope ───────────────────────────────────────────────────────────────────

fn day_month(s: &str) -> String {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.format("%-d %b").to_string())
        .unwrap_or_default()
}

/// Items at the start against now, each change dated and attributed.
pub fn scope(v: &Voyage, decisions: &[Decision], at_start: u32) -> Scope {
    let now = v
        .items
        .iter()
        .filter(|i| i.state != ItemState::Dropped && i.state != ItemState::Draft)
        .count() as u32;
    let started = ts(&v.started_at);
    let mut changes = Vec::new();
    let mut ds: Vec<&Decision> = decisions
        .iter()
        .filter(|d| {
            matches!(
                d.kind,
                DecisionKind::Split
                    | DecisionKind::Merge
                    | DecisionKind::Scope
                    | DecisionKind::Drop
            ) && (started == 0 || ts(&d.at) >= started)
        })
        .collect();
    ds.sort_by_key(|d| ts(&d.at));
    for d in ds {
        let sign = match d.kind {
            DecisionKind::Split => "+1 split",
            DecisionKind::Merge => "-1 merged into another",
            DecisionKind::Drop => "-1 dropped",
            _ => "Scope changed",
        };
        let by = if d.approved_by.is_empty() || d.approved_by == d.by_name {
            format!("by {}", d.by_name)
        } else {
            format!("by {}, approved by {}", d.by_name, d.approved_by)
        };
        changes.push(format!("{sign} on {} {by}", day_month(&d.at)));
    }
    let proposed = proposals(v);
    if !proposed.is_empty() {
        let from_spec = proposed
            .iter()
            .filter(|i| i.origin == "spec_update")
            .count();
        changes.push(if from_spec == proposed.len() {
            format!(
                "{} from the spec update, waiting for your OK",
                plural(proposed.len(), "proposed", "proposed")
            )
        } else {
            format!(
                "{} waiting for your OK",
                plural(proposed.len(), "proposed item", "proposed items")
            )
        });
    }
    Scope {
        at_start: if at_start == 0 {
            v.scope.at_start
        } else {
            at_start
        },
        now,
        changes,
        proposal_waiting: !proposed.is_empty() || v.scope.proposal_waiting,
    }
}

// ── Status ──────────────────────────────────────────────────────────────────

/// The headline: the owner's overrule when they wrote one (`health_note`),
/// else the computed one.
pub fn status(v: &Voyage, f: &Forecast) -> (Health, String) {
    if !v.health_note.is_empty() {
        return (v.health, v.health_note.clone());
    }
    (crate::voyage_forecast::health(v.state, f), String::new())
}

// ── The capacity strip ──────────────────────────────────────────────────────

/// One tile of the strip: `(kind, label, value, of, text, tone)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tile {
    pub kind: String,
    pub label: String,
    pub value: String,
    pub of: String,
    pub text: String,
    pub tone: String,
}

/// The strip's inputs.
#[derive(Debug, Clone, Default)]
pub struct Room {
    /// Voyage items running in the cloud now, across voyages.
    pub cloud_running: u32,
    /// The team's cloud limit, when one is set; else the voyages' limits
    /// added up are shown.
    pub cloud_limit: Option<u32>,
    pub voyage_limits: u32,
    pub machines: Vec<Machine>,
    /// Open items per assignee (names), across running voyages.
    pub held: BTreeMap<String, u32>,
    /// People who could take items (members on the running voyages).
    pub people: BTreeSet<String>,
    pub tokens_week: u64,
    pub laptop_tokens_week: u64,
    pub voyages: u32,
    pub tz: String,
}

pub fn capacity(r: &Room) -> Vec<Tile> {
    let mut out = Vec::new();
    let (of, text) = match r.cloud_limit {
        Some(l) => (l, format!("Team limit {l} at once")),
        None => (
            r.voyage_limits,
            format!("The voyages' limits add up to {} at once", r.voyage_limits),
        ),
    };
    out.push(Tile {
        kind: "cloud".into(),
        label: CLOUD.into(),
        value: r.cloud_running.to_string(),
        of: format!("of {of}"),
        text,
        tone: if of > 0 && r.cloud_running >= of {
            "warn".into()
        } else {
            "good".into()
        },
    });
    for m in &r.machines {
        let busy = m.slots.saturating_sub(m.free_slots);
        let (text, tone) = if m.paused {
            ("Paused".to_string(), "muted")
        } else if m.online {
            (
                format!(
                    "Online · {}",
                    plural(m.free_slots as usize, "slot free", "slots free")
                ),
                "good",
            )
        } else if m.last_seen > 0 {
            (
                format!("Asleep since {}", clock_text(m.last_seen, &r.tz)),
                "muted",
            )
        } else {
            ("Offline".to_string(), "muted")
        };
        out.push(Tile {
            kind: "machine".into(),
            label: m.label.clone(),
            value: if m.online { busy } else { 0 }.to_string(),
            of: format!("of {}", m.slots.max(1)),
            text,
            tone: tone.into(),
        });
    }
    let busy_people = r.held.values().filter(|n| **n > 0).count();
    let mut held: Vec<(&String, &u32)> = r.held.iter().collect();
    held.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
    let first = |n: &str| n.split_whitespace().next().unwrap_or(n).to_string();
    let text = match held.as_slice() {
        [] => "Nobody holds an item".to_string(),
        [(a, n)] => format!("{} has {}", first(a), plural(**n as usize, "item", "items")),
        [(a, n), rest @ ..] => format!(
            "{} has {}, {}",
            first(a),
            plural(**n as usize, "item", "items"),
            rest.iter()
                .map(|(p, n)| format!("{} {n}", first(p)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    out.push(Tile {
        kind: "people".into(),
        label: "People".into(),
        value: busy_people.to_string(),
        of: format!("of {}", r.people.len().max(busy_people)),
        text,
        tone: "good".into(),
    });
    out.push(Tile {
        kind: "tokens".into(),
        label: "Tokens this week".into(),
        value: tokens_text(r.tokens_week),
        of: String::new(),
        text: format!(
            "Across {}{}",
            plural(r.voyages as usize, "voyage", "voyages"),
            if r.laptop_tokens_week > 0 {
                format!(" · {} on laptops", tokens_text(r.laptop_tokens_week))
            } else {
                String::new()
            }
        ),
        tone: "good".into(),
    });
    out
}

// ── For you, nudges and notifications ───────────────────────────────────────

/// Whether a needs-you card is the viewer's: the person it waits on, by
/// name, or the owner when it waits on nobody named.
pub fn is_for(v: &Voyage, n: &NeedsYou, viewer_id: &str, viewer_name: &str) -> bool {
    let named = !n.waits_on.is_empty();
    (named && !viewer_name.is_empty() && n.waits_on.eq_ignore_ascii_case(viewer_name))
        || (!named && v.owner == viewer_id)
        || (n.waits_on == v.owner_name && v.owner == viewer_id)
}

/// The viewer's voyage cards for For you, in its item shape (the same keys
/// `foryou_signals::course_items` writes).
pub fn foryou_items(
    v: &Voyage,
    needs: &[NeedsYou],
    viewer_id: &str,
    viewer_name: &str,
    app: &str,
) -> Vec<Value> {
    let href = format!("{}/voyages/detail?id={}", app.trim_end_matches('/'), v.id);
    needs
        .iter()
        .filter(|n| is_for(v, n, viewer_id, viewer_name))
        .map(|n| {
            let label = match n.kind.as_str() {
                "question" => "Question in a voyage",
                "approve_plan" => "Plan to approve",
                "stuck" => "Stuck in a voyage",
                "end_check" => "Milestone check",
                "budget" => "Voyage budget reached",
                "conflict" => "Tracker conflict",
                "scope_proposal" => "Scope proposal",
                "accept" => "Given to you",
                "declined" => "Declined in a voyage",
                "accept_waiting" => "Waits for a yes",
                _ => "Voyage",
            };
            let group = if n.kind == "stuck" { "fix" } else { "asks" };
            let first = n.actions.first();
            let item_href = if n.item_id.is_empty() {
                href.clone()
            } else {
                format!("{href}&item={}", n.item_id)
            };
            json!({
                "key": format!("voyage:{}:{}:{}{}", v.id, n.kind, n.item_id, n.question_id),
                "group": group,
                "kind": format!("voyage_{}", n.kind),
                "label": label,
                "where": v.title,
                "title": if n.item_key.is_empty() { n.title.clone() } else { format!("{}: {}", n.item_key, n.title) },
                "why": n.text,
                "since": Value::Null,
                "when": n.when,
                "who": Value::Null,
                "by_coderhelm": false,
                "action": {"label": first.map(|a| a.label.clone()).unwrap_or_else(|| "Open the voyage".into()), "href": item_href},
                "more": [],
                "href": item_href,
                "ticket": n.item_key,
                "voyage": v.id,
                "on_it": Value::Null,
            })
        })
        .collect()
}

/// The claim key of a nudge: one per person per day per voyage.
pub fn nudge_key(voyage_id: &str, person: &str, local_date: &str) -> String {
    format!(
        "VOYAGE_NUDGE#{voyage_id}#{}#{local_date}",
        person.to_ascii_lowercase()
    )
}

/// The nudge's words: the item and the wait, never a figure in dollars.
pub fn nudge_text(v: &Voyage, n: &NeedsYou) -> String {
    let what = match n.kind.as_str() {
        "question" => "waits for your answer",
        "approve_plan" => "waits for your yes on its plan",
        "stuck" => "is stuck and waits for you",
        "end_check" => "waits for you to look at the milestone check",
        _ => "waits for you",
    };
    let since = n
        .when
        .trim_start_matches("asked ")
        .trim_start_matches("stuck ")
        .to_string();
    let key = if n.item_key.is_empty() {
        "An item".to_string()
    } else {
        n.item_key.clone()
    };
    if since.is_empty() {
        format!("{key} in {} {what}.", v.title)
    } else {
        format!("{key} in {} {what} ({since}).", v.title)
    }
}

/// The moments that notify at once. Progress never does.
pub const MOMENTS: &[&str] = &[
    "question",
    "approve_plan",
    "stuck_longest_chain",
    "end_check_failed",
    "budget",
    "conflict",
];

/// The fixed phrase a lock screen or a desktop notification shows, beside
/// the voyage's name and nothing else.
pub fn lock_phrase(moment: &str) -> &'static str {
    match moment {
        "question" => "A question needs your answer",
        "approve_plan" => "A plan waits for your yes",
        "stuck_longest_chain" => "An item is stuck",
        "end_check_failed" => "A milestone check failed",
        "budget" => "The token budget is reached",
        "conflict" => "A tracker change needs a look",
        _ => "Something needs you",
    }
}

/// `(title, body)` for a lock screen: the voyage's name and a fixed phrase.
pub fn lock_screen(v: &Voyage, moment: &str) -> (String, String) {
    (v.title.clone(), lock_phrase(moment).to_string())
}

/// One notification for one moment: what fires now, each with its claim
/// key (so the same moment never fires twice). `chain` is the forecast's
/// longest chain of open items.
pub fn moments(
    v: &Voyage,
    needs: &[NeedsYou],
    top: &[ItemStuck],
    chain: &[String],
) -> Vec<(String, String, &'static str)> {
    let mut out = Vec::new();
    for n in needs {
        let moment = match n.kind.as_str() {
            "question" => "question",
            "approve_plan" => "approve_plan",
            "stuck" if chain.contains(&n.item_id) => "stuck_longest_chain",
            "end_check" if n.title.ends_with("failed") => "end_check_failed",
            "budget" => "budget",
            "conflict" => "conflict",
            _ => continue,
        };
        let since = top
            .iter()
            .find(|s| s.item_id == n.item_id && moment == "stuck_longest_chain")
            .map(|s| s.since.to_string())
            .unwrap_or_default();
        let key = format!(
            "VOYAGE_MOMENT#{}#{moment}#{}{}#{since}",
            v.id, n.item_id, n.question_id
        );
        out.push((key, n.item_key.clone(), moment));
    }
    out
}

/// The Slack or Teams message for a moment: the voyage's name, a fixed
/// phrase, the item key and a link. No titles of code, no figures.
pub fn chat_message(v: &Voyage, item_key: &str, moment: &str, link: &str) -> String {
    let phrase = lock_phrase(moment);
    let text = if item_key.is_empty() {
        format!("{}: {phrase}.", v.title)
    } else {
        format!("{}: {phrase} ({item_key}).", v.title)
    };
    if link.is_empty() {
        text
    } else {
        format!("{text} {link}")
    }
}

/// The Slack or Teams card for a moment (the team's existing webhooks):
/// the voyage's name, the fixed phrase, the item key and one button. Never
/// on progress, never a figure.
pub fn chat_card(v: &Voyage, item_key: &str, moment: &str, link: &str) -> crate::notify::Message {
    use crate::notify::{Block, Button, Message, Size, Spacing, Text, Tone};
    let phrase = lock_phrase(moment);
    let mut blocks = vec![Block::Text(Text::new(&v.title).bold().size(Size::Large))];
    blocks.push(Block::Text(
        Text::new(if item_key.is_empty() {
            phrase.to_string()
        } else {
            format!("{phrase}: {item_key}")
        })
        .color(Tone::Warning)
        .spacing(Spacing::Small),
    ));
    Message {
        summary: chat_message(v, item_key, moment, ""),
        blocks,
        buttons: vec![Button::new("Open the voyage", link)],
        full_width: false,
    }
}

// ── The daily digest ────────────────────────────────────────────────────────

/// The daily digest's parameters for the `voyage_digest` template.
#[allow(clippy::too_many_arguments)]
pub fn digest_params(
    v: &Voyage,
    f: &Facts,
    needs: &[NeedsYou],
    top: &[ItemStuck],
    since: &[Event],
    link: &str,
    settings: &str,
    unsubscribe: &str,
    reason: &str,
) -> serde_json::Map<String, Value> {
    use crate::mail::templates::{fit, LIST_MAX};
    use crate::voyage_forecast::long_date;
    let date = |s: &str| chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok();
    let today = DateTime::<Utc>::from_timestamp(f.now, 0)
        .map(|d| match f.tz.parse::<chrono_tz::Tz>() {
            Ok(z) => d.with_timezone(&z).date_naive(),
            Err(_) => d.date_naive(),
        })
        .unwrap_or_default();
    let fc = &v.forecast;
    let mut m = json!({
        "voyage": fit(&v.title, 120),
        "date": long_date(today),
        "likely": date(&fc.likely).map(long_date).unwrap_or_else(|| "Not started yet".into()),
        "p80": date(&fc.p80).map(long_date).unwrap_or_default(),
        "merged": fc.merged,
        "total": fc.total,
        "tokens": tokens_text(v.tokens),
        "tokens_yesterday": tokens_text(f.tokens_yesterday),
        "link": link,
        "settings": settings,
        "unsubscribe": unsubscribe,
        "reason": reason,
    });
    if !fc.moved.is_empty() {
        m["moved"] = json!(fit(&fc.moved, 200));
    }
    if f.budget > 0 {
        m["budget"] = json!(tokens_text(f.budget));
    }
    if v.laptop_tokens > 0 {
        m["laptop_tokens"] = json!(tokens_text(v.laptop_tokens));
    }
    let asks: Vec<&NeedsYou> = needs.iter().filter(|n| n.kind != "stuck").collect();
    m["needs"] = json!(asks.len());
    for (k, n) in asks.iter().take(LIST_MAX).enumerate() {
        let k = k + 1;
        let title = if n.item_key.is_empty() {
            n.title.clone()
        } else {
            format!("{}: {}", n.item_key, lower_first(&n.title))
        };
        m[format!("need{k}_title")] = json!(fit(&title, 200));
        m[format!("need{k}_link")] = json!(link);
        let note = match n.kind.as_str() {
            "question" => n
                .text
                .split_once("If nobody answers by ")
                .map(|(_, rest)| format!("If nobody answers by {rest}"))
                .unwrap_or_default(),
            _ => n.text.clone(),
        };
        if !note.is_empty() {
            m[format!("need{k}_note")] = json!(fit(&note, 300));
        }
    }
    m["stuck"] = json!(top.len());
    for (k, s) in top.iter().take(LIST_MAX).enumerate() {
        let k = k + 1;
        let it = v.items.iter().find(|i| i.id == s.item_id);
        let title = it
            .map(|i| format!("{} {}", i.key, i.title))
            .unwrap_or_else(|| s.key.clone());
        let waiting = it.map(|i| dependents(v, &i.id).len()).unwrap_or(0);
        m[format!("stuck{k}_title")] = json!(fit(&title, 200));
        m[format!("stuck{k}_link")] = json!(link);
        m[format!("stuck{k}_note")] = json!(fit(
            &format!(
                "{}: {}{}",
                human(f.now - s.since),
                lower_first(s.reason.trim_end_matches('.')),
                match waiting {
                    0 => ".".to_string(),
                    1 => ". 1 item waits on it.".to_string(),
                    n => format!(". {n} items wait on it."),
                }
            ),
            300
        ));
    }
    m["since"] = json!(since.len());
    for (k, e) in since.iter().take(LIST_MAX).enumerate() {
        let k = k + 1;
        let what = match e.kind.as_str() {
            "merged" => "Merged",
            "started" => "Started",
            "stuck" => "Stuck",
            "spec_updated" => "Spec updated",
            "forecast_moved" => "Forecast moved",
            "answered" => "Answered",
            "approved" => "Approved",
            "failed" => "Failed",
            "milestone_checked" => "Milestone checked",
            "milestone_failed" => "Milestone check failed",
            _ => "Changed",
        };
        let on = e
            .runner
            .as_ref()
            .filter(|r| r.kind == "machine")
            .map(|r| format!(", on {}", r.label))
            .unwrap_or_default();
        m[format!("since{k}_title")] = json!(fit(&format!("{what}: {}{on}", e.title), 200));
        m[format!("since{k}_link")] = json!(link);
    }
    m.as_object().cloned().unwrap_or_default()
}

/// How many hours after its hour a voyage's email may still go. A voyage
/// started in the afternoon has its first one the next morning, never at
/// once.
const MAIL_WINDOW_HOURS: u32 = 2;

fn in_mail_window(at: u8, hour: u32) -> bool {
    (at as u32..at as u32 + MAIL_WINDOW_HOURS).contains(&hour)
}

/// Whether today's digest is worth an email: something waits on a person,
/// or is stuck. Progress is on the voyage's page and in the weekly summary.
pub fn worth_a_digest(needs: &[NeedsYou], top: &[ItemStuck]) -> bool {
    !needs.is_empty() || !top.is_empty()
}

/// The digest is due: on, just after its hour in the team's zone, not sent
/// on that local date yet.
pub fn digest_due(hour: Option<u8>, tz: &str, last_sent: &str, now: i64) -> bool {
    let Some(h) = hour else { return false };
    let Some(d) = DateTime::<Utc>::from_timestamp(now, 0) else {
        return false;
    };
    let (date, hr) = match tz.parse::<chrono_tz::Tz>() {
        Ok(z) => {
            let l = d.with_timezone(&z);
            (l.format("%Y-%m-%d").to_string(), chrono::Timelike::hour(&l))
        }
        Err(_) => (d.format("%Y-%m-%d").to_string(), chrono::Timelike::hour(&d)),
    };
    in_mail_window(h, hr) && last_sent != date
}

/// Who gets the daily digest: `digest_to`, else the owner.
pub fn digest_to(v: &Voyage) -> Vec<String> {
    if v.settings.digest_to.is_empty() {
        vec![v.owner.clone()]
    } else {
        v.settings.digest_to.clone()
    }
}

/// Where a person's "no voyage digests" choice is kept on the settings
/// table: written by the digest's unsubscribe link, read before sending.
pub fn digest_off_sk(user: &str) -> String {
    format!("VOYAGE_DIGEST_OFF#{user}")
}

/// Who gets today's digest: [`digest_to`] less those who turned it off.
pub fn digest_recipients(v: &Voyage, off: &BTreeSet<String>) -> Vec<String> {
    digest_to(v)
        .into_iter()
        .filter(|p| !off.contains(p))
        .collect()
}

/// Everyone on the voyage, for the weekly summary: the owner, the digest
/// list and every assignee (by name; the caller matches names to members).
pub fn weekly_people(v: &Voyage) -> (Vec<String>, Vec<String>) {
    let mut ids: Vec<String> = digest_to(v);
    if !ids.contains(&v.owner) {
        ids.push(v.owner.clone());
    }
    let mut names: Vec<String> = v
        .items
        .iter()
        .map(|i| i.assignee.clone())
        .filter(|a| !a.is_empty())
        .collect();
    names.sort();
    names.dedup();
    (ids, names)
}

/// What the voyage's "digest sent" mark keeps after a send: today when an
/// email went (or there was no one to send to), else the mark it had, so the
/// next tick sends today's digest again.
pub fn digest_mark(previous: &str, today: &str, sent: usize, recipients: usize) -> String {
    if recipients > 0 && sent == 0 {
        previous.to_string()
    } else {
        today.to_string()
    }
}

/// The weekly summary's lines for one voyage (in the team's weekly email):
/// progress, the forecast, and what waits.
pub fn weekly_lines(v: &Voyage, needs: &[NeedsYou]) -> Vec<String> {
    let f = &v.forecast;
    let (a, b) = crate::voyage_forecast::list_text(f);
    let mut out = vec![format!(
        "{}: {} of {} merged. {}{}.",
        v.title,
        f.merged,
        f.total,
        a,
        if b.is_empty() {
            String::new()
        } else {
            format!(", {}", lower_first(&b))
        }
    )];
    if !needs.is_empty() {
        out.push(format!(
            "{} {} waiting on someone.",
            v.title,
            plural(needs.len(), "thing is", "things are")
        ));
    }
    out
}

/// The weekly summary is due: on, a Monday in the team's zone, just after
/// the digest hour (9 when the daily digest is off), and not sent this week.
/// Returns the week's key ("2026-W51") to mark it sent.
pub fn weekly_due(v: &Voyage, tz: &str, last_week: &str, now: i64) -> Option<String> {
    if !v.settings.weekly {
        return None;
    }
    let d = DateTime::<Utc>::from_timestamp(now, 0)?;
    let (wd, hr, week) = match tz.parse::<chrono_tz::Tz>() {
        Ok(z) => {
            let l = d.with_timezone(&z);
            (l.weekday(), chrono::Timelike::hour(&l), l.iso_week())
        }
        Err(_) => (d.weekday(), chrono::Timelike::hour(&d), d.iso_week()),
    };
    let key = format!("{}-W{:02}", week.year(), week.week());
    let at = v.settings.digest_hour.unwrap_or(9);
    (wd == Weekday::Mon && in_mail_window(at, hr) && last_week != key).then_some(key)
}

/// The weekly summary's parameters for the `voyage_weekly` template: the
/// forecast, what waits on someone, and what merged in the last seven days.
#[allow(clippy::too_many_arguments)]
pub fn weekly_params(
    v: &Voyage,
    needs: &[NeedsYou],
    events: &[Event],
    now: i64,
    tz: &str,
    link: &str,
    settings: &str,
    unsubscribe: &str,
) -> serde_json::Map<String, Value> {
    use crate::mail::templates::{fit, LIST_MAX};
    use crate::voyage_forecast::long_date;
    let date = |s: &str| chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok();
    let fc = &v.forecast;
    let merged: Vec<&Event> = events
        .iter()
        .filter(|e| e.kind == "merged" && ts(&e.at) >= now - 7 * DAY && ts(&e.at) <= now)
        .collect();
    let mut m = json!({
        "voyage": fit(&v.title, 120),
        "week": format!("The week to {}", long_date(local_date(now, tz))),
        "likely": date(&fc.likely).map(long_date).unwrap_or_else(|| "Not started yet".into()),
        "merged": fc.merged,
        "total": fc.total,
        "merged_week": merged.len(),
        "needs": needs.len(),
        "link": link,
        "settings": settings,
        "unsubscribe": unsubscribe,
    });
    if let Some(p) = date(&fc.p80) {
        m["p80"] = json!(long_date(p));
    }
    for (k, n) in needs.iter().take(LIST_MAX).enumerate() {
        let k = k + 1;
        let title = if n.item_key.is_empty() {
            n.title.clone()
        } else {
            format!("{}: {}", n.item_key, lower_first(&n.title))
        };
        m[format!("need{k}_title")] = json!(fit(&title, 200));
        m[format!("need{k}_link")] = json!(link);
        if !n.waits_on.is_empty() {
            m[format!("need{k}_note")] = json!(fit(&format!("Waits on {}", n.waits_on), 300));
        }
    }
    for (k, e) in merged.iter().take(LIST_MAX).enumerate() {
        let k = k + 1;
        m[format!("merged{k}_title")] = json!(fit(&e.title, 200));
        m[format!("merged{k}_link")] = json!(link);
    }
    m.as_object().cloned().unwrap_or_default()
}

// ── Learning when a voyage ends ─────────────────────────────────────────────

/// How good the breakdown was, scored when the voyage ends.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BreakdownQuality {
    pub voyage_id: String,
    pub items: u32,
    pub re_splits: u32,
    /// Items merged into another after Create.
    pub merged_after_creation: u32,
    pub reverted: u32,
    /// Items added along the way that cover something the spec already had.
    pub added_spec_had: u32,
    /// Questions answered in words ("something else").
    pub something_else: u32,
    /// Working days between the first forecast's likely date and the end;
    /// later is positive.
    pub forecast_error_days: i32,
    pub done_at: String,
}

impl BreakdownQuality {
    /// Clean: no re-splits, nothing merged together, nothing reverted.
    pub fn clean(&self) -> bool {
        self.re_splits == 0 && self.merged_after_creation == 0 && self.reverted == 0
    }

    /// One plain line for the list and Learning ("6 items, 1 re-split, 0
    /// reverted").
    pub fn line(&self) -> String {
        format!(
            "{}, {} re-split, {} reverted",
            plural(self.items as usize, "item", "items"),
            self.re_splits,
            self.reverted
        )
    }

    /// "2 days later than first forecast", "on the forecast day".
    pub fn forecast_line(&self) -> String {
        match self.forecast_error_days {
            0 => "on the forecast day".into(),
            d if d > 0 => format!(
                "{} later than first forecast",
                plural(d as usize, "day", "days")
            ),
            d => format!(
                "{} earlier than first forecast",
                plural((-d) as usize, "day", "days")
            ),
        }
    }

    /// The lesson the planner reads, when there is one to learn.
    pub fn lesson(&self) -> Option<String> {
        if self.items == 0 {
            return None;
        }
        let share = |n: u32| n as f64 / self.items as f64;
        if share(self.re_splits) >= 0.2 {
            Some(format!(
                "In this team's last voyage {} of {} items were split again after Create: draft smaller items.",
                self.re_splits, self.items
            ))
        } else if share(self.added_spec_had) >= 0.15 {
            Some(format!(
                "{} items were added later for things the spec already said: read the spec's every section before drafting.",
                self.added_spec_had
            ))
        } else if share(self.merged_after_creation) >= 0.2 {
            Some(format!(
                "{} items were merged into others after Create: this team prefers fewer, larger items.",
                self.merged_after_creation
            ))
        } else {
            None
        }
    }
}

/// Breakdown-quality records live at `VOYAGE_QUALITY#<voyage>` on the
/// settings table (`data`: the record as JSON, `lesson`: what it teaches).
pub const QUALITY_PREFIX: &str = "VOYAGE_QUALITY#";

/// The breakdown-quality record of a finished voyage.
pub fn breakdown_quality(
    v: &Voyage,
    decisions: &[Decision],
    first_likely: Option<chrono::NaiveDate>,
    done: chrono::NaiveDate,
    quiet: &BTreeSet<chrono::NaiveDate>,
) -> BreakdownQuality {
    let started = ts(&v.started_at);
    let after = |d: &&Decision| started == 0 || ts(&d.at) >= started;
    let count = |k: DecisionKind| {
        decisions
            .iter()
            .filter(|d| d.kind == k)
            .filter(after)
            .count() as u32
    };
    let added_spec_had = v
        .items
        .iter()
        .filter(|i| {
            i.origin != "breakdown"
                && i.origin != "spec_update"
                && ts(&i.added_at) >= started
                && started > 0
                && i.covers.iter().any(|r| {
                    v.requirements.iter().any(|q| {
                        &q.id == r
                            && v.sources
                                .iter()
                                .any(|s| s.id == q.source_id && ts(&s.added_at) <= started)
                    })
                })
        })
        .count() as u32;
    let error = match first_likely {
        Some(f) if done > f => {
            crate::voyage_forecast::working_between(f + chrono::Duration::days(1), done, quiet)
                as i32
        }
        Some(f) if done < f => {
            -(crate::voyage_forecast::working_between(done + chrono::Duration::days(1), f, quiet)
                as i32)
        }
        _ => 0,
    };
    BreakdownQuality {
        voyage_id: v.id.clone(),
        items: v
            .items
            .iter()
            .filter(|i| i.state != ItemState::Dropped)
            .count() as u32,
        re_splits: count(DecisionKind::Split),
        merged_after_creation: count(DecisionKind::Merge),
        reverted: v
            .items
            .iter()
            .filter(|i| i.state == ItemState::Reverted)
            .count() as u32
            + decisions
                .iter()
                .filter(|d| d.kind == DecisionKind::Replan && d.text.contains("reverted"))
                .count() as u32,
        added_spec_had,
        something_else: v
            .questions
            .iter()
            .filter(|q| q.answer.as_deref() == Some("text"))
            .count() as u32,
        forecast_error_days: error,
        done_at: done.to_string(),
    }
}

/// The parallel room the next voyage earns from this team's finished
/// voyages (newest first): clean voyages earn one more at once, messy ones
/// one fewer, between 1 and 6. Shown as it is ("next voyage: 3 at once,
/// earned"); never put in a prompt as a threat.
pub fn earned_parallel(history: &[BreakdownQuality], base: u8) -> (u8, String) {
    let recent = &history[..history.len().min(3)];
    if recent.is_empty() {
        return (
            base,
            format!("Next voyage: {base} at once, the team's default until a voyage ends."),
        );
    }
    let clean = recent.iter().filter(|q| q.clean()).count();
    let messy = recent
        .iter()
        .filter(|q| q.items > 0 && (q.re_splits + q.reverted) as f64 / q.items as f64 >= 0.25)
        .count();
    let n = if clean == recent.len() {
        base.saturating_add(1)
    } else if messy * 2 > recent.len() {
        base.saturating_sub(1)
    } else {
        base
    }
    .clamp(1, 6);
    let why = if n > base {
        format!(
            "earned: the last {} merged clean, with no re-splits",
            plural(recent.len(), "voyage", "voyages")
        )
    } else if n < base {
        "smaller items and more gates after re-splits and reverts".to_string()
    } else {
        "as before".to_string()
    };
    (n, format!("Next voyage: {n} at once, {why}."))
}

/// The milestone a item is in, for words.
pub fn milestone_of<'a>(v: &'a Voyage, it: &Item) -> Option<&'a Milestone> {
    v.milestones.iter().find(|m| m.id == it.milestone_id)
}

/// Every hour of the voyage's events is counted in the team's zone; the
/// digest says "yesterday" for the day before the local date.
pub fn hours(n: i64) -> i64 {
    n * HOUR
}

#[cfg(test)]
mod tests;
