//! The Navigator page as data: stages, waves, the forecast and the answer the
//! routes, the MCP tools and Chat all give.
//!
//! Pure: everything it needs is in [`Input`], which the gateway fills from
//! Jira, the runs, the pull request records, the order rules and the deploy
//! facts of one team. What reads the code (inferred order, stuck work,
//! suggestions) comes in through [`CourseBrain`]. Nothing here is guessed:
//! what can't be told is `unknown`, with the reason.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::{json, Value};

use crate::course_model::{
    AssigneeFact, AssigneeKind, CourseBrain, CourseFacts, CycleTime, DeployFact, Evidence,
    ItemFact, PlanFact, PrFact, RuleFact, RuleKind, RunFact, Stage, Stuck, SuggestedAction,
    Suggestion,
};
use crate::order_rules::{self, Blocker, Ctx, ItemState, Rule, Source, Tri};

/// A Jira issue as the Jira app sent it.
#[derive(Debug, Clone, Default)]
pub struct RawItem {
    pub key: String,
    pub title: String,
    pub status: String,
    /// `new`, `indeterminate` or `done`.
    pub category: String,
    pub assignee_id: String,
    pub assignee_name: String,
    pub description_len: u32,
    /// When it entered its status, 0 when Jira's changelog didn't say.
    pub status_since: i64,
    pub points: Option<f64>,
    pub blocks: Vec<String>,
    pub blocked_by: Vec<String>,
    /// When it was put in its sprint, 0 when Jira's changelog didn't say.
    pub joined_at: i64,
}

/// One of the team's runs, as far as Navigator reads it.
#[derive(Debug, Clone, Default)]
pub struct RunIn {
    pub ticket: String,
    pub fact: RunFact,
    pub repo: String,
    pub pr_number: u64,
    pub pr_outcome: String,
    pub created_at: i64,
    pub merged_at: i64,
}

/// A pull request of the team and the tickets its title and branch name.
#[derive(Debug, Clone)]
pub struct PrIn {
    pub fact: PrFact,
    pub tickets: Vec<String>,
    pub ready_at: i64,
}

#[derive(Debug, Clone, Default)]
pub struct Board {
    pub id: String,
    pub name: String,
    /// `scrum` or `kanban`.
    pub kind: String,
}

#[derive(Debug, Clone, Default)]
pub struct SprintMeta {
    pub id: String,
    pub name: String,
    pub start: i64,
    pub end: i64,
}

/// Everything one overview is built from.
#[derive(Debug, Clone, Default)]
pub struct Input {
    pub team_id: String,
    pub board: Board,
    pub sprint: Option<SprintMeta>,
    pub site: String,
    pub read_at: i64,
    pub raw: Vec<RawItem>,
    pub runs: Vec<RunIn>,
    pub prs: Vec<PrIn>,
    pub states: HashMap<String, ItemState>,
    pub rules: Vec<Rule>,
    /// Who a ticket was given to CoderHelm by (the person), by key.
    pub given: BTreeMap<String, String>,
    /// Dismissed suggestions: id and the fingerprint they were dismissed at.
    pub dismissed: Vec<(String, String)>,
    /// What could not be read, in words.
    pub unknowns: Vec<String>,
    /// The repositories each ticket's deploys are in, for the unknown notes.
    pub history_days: i64,
    /// Tickets whose run's plan has been read for what it adds and uses
    /// (`course_facts`), with the number of questions it still asks.
    pub plans_read: BTreeMap<String, u32>,
    /// What the team finished in its last closed sprints, from Jira's own
    /// record (`None`: not read, the forecast then says so).
    pub pace: Option<Vec<crate::course_pace::PastSprint>>,
    /// How many unfinished tickets the whole sprint holds, when `raw` is only
    /// a part of it (a person's own view); 0 when `raw` is all of it.
    pub sprint_open: usize,
    /// The team's merged pull requests by the ticket they name, and how far
    /// back they reach (unix seconds).
    pub merged: BTreeMap<String, crate::course_pace::Merged>,
    pub merged_from: i64,
    /// Whose own view this is: their own finishes are the forecast then. Never
    /// set for the team's view, and never anyone but the viewer.
    pub person: Option<crate::course_pace::Person>,
    /// The sprint's finished tickets aren't here yet: what is done isn't
    /// known then, so neither a count of it nor a forecast is given.
    pub done_missing: bool,
}

// ── Stage ───────────────────────────────────────────────────────────────────

/// The stage of one ticket, from its pull requests, its runs, its state and
/// its status in Jira ([`crate::ticket_stage`], which For you reads too).
pub fn stage_of(
    category: &str,
    status: &str,
    runs: &[&RunIn],
    prs: &[&PrIn],
    st: Option<&ItemState>,
) -> Stage {
    let pr = |s: &str| prs.iter().any(|p| p.fact.state == s);
    let newest = runs.first().map(|r| r.fact.state.as_str());
    crate::ticket_stage::stage_of(
        category,
        status,
        crate::ticket_stage::Work {
            pr_open: pr("open"),
            pr_draft: pr("draft"),
            pr_merged: pr("merged") || runs.iter().any(|r| r.pr_outcome == "merged"),
            in_production: st.is_some_and(|s| s.in_production.is_yes()),
            run_ready: newest == Some("awaiting_change"),
            run_active: newest.is_some_and(crate::ticket_stage::run_is_active),
        },
    )
}

// ── Facts for the brain ─────────────────────────────────────────────────────

fn rule_fact(r: &Rule, met: bool) -> RuleFact {
    RuleFact {
        id: r.id.clone(),
        subject: r.subject_key.clone(),
        kind: r.kind,
        object: r.object_key.clone(),
        condition: r.condition,
        source: r.source.as_str().to_string(),
        binding: r.binding,
        met,
    }
}

/// The facts of one team's board, as the brain reads them.
pub fn facts_of(input: &Input, cycle: &[CycleTime]) -> CourseFacts {
    let ctx_state = |k: &str| {
        input
            .states
            .get(k)
            .cloned()
            .unwrap_or_else(|| ItemState::unknown("it wasn't read"))
    };
    let sprint_keys: Vec<String> = input.raw.iter().map(|r| r.key.clone()).collect();
    let ctx = Ctx {
        state_of: &ctx_state,
        sprint: Some(&sprint_keys),
    };
    let items = input
        .raw
        .iter()
        .map(|raw| {
            let runs = runs_of(input, &raw.key);
            let prs = prs_of(input, &raw.key);
            let st = input.states.get(&raw.key);
            let stage = stage_of(&raw.category, &raw.status, &runs, &prs, st);
            ItemFact {
                key: raw.key.clone(),
                title: raw.title.clone(),
                url: item_url(input, &raw.key),
                jira_status: raw.status.clone(),
                jira_category: raw.category.clone(),
                stage,
                assignee: assignee_of(input, raw, &runs),
                description_len: raw.description_len,
                status_since: raw.status_since,
                runs: runs.iter().map(|r| r.fact.clone()).collect(),
                prs: prs.iter().map(|p| p.fact.clone()).collect(),
                deploys: deploys_of(&prs, st),
                plan: input.plans_read.get(&raw.key).map(|open| PlanFact {
                    open_questions: *open,
                    ..PlanFact::default()
                }),
            }
        })
        .collect();
    CourseFacts {
        team_id: input.team_id.clone(),
        board_id: input.board.id.clone(),
        board_kind: input.board.kind.clone(),
        sprint_start: input.sprint.as_ref().map(|s| s.start).filter(|t| *t > 0),
        sprint_end: input.sprint.as_ref().map(|s| s.end).filter(|t| *t > 0),
        items,
        rules: input
            .rules
            .iter()
            .map(|r| rule_fact(r, evaluate_rule(r, &ctx).is_yes()))
            .collect(),
        cycle_times: cycle.to_vec(),
        dismissed: input.dismissed.clone(),
    }
}

fn evaluate_rule(r: &Rule, ctx: &Ctx) -> Tri {
    order_rules::evaluate(r, ctx)
}

fn runs_of<'a>(input: &'a Input, key: &str) -> Vec<&'a RunIn> {
    let mut v: Vec<&RunIn> = input
        .runs
        .iter()
        .filter(|r| r.ticket.eq_ignore_ascii_case(key))
        .collect();
    // Newest first (run ids are ULIDs).
    v.sort_by(|a, b| b.fact.id.cmp(&a.fact.id));
    v
}

fn prs_of<'a>(input: &'a Input, key: &str) -> Vec<&'a PrIn> {
    let from_runs: BTreeSet<(String, u64)> = input
        .runs
        .iter()
        .filter(|r| r.ticket.eq_ignore_ascii_case(key) && r.pr_number > 0)
        .map(|r| (r.repo.to_ascii_lowercase(), r.pr_number))
        .collect();
    input
        .prs
        .iter()
        .filter(|p| {
            p.tickets.iter().any(|t| t.eq_ignore_ascii_case(key))
                || from_runs.contains(&(p.fact.repo.to_ascii_lowercase(), p.fact.number))
        })
        .collect()
}

fn item_url(input: &Input, key: &str) -> String {
    if input.site.is_empty() {
        String::new()
    } else {
        format!("{}/browse/{key}", input.site.trim_end_matches('/'))
    }
}

fn assignee_of(input: &Input, raw: &RawItem, runs: &[&RunIn]) -> AssigneeFact {
    let live = runs.first().is_some_and(|r| {
        crate::ticket_stage::run_is_active(&r.fact.state) || r.fact.state == "awaiting_change"
    });
    if live || input.given.contains_key(&raw.key) {
        return AssigneeFact {
            kind: AssigneeKind::Coderhelm,
            name: "CoderHelm".into(),
        };
    }
    if raw.assignee_name.is_empty() && raw.assignee_id.is_empty() {
        return AssigneeFact {
            kind: AssigneeKind::Nobody,
            name: String::new(),
        };
    }
    AssigneeFact {
        kind: AssigneeKind::Person,
        name: raw.assignee_name.clone(),
    }
}

fn deploys_of(prs: &[&PrIn], st: Option<&ItemState>) -> Vec<DeployFact> {
    let Some(st) = st else {
        return Vec::new();
    };
    let repo = prs
        .iter()
        .find(|p| p.fact.state == "merged")
        .map(|p| p.fact.repo.clone())
        .unwrap_or_default();
    [
        ("staging", &st.on_staging),
        ("production", &st.in_production),
    ]
    .into_iter()
    .map(|(env, t)| DeployFact {
        repo: repo.clone(),
        env: env.to_string(),
        state: match t {
            Tri::Yes => "deployed",
            Tri::No => "not_deployed",
            Tri::Unknown(_) => "unknown",
        }
        .to_string(),
        reason: match t {
            Tri::Unknown(w) => Some(w.clone()),
            _ => None,
        },
    })
    .collect()
}

// ── Cycle times ─────────────────────────────────────────────────────────────

/// What the team's history says about how long a stage takes, in seconds:
/// `build` (a run's start to its merge) and `review` (ready for review to
/// merged). Fewer than three samples says nothing.
pub fn cycle_times(runs: &[RunIn], prs: &[PrIn]) -> Vec<CycleTime> {
    let build: Vec<i64> = runs
        .iter()
        .filter(|r| r.pr_outcome == "merged" && r.created_at > 0 && r.merged_at > r.created_at)
        .map(|r| r.merged_at - r.created_at)
        .collect();
    let review: Vec<i64> = prs
        .iter()
        .filter(|p| p.fact.state == "merged" && p.ready_at > 0 && p.fact.merged_at > p.ready_at)
        .map(|p| p.fact.merged_at - p.ready_at)
        .collect();
    let mut out = Vec::new();
    for (stage, v) in [("build", build), ("review", review)] {
        if v.len() < 3 {
            continue;
        }
        out.push(CycleTime {
            stage: stage.into(),
            median_secs: crate::pr_history::percentile(&v, 50).unwrap_or(0),
            p85_secs: crate::pr_history::percentile(&v, 85).unwrap_or(0),
            samples: v.len() as u32,
        });
    }
    out
}

fn secs_of(cycle: &[CycleTime], stage: &str) -> Option<(i64, i64)> {
    cycle
        .iter()
        .find(|c| c.stage == stage)
        .map(|c| (c.median_secs, c.p85_secs))
}

/// How long an item still needs, as (likely, slow) seconds, from where it is
/// and the team's own history. `None`: the history doesn't say.
fn remaining(stage: Stage, cycle: &[CycleTime]) -> Option<(i64, i64)> {
    let build = secs_of(cycle, "build");
    let review = secs_of(cycle, "review");
    match stage {
        Stage::Merged | Stage::Deployed | Stage::DoneNoCode => Some((0, 0)),
        Stage::InReview => review,
        Stage::ToPlan | Stage::Ready | Stage::Building => build,
    }
}

// ── The answer ──────────────────────────────────────────────────────────────

/// What the brain reads beyond the contract's three calls: the order it
/// found with its conflicts and refusals, the forecast from the team's own
/// cycle times, and each stuck item's evidence (`course_suggest::Brain`).
#[derive(Debug, Clone, Default)]
pub struct Insight {
    pub inference: crate::course_infer::Inference,
    pub forecast: Option<crate::course_stuck::Forecast>,
    pub stuck: Vec<crate::course_stuck::StuckDetail>,
}

/// The answer, with the brain's reading folded in.
pub fn build(input: &Input, brain: &dyn CourseBrain, now: i64) -> Value {
    build_with(input, brain, None, now)
}

fn evidence_json(e: &Evidence) -> Value {
    json!({"text": e.text, "repo": e.repo, "path": e.path, "line": e.line})
}

fn files_json(files: &[crate::course_facts::FileRef]) -> Vec<Value> {
    files
        .iter()
        .map(|f| json!({"repo": f.repo, "path": f.path}))
        .collect()
}

/// [`build`], with the brain's own reading when the caller has it.
pub fn build_with(
    input: &Input,
    brain: &dyn CourseBrain,
    insight: Option<&Insight>,
    now: i64,
) -> Value {
    let cycle = cycle_times(&input.runs, &input.prs);
    let facts = facts_of(input, &cycle);
    let proposed = brain.infer(&facts);
    let stuck = stuck_of(input, brain, &facts, now);
    let (suggestions, stuck_links) =
        suggestions_with_stuck(input, brain, &facts, &proposed, &stuck, now);

    let sprint_keys: Vec<String> = input.raw.iter().map(|r| r.key.clone()).collect();
    let state_of = |k: &str| {
        input
            .states
            .get(k)
            .cloned()
            .unwrap_or_else(|| ItemState::unknown("it wasn't read"))
    };
    let ctx = Ctx {
        state_of: &state_of,
        sprint: Some(&sprint_keys),
    };

    let mut items: Vec<Value> = facts
        .items
        .iter()
        .map(|it| item_json(input, it, &ctx, &stuck))
        .collect();
    // What each ticket touches on the app map ("Checkout journey, Orders API").
    if let Some(i) = insight {
        for item in items.iter_mut() {
            let key = item["key"].as_str().unwrap_or("").to_string();
            if let Some(t) = i.inference.touches.get(&key) {
                item["touches"] = json!(t);
            }
            if let Some(why) = i.inference.for_people.get(&key) {
                item["for_person"] = json!(why);
            }
        }
    }
    let rules: Vec<Value> = input.rules.iter().map(|r| rule_json(r, &ctx)).collect();
    let (waves, wave_note) = waves(input, &facts);
    let mut forecast = forecast(input, &facts, &cycle, now);
    if forecast["kind"].as_str() == Some("scrum") {
        // The forecast is how many more were finished from this point on in
        // past sprints, by the team or by the person whose view this is; what
        // is at risk is exactly what that leaves out (`course_pace`).
        let pace_items: Vec<crate::course_pace::Item> = facts
            .items
            .iter()
            .map(|it| crate::course_pace::Item {
                key: it.key.clone(),
                stage: it.stage,
                stuck: stuck
                    .iter()
                    .find(|s| s.key == it.key)
                    .map(|s| s.reason.clone()),
                // When its work merged, else when Jira moved it to done.
                done_at: input
                    .merged
                    .get(&it.key)
                    .map(|m| m.at)
                    .filter(|t| *t > 0)
                    .or((it.jira_category == "done" && it.status_since > 0)
                        .then_some(it.status_since))
                    .unwrap_or(0),
            })
            .collect();
        let open = pace_items.iter().filter(|i| !finished(i.stage)).count();
        let (name, dates) = input
            .sprint
            .as_ref()
            .map_or(("", (0, 0)), |s| (s.name.as_str(), (s.start, s.end)));
        let past = input
            .pace
            .as_deref()
            .map(|p| crate::course_pace::same_team(p, name, dates.0));
        let record = crate::course_pace::Record {
            past: past.as_deref(),
            merged: Some(&input.merged),
            merged_from: input.merged_from,
            person: input.person.as_ref(),
            share: (open, input.sprint_open),
        };
        let mut pace = crate::course_pace::forecast(&pace_items, &record, now, dates);
        pace["done_read"] = json!(!input.done_missing);
        if input.done_missing {
            for k in ["done", "likely_done", "range"] {
                pace[k] = Value::Null;
            }
            pace["at_risk"] = json!([]);
            pace["pace"] = json!({"state": "thin"});
            pace["basis"] = json!("Done tickets aren't counted yet, so there is no forecast.");
        }
        pace["added"] = added(input);
        if let (Some(f), Some(p)) = (forecast.as_object_mut(), pace.as_object()) {
            for (k, v) in p {
                f.insert(k.clone(), v.clone());
            }
        }
    }
    let mut unknowns = input.unknowns.clone();
    for it in &facts.items {
        for d in &it.deploys {
            if let Some(w) = &d.reason {
                let line = w.clone();
                if !unknowns.contains(&line) {
                    unknowns.push(line);
                }
            }
        }
    }
    if let Some(n) = wave_note {
        unknowns.push(n);
    }
    let mut conflicts: Vec<Value> = Vec::new();
    let mut unplanned: Vec<String> = Vec::new();
    if let Some(i) = insight {
        for c in &i.inference.conflicts {
            conflicts.push(json!({
                "a": c.a, "b": c.b, "first": c.first,
                "files": files_json(&c.files),
                "evidence": c.evidence.iter().map(evidence_json).collect::<Vec<_>>(),
            }));
        }
        for r in &i.inference.refused {
            unknowns.push(format!(
                "No order was set between {} and {}: {}",
                r.subject, r.object, r.why
            ));
        }
        if let Some(n) = &i.inference.map_note {
            // Said once: the page's one line about the app map.
            unknowns.push(n.clone());
        }
        unplanned = i.inference.unplanned.clone();
        if !unplanned.is_empty() {
            // One short line: the keys are in `unplanned`, behind the page's
            // Show control, never a wall of text.
            let n = unplanned.len();
            unknowns.push(format!(
                "{n} of {} {} no plan yet, so {} order is a guess.",
                facts.items.len().max(n),
                if n == 1 { "has" } else { "have" },
                if n == 1 { "its" } else { "their" },
            ));
        }
    }
    json!({
        "board": {"id": input.board.id, "name": input.board.name, "kind": input.board.kind},
        "sprint": input.sprint.as_ref().map(|s| json!({
            "id": s.id, "name": s.name,
            "start": crate::pr_view::rfc3339(s.start), "end": crate::pr_view::rfc3339(s.end),
        })),
        "synced_at": crate::pr_view::rfc3339(input.read_at),
        "forecast": forecast,
        "items": items,
        "rules": rules,
        "waves": waves,
        "conflicts": conflicts,
        "unplanned_count": unplanned.len(),
        "unplanned": unplanned,
        "suggestions": suggestions.iter().map(suggestion_json).collect::<Vec<_>>(),
        "stuck": stuck.iter().zip(&stuck_links).map(|(s, id)| stuck_json(s, id.as_deref(), insight)).collect::<Vec<_>>(),
        "unknowns": unknowns,
    })
}

fn stage_counts(items: &[ItemFact]) -> BTreeMap<&'static str, u32> {
    let mut m: BTreeMap<&'static str, u32> = BTreeMap::new();
    for s in [
        Stage::ToPlan,
        Stage::Ready,
        Stage::Building,
        Stage::InReview,
        Stage::Merged,
        Stage::Deployed,
        Stage::DoneNoCode,
    ] {
        m.insert(s.as_str(), 0);
    }
    for it in items {
        *m.entry(it.stage.as_str()).or_default() += 1;
    }
    m
}

/// What was put in the sprint after it started (the scope that grew), or null
/// when Jira's changelog said when for no ticket.
fn added(input: &Input) -> Value {
    let start = input.sprint.as_ref().map_or(0, |s| s.start);
    if start == 0 || input.raw.iter().all(|r| r.joined_at == 0) {
        return Value::Null;
    }
    let late: Vec<&RawItem> = input.raw.iter().filter(|r| r.joined_at > start).collect();
    let points: f64 = late.iter().filter_map(|r| r.points).sum();
    json!({
        "tickets": late.len(),
        "points": if points > 0.0 { json!(points) } else { Value::Null },
        "keys": late.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
    })
}

fn finished(s: Stage) -> bool {
    matches!(s, Stage::Merged | Stage::Deployed | Stage::DoneNoCode)
}

fn forecast(input: &Input, facts: &CourseFacts, cycle: &[CycleTime], now: i64) -> Value {
    let by_stage = stage_counts(&facts.items);
    let total = facts.items.len();
    let done = facts.items.iter().filter(|i| finished(i.stage)).count();
    if input.board.kind == "kanban" || input.sprint.is_none() {
        let week = 7 * 86_400;
        let merged_28d = input
            .prs
            .iter()
            .filter(|p| p.fact.state == "merged" && p.fact.merged_at >= now - 4 * week)
            .count();
        let ages: Vec<(i64, &str)> = facts
            .items
            .iter()
            .filter(|i| matches!(i.stage, Stage::Building | Stage::InReview))
            .filter_map(|i| (i.status_since > 0).then_some((now - i.status_since, i.key.as_str())))
            .collect();
        let days = |s: i64| (s as f64 / 86_400.0 * 10.0).round() / 10.0;
        let mut sorted: Vec<i64> = ages.iter().map(|a| a.0).collect();
        sorted.sort_unstable();
        let wip_age = ages.iter().max_by_key(|a| a.0).map(|(oldest, key)| {
            json!({
                "median_days": days(sorted[sorted.len() / 2]),
                "oldest": {"key": key, "days": days(*oldest)},
            })
        });
        return json!({
            "kind": "kanban",
            "total": total,
            "likely_done": Value::Null,
            "by_stage": by_stage,
            "throughput": {"done": merged_28d, "days": 28},
            "wip": facts.items.iter().filter(|i| matches!(i.stage, Stage::Building | Stage::InReview)).count(),
            "wip_age": wip_age,
            "at_risk": [],
        });
    }
    let end = input.sprint.as_ref().map(|s| s.end).unwrap_or(0);
    // Each item's finish: now plus what it still needs, and after the items it
    // waits on (binding start-after rules) are finished.
    let mut memo: HashMap<String, Option<i64>> = HashMap::new();
    let mut at_risk: Vec<Value> = Vec::new();
    let mut likely = 0usize;
    let mut unknown = 0usize;
    for it in &facts.items {
        if finished(it.stage) {
            likely += 1;
            continue;
        }
        let f = finish_of(&it.key, facts, cycle, now, &mut memo, 0);
        match f {
            None => unknown += 1,
            Some(t) if end > 0 && t <= end => likely += 1,
            Some(t) => at_risk.push(json!({
                "key": it.key,
                "reason": format!(
                    "Needs about until {} at the team's usual pace, after the sprint ends {}.",
                    crate::pr_view::rfc3339(t).unwrap_or_default(),
                    crate::pr_view::rfc3339(end).unwrap_or_default()
                ),
            })),
        }
    }
    json!({
        "kind": "scrum",
        "total": total,
        "likely_done": likely,
        "done": done,
        "unknown": unknown,
        "by_stage": by_stage,
        "at_risk": at_risk,
        "basis": if cycle.is_empty() {
            "The team has too few finished pull requests to say how long a stage takes, so only finished work is counted.".to_string()
        } else {
            let (b, r) = (secs_of(cycle, "build"), secs_of(cycle, "review"));
            format!(
                "From the team's finished work: building takes about {}, review about {}.",
                b.map(|x| human(x.0)).unwrap_or_else(|| "unknown".into()),
                r.map(|x| human(x.0)).unwrap_or_else(|| "unknown".into())
            )
        },
    })
}

fn human(secs: i64) -> String {
    let h = secs / 3600;
    if h >= 48 {
        format!("{} days", h / 24)
    } else if h >= 1 {
        format!("{h} hours")
    } else {
        format!("{} minutes", (secs / 60).max(1))
    }
}

/// When an item is likely finished (unix seconds), or `None` when the history
/// can't say.
fn finish_of(
    key: &str,
    facts: &CourseFacts,
    cycle: &[CycleTime],
    now: i64,
    memo: &mut HashMap<String, Option<i64>>,
    depth: usize,
) -> Option<i64> {
    if let Some(v) = memo.get(key) {
        return *v;
    }
    if depth > 64 {
        return None;
    }
    let it = facts.items.iter().find(|i| i.key == key)?;
    let (likely, _) = remaining(it.stage, cycle)?;
    let mut start = now;
    for r in facts
        .rules
        .iter()
        .filter(|r| r.binding && r.subject == key && r.kind == RuleKind::StartAfter)
    {
        if let Some(o) = &r.object {
            if facts.items.iter().any(|i| i.key == *o) {
                // An object outside the sprint is not waited for here.
                match finish_of(o, facts, cycle, now, memo, depth + 1) {
                    Some(t) => start = start.max(t),
                    None => {
                        memo.insert(key.to_string(), None);
                        return None;
                    }
                }
            }
        }
    }
    let v = Some(start + likely);
    memo.insert(key.to_string(), v);
    v
}

// ── Waves ───────────────────────────────────────────────────────────────────

/// Layers over the binding rules and where each item is now: what can go
/// now in parallel, what follows each layer, the deploy order, and what goes
/// after the sprint is out. Finished items are not in a wave.
fn waves(input: &Input, facts: &CourseFacts) -> (Vec<Value>, Option<String>) {
    let open: Vec<&ItemFact> = facts.items.iter().filter(|i| !finished(i.stage)).collect();
    let keys: BTreeSet<&str> = open.iter().map(|i| i.key.as_str()).collect();
    let after_out: BTreeSet<&str> = input
        .rules
        .iter()
        .filter(|r| r.binding && r.kind == RuleKind::AfterSprintOut)
        .map(|r| r.subject_key.as_str())
        .filter(|k| keys.contains(k))
        .collect();
    // Dependencies among open items: start-after (the object is open).
    let deps = |k: &str| -> Vec<&str> {
        input
            .rules
            .iter()
            .filter(|r| r.binding && r.subject_key == k && r.kind == RuleKind::StartAfter)
            .filter_map(|r| r.object_key.as_deref())
            .filter(|o| keys.contains(o) && !after_out.contains(o))
            .collect()
    };
    let mut layer_of: BTreeMap<&str, usize> = BTreeMap::new();
    let mut pending: Vec<&str> = keys
        .iter()
        .copied()
        .filter(|k| !after_out.contains(k))
        .collect();
    let mut layer = 0usize;
    while !pending.is_empty() && layer < 64 {
        let placed: Vec<&str> = pending
            .iter()
            .copied()
            .filter(|k| deps(k).iter().all(|d| layer_of.contains_key(d)))
            .collect();
        if placed.is_empty() {
            break;
        }
        for k in &placed {
            layer_of.insert(k, layer);
        }
        pending.retain(|k| !placed.contains(k));
        layer += 1;
    }
    let mut out: Vec<Value> = Vec::new();
    let mut note = None;
    for l in 0..layer {
        let ks: Vec<&str> = layer_of
            .iter()
            .filter(|(_, v)| **v == l)
            .map(|(k, _)| *k)
            .collect();
        let (label, why) = if l == 0 {
            (
                "Now, in parallel".to_string(),
                "Nothing here waits on another open ticket.".to_string(),
            )
        } else {
            let mut waits: BTreeSet<String> = BTreeSet::new();
            for k in &ks {
                waits.extend(deps(k).into_iter().map(str::to_string));
            }
            let w: Vec<String> = waits.into_iter().collect();
            (
                format!("After {} merges", w.join(", ")),
                format!("Each starts after one of {} merges.", w.join(", ")),
            )
        };
        out.push(json!({"label": label, "why": why, "keys": ks}));
    }
    if !pending.is_empty() {
        note = Some(format!(
            "These tickets wait on each other and were left out of the waves: {}.",
            pending.join(", ")
        ));
    }
    // The deploy order: tickets whose merge is held for another's deploy.
    let mut deploy_pairs: Vec<(String, String)> = input
        .rules
        .iter()
        .filter(|r| r.binding && r.kind == RuleKind::DeployAfter)
        .filter_map(|r| {
            let o = r.object_key.clone()?;
            (keys.contains(r.subject_key.as_str()) || keys.contains(o.as_str()))
                .then(|| (r.subject_key.clone(), o))
        })
        .collect();
    deploy_pairs.sort();
    if !deploy_pairs.is_empty() {
        let mut ks: Vec<String> = Vec::new();
        for (s, o) in &deploy_pairs {
            for k in [o, s] {
                if !ks.contains(k) {
                    ks.push(k.clone());
                }
            }
        }
        out.push(json!({
            "label": "Deploy order",
            "why": deploy_pairs.iter().map(|(s, o)| format!("{s} is held until {o} is deployed")).collect::<Vec<_>>().join("; "),
            "keys": ks,
        }));
    }
    if !after_out.is_empty() {
        out.push(json!({
            "label": "After the sprint is out",
            "why": "These go after every other ticket in the sprint is deployed (or merged where deploys are not known).",
            "keys": after_out.iter().collect::<Vec<_>>(),
        }));
    }
    (out, note)
}

// ── One item, one rule ──────────────────────────────────────────────────────

fn blocker_met(rule: &Rule, ctx: &Ctx) -> bool {
    order_rules::evaluate(rule, ctx).is_yes()
}

fn item_json(input: &Input, it: &ItemFact, ctx: &Ctx, stuck: &[Stuck]) -> Value {
    let waits: Vec<Value> = input
        .rules
        .iter()
        .filter(|r| {
            r.binding
                && r.subject_key == it.key
                && matches!(
                    r.kind,
                    RuleKind::StartAfter | RuleKind::DeployAfter | RuleKind::AfterSprintOut
                )
        })
        .map(|r| {
            json!({
                "rule_id": r.id,
                "text": waits_text(r),
                "met": blocker_met(r, ctx),
                // Whether CoderHelm waits for it before it starts the ticket,
                // and what for, to follow "Waiting for". A plan's task and a
                // run's own wait are held by their own records.
                "holds_start": order_rules::holds_start(r),
                "waits_for": order_rules::waits_for(r),
                "unknown_reason": match order_rules::evaluate(r, ctx) {
                    Tri::Unknown(why) => json!(why),
                    _ => Value::Null,
                },
            })
        })
        .collect();
    let run = it.runs.first();
    let pr = it
        .prs
        .iter()
        .find(|p| matches!(p.state.as_str(), "open" | "draft"))
        .or_else(|| it.prs.first());
    let deploy: BTreeMap<String, Value> = it
        .deploys
        .iter()
        .map(|d| (d.env.clone(), json!({"state": d.state, "reason": d.reason})))
        .collect();
    json!({
        "key": it.key,
        "title": it.title,
        "url": it.url,
        "jira_status": it.jira_status,
        "stage": it.stage.as_str(),
        "assignee": {"kind": match it.assignee.kind {
            AssigneeKind::Coderhelm => "coderhelm",
            AssigneeKind::Person => "person",
            AssigneeKind::Nobody => "nobody",
        }, "name": it.assignee.name},
        "run": run.map(|r| json!({"id": r.id, "state": r.state, "step": r.step, "steps_total": r.steps_total})),
        "runs_on": run.and_then(|r| r.runs_on.clone()),
        "pr": pr.map(|p| json!({"number": p.number, "repo": p.repo, "state": p.state, "review": p.review, "checks": p.checks, "url": p.url})),
        "deploy": if deploy.is_empty() { Value::Null } else { json!(deploy) },
        "waits_on": waits,
        "status_line": status_line(it, &waits, stuck),
    })
}

fn waits_text(r: &Rule) -> String {
    let o = r.object_key.as_deref().unwrap_or("");
    match r.kind {
        RuleKind::StartAfter => format!(
            "Waits on {o} to {}",
            match r
                .condition
                .unwrap_or(crate::course_model::Condition::Merged)
            {
                crate::course_model::Condition::Merged => "merge",
                crate::course_model::Condition::OnStaging => "reach staging",
                crate::course_model::Condition::InProduction => "reach production",
            }
        ),
        RuleKind::DeployAfter => format!("Merge held until {o} is deployed"),
        _ => "Waits until the rest of the sprint is out".to_string(),
    }
}

fn status_line(it: &ItemFact, waits: &[Value], stuck: &[Stuck]) -> String {
    if let Some(s) = stuck.iter().find(|s| s.key == it.key) {
        return s.reason.clone();
    }
    if let Some(w) = waits.iter().find(|w| w["met"] == false) {
        if matches!(it.stage, Stage::ToPlan | Stage::Ready) {
            return w["text"].as_str().unwrap_or("").to_string();
        }
    }
    match it.stage {
        Stage::ToPlan => "Not started".into(),
        Stage::Ready => "Ready to build".into(),
        Stage::Building => match it.runs.first() {
            Some(r) if r.state == "needs_input" => "CoderHelm is waiting for an answer".into(),
            Some(r) if r.steps_total > 0 && crate::ticket_stage::run_is_active(&r.state) => {
                format!("Building: step {} of {}", r.step, r.steps_total)
            }
            Some(r) if crate::ticket_stage::run_is_active(&r.state) => {
                "CoderHelm is building it".into()
            }
            // Nothing of CoderHelm's is at work on it: Jira alone says so.
            _ if !it.prs.is_empty() && it.prs.iter().all(|p| p.state == "closed") => {
                "In progress in Jira; its last pull request was closed without merging".into()
            }
            _ => "In progress in Jira".into(),
        },
        Stage::InReview => match it.prs.iter().find(|p| p.state == "open") {
            Some(p) => format!(
                "{}#{} is in review{}",
                p.repo,
                p.number,
                match p.review.as_str() {
                    // Nobody has reviewed it: there is nothing to add.
                    "" | "none" => String::new(),
                    r => format!(" ({})", r.replace('_', " ")),
                }
            ),
            // Jira's own word for it, such as "QA in Jira".
            None if !it.jira_status.is_empty() => format!("{} in Jira", it.jira_status),
            None => "In review".into(),
        },
        Stage::Merged => "Merged".into(),
        Stage::Deployed => "Deployed".into(),
        Stage::DoneNoCode => "Done in Jira, no code".into(),
    }
}

/// One stored rule as the page shows it, and whether it holds now.
pub fn rule_json(r: &Rule, ctx: &Ctx) -> Value {
    let met = order_rules::evaluate(r, ctx);
    json!({
        "id": r.id,
        "subject_key": r.subject_key,
        "kind": r.kind,
        "object_key": r.object_key,
        "condition": r.condition,
        "source": r.source.as_str(),
        "binding": r.binding,
        "evidence": r.evidence,
        "created_by": r.created_by,
        "created_at": crate::pr_view::rfc3339(r.created_at),
        "fallback_merged": r.fallback_merged,
        "jira": match r.jira_sync.as_str() {
            "" => Value::Null,
            "written" => json!({"written": true}),
            o => json!({"written": false, "note": o.strip_prefix("not_written: ").unwrap_or(o)}),
        },
        "text": r.text(),
        "met": match &met { Tri::Yes => json!(true), Tri::No => json!(false), Tri::Unknown(_) => Value::Null },
        "unknown_reason": match &met { Tri::Unknown(w) => json!(w), _ => Value::Null },
    })
}

// ── Stuck and suggestions ───────────────────────────────────────────────────

/// The brain's stuck work, plus the chain: a ticket waiting on a ticket that
/// is itself stuck is stuck for that reason, and says which.
fn stuck_all(input: &Input, mut stuck: Vec<Stuck>, facts: &CourseFacts) -> Vec<Stuck> {
    let direct: Vec<(String, i64, String)> = stuck
        .iter()
        .map(|s| (s.key.clone(), s.since, s.reason.clone()))
        .collect();
    for r in input
        .rules
        .iter()
        .filter(|r| r.binding && matches!(r.kind, RuleKind::StartAfter | RuleKind::DeployAfter))
    {
        let Some(o) = &r.object_key else { continue };
        let Some((_, since, why)) = direct.iter().find(|(k, _, _)| k == o) else {
            continue;
        };
        let waiting = facts
            .items
            .iter()
            .any(|i| i.key == r.subject_key && !finished(i.stage));
        if waiting && !stuck.iter().any(|s| s.key == r.subject_key) {
            stuck.push(Stuck {
                key: r.subject_key.clone(),
                kind: "blocked_chain".into(),
                since: *since,
                reason: format!("{} waits on {o}, which is stuck: {why}", r.subject_key),
                action: None,
            });
        }
    }
    stuck
}

/// The suggestion each stuck row's action is: one the brain made for that
/// ticket and action, or one made here from the stuck row's own action so
/// that it can be accepted like any other.
fn link_stuck(stuck: &[Stuck], suggestions: &mut Vec<Suggestion>) -> Vec<Option<String>> {
    stuck
        .iter()
        .map(|s| {
            let a = s.action.as_ref()?;
            if let Some(found) = suggestions
                .iter()
                .find(|g| g.keys.contains(&s.key) && g.action.kind == a.kind)
            {
                return Some(found.id.clone());
            }
            let fingerprint = fingerprint_of(&format!("stuck-{}-{}", s.key, s.kind), &[]);
            let id = format!("stuck-{}", fingerprint);
            suggestions.push(Suggestion {
                id: id.clone(),
                kind: "stuck".into(),
                text: a.label.clone(),
                why: s.reason.clone(),
                evidence: Vec::new(),
                keys: vec![s.key.clone()],
                action: a.clone(),
                fingerprint,
            });
            Some(id)
        })
        .collect()
}

fn stuck_json(s: &Stuck, suggestion_id: Option<&str>, insight: Option<&Insight>) -> Value {
    // What the stuck item rests on, when the brain says (the lines it read).
    let detail = insight.and_then(|i| i.stuck.iter().find(|d| d.key == s.key && d.kind == s.kind));
    json!({
        "suggestion_id": suggestion_id,
        "key": s.key,
        "kind": s.kind,
        "since": crate::pr_view::rfc3339(s.since),
        "reason": s.reason,
        "action": s.action,
        "evidence": detail
            .map(|d| d.evidence.iter().map(evidence_json).collect::<Vec<_>>())
            .unwrap_or_default(),
        "url": detail.map(|d| d.url.clone()).filter(|u| !u.is_empty()),
    })
}

fn suggestion_json(s: &Suggestion) -> Value {
    json!({
        "id": s.id,
        "kind": s.kind,
        "text": s.text,
        "why": s.why,
        "evidence": s.evidence,
        "action": {"kind": s.action.kind, "label": s.action.label, "payload": s.action.payload},
        "keys": s.keys,
    })
}

/// The suggestions a person sees: the brain's, plus an "order" suggestion for
/// each inferred rule that isn't already a rule, minus those dismissed at the
/// same facts.
pub fn visible_suggestions(
    input: &Input,
    brain: &dyn CourseBrain,
    facts: &CourseFacts,
    proposed: &[crate::course_model::ProposedRule],
    now: i64,
) -> Vec<Suggestion> {
    let mut all = candidate_suggestions(input, brain, facts, proposed, now);
    retain_undismissed(input, &mut all);
    all
}

fn retain_undismissed(input: &Input, all: &mut Vec<Suggestion>) {
    all.retain(|s| {
        !input
            .dismissed
            .iter()
            .any(|(id, fp)| *id == s.id && *fp == s.fingerprint)
    });
}

/// The stuck rows: the brain's, and the tickets waiting on a stuck one.
pub fn stuck_of(
    input: &Input,
    brain: &dyn CourseBrain,
    facts: &CourseFacts,
    now: i64,
) -> Vec<Stuck> {
    stuck_all(input, brain.stuck(facts, now), facts)
}

/// The suggestions a person can see, with the stuck rows' own actions among
/// them (so a row's `suggestion_id` can be accepted or dismissed like any
/// other), and for each stuck row the id of its suggestion. A stuck row whose
/// suggestion was dismissed has none.
pub fn suggestions_with_stuck(
    input: &Input,
    brain: &dyn CourseBrain,
    facts: &CourseFacts,
    proposed: &[crate::course_model::ProposedRule],
    stuck: &[Stuck],
    now: i64,
) -> (Vec<Suggestion>, Vec<Option<String>>) {
    let mut all = candidate_suggestions(input, brain, facts, proposed, now);
    let links = link_stuck(stuck, &mut all);
    retain_undismissed(input, &mut all);
    let links = links
        .into_iter()
        .map(|l| l.filter(|id| all.iter().any(|s| s.id == *id)))
        .collect();
    (all, links)
}

fn candidate_suggestions(
    input: &Input,
    brain: &dyn CourseBrain,
    facts: &CourseFacts,
    proposed: &[crate::course_model::ProposedRule],
    now: i64,
) -> Vec<Suggestion> {
    let mut all = brain.suggest(facts, now);
    for p in proposed {
        let Some(draft) = proposed_draft(p) else {
            continue;
        };
        let Ok(rule) =
            order_rules::draft_to_rule(&draft, Source::CoderhelmSuggested, false, "coderhelm", now)
        else {
            continue;
        };
        let exists = input.rules.iter().any(|r| {
            r.subject_key == rule.subject_key
                && r.kind == rule.kind
                && r.object_key == rule.object_key
                && (r.binding || r.source == Source::CoderhelmSuggested)
        });
        if exists {
            continue;
        }
        let fingerprint = fingerprint_of(&rule.id, &p.evidence);
        let id = format!("order-{}", rule.id);
        if all.iter().any(|s| s.id == id) {
            continue;
        }
        let text = format!("Set the order: {}", rule.text());
        all.push(Suggestion {
            id,
            kind: "order".into(),
            text,
            why: p
                .evidence
                .first()
                .map(|e| e.text.clone())
                .unwrap_or_else(|| "CoderHelm read the code.".into()),
            evidence: p.evidence.clone(),
            keys: [Some(rule.subject_key.clone()), rule.object_key.clone()]
                .into_iter()
                .flatten()
                .collect(),
            action: SuggestedAction {
                kind: "add_rule".into(),
                label: "Add this rule".into(),
                payload: serde_json::to_value(&draft).unwrap_or(Value::Null),
            },
            fingerprint,
        });
    }
    all
}

fn proposed_draft(p: &crate::course_model::ProposedRule) -> Option<order_rules::Draft> {
    Some(order_rules::Draft {
        subject_key: p.subject.clone(),
        kind: Some(p.kind),
        object_key: p.object.clone(),
        condition: p.condition,
        evidence: p.evidence.clone(),
        fallback_merged: false,
    })
}

/// A fingerprint of what a suggestion rests on: it changes when the facts do.
pub fn fingerprint_of(id: &str, evidence: &[Evidence]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(id.as_bytes());
    for e in evidence {
        h.update(e.text.as_bytes());
        h.update(e.path.as_deref().unwrap_or("").as_bytes());
    }
    hex::encode(&h.finalize()[..8])
}

/// The blockers of one ticket, for the start and merge gates' explanations.
pub fn blockers_json(blockers: &[Blocker]) -> Value {
    json!(blockers
        .iter()
        .map(|b| json!({"rule_id": b.rule_id, "text": b.text, "met": b.met}))
        .collect::<Vec<_>>())
}

/// Just the part of the answer that is one ticket's: its row, the rules it
/// is in, and what is stuck or suggested for it.
pub fn item_of(overview: &Value, key: &str) -> Option<Value> {
    let key = key.to_ascii_uppercase();
    let item = overview["items"]
        .as_array()?
        .iter()
        .find(|i| i["key"].as_str() == Some(key.as_str()))?
        .clone();
    let pick = |name: &str, f: &dyn Fn(&Value) -> bool| -> Vec<Value> {
        overview[name]
            .as_array()
            .map(|a| a.iter().filter(|v| f(v)).cloned().collect())
            .unwrap_or_default()
    };
    let in_rule = |v: &Value| {
        v["subject_key"].as_str() == Some(key.as_str())
            || v["object_key"].as_str() == Some(key.as_str())
    };
    let has_key = |v: &Value| {
        v["keys"]
            .as_array()
            .is_some_and(|a| a.iter().any(|k| k.as_str() == Some(key.as_str())))
    };
    Some(json!({
        "item": item,
        "rules": pick("rules", &in_rule),
        "suggestions": pick("suggestions", &has_key),
        "stuck": pick("stuck", &|v| v["key"].as_str() == Some(key.as_str())),
        "board": overview["board"],
        "sprint": overview["sprint"],
        "unknowns": overview["unknowns"],
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::course_model::{Condition, NoBrain, ProposedRule};
    use crate::order_rules::{draft_to_rule, Draft};

    const NOW: i64 = 1_800_000_000;

    fn raw(key: &str, cat: &str) -> RawItem {
        RawItem {
            key: key.into(),
            title: format!("Task {key}"),
            status: "To Do".into(),
            category: cat.into(),
            assignee_name: "Dana".into(),
            ..RawItem::default()
        }
    }

    fn pr(repo: &str, n: u64, state: &str, tickets: &[&str]) -> PrIn {
        PrIn {
            fact: PrFact {
                repo: repo.into(),
                number: n,
                url: format!("https://github.com/{repo}/pull/{n}"),
                state: state.into(),
                review: "requested".into(),
                checks: "passing".into(),
                head_sha: "h".into(),
                merge_sha: (state == "merged").then(|| "m".into()),
                opened_at: NOW - 1000,
                review_requested_at: 0,
                approved_at: 0,
                reviewed_at: 0,
                checks_red_since: 0,
                last_push_at: 0,
                merged_at: if state == "merged" { NOW - 10 } else { 0 },
                files: vec![],
                reviewers: vec![],
            },
            tickets: tickets.iter().map(|t| t.to_string()).collect(),
            ready_at: NOW - 5000,
        }
    }

    fn rule(subject: &str, kind: RuleKind, object: Option<&str>) -> Rule {
        draft_to_rule(
            &Draft {
                subject_key: subject.into(),
                kind: Some(kind),
                object_key: object.map(str::to_string),
                ..Draft::default()
            },
            Source::Person,
            true,
            "ana",
            NOW,
        )
        .unwrap()
    }

    fn input(raw: Vec<RawItem>) -> Input {
        Input {
            team_id: "TEAM#acme".into(),
            board: Board {
                id: "ACME".into(),
                name: "Acme".into(),
                kind: "scrum".into(),
            },
            sprint: Some(SprintMeta {
                id: "41".into(),
                name: "Sprint 41".into(),
                start: NOW - 5 * 86_400,
                end: NOW + 5 * 86_400,
            }),
            read_at: NOW,
            raw,
            ..Input::default()
        }
    }

    #[test]
    fn a_ticket_is_where_its_pull_request_and_run_say() {
        let mut i = input(vec![
            raw("ACME-1", "new"),
            raw("ACME-2", "indeterminate"),
            raw("ACME-3", "indeterminate"),
            raw("ACME-4", "new"),
            raw("ACME-5", "done"),
        ]);
        i.prs = vec![
            pr("acme/web", 1, "open", &["ACME-3"]),
            pr("acme/web", 2, "merged", &["ACME-4"]),
        ];
        let v = build(&i, &NoBrain, NOW);
        let stage = |k: &str| {
            v["items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|x| x["key"] == k)
                .unwrap()["stage"]
                .clone()
        };
        assert_eq!(stage("ACME-1"), "to_plan");
        assert_eq!(stage("ACME-2"), "building");
        assert_eq!(stage("ACME-3"), "in_review");
        assert_eq!(stage("ACME-4"), "merged");
        assert_eq!(stage("ACME-5"), "done_no_code");
    }

    #[test]
    fn a_merged_ticket_is_deployed_only_when_production_says_so_and_unknown_is_said() {
        let mut i = input(vec![raw("ACME-4", "indeterminate")]);
        i.prs = vec![pr("acme/api", 2, "merged", &["ACME-4"])];
        i.states.insert(
            "ACME-4".into(),
            ItemState {
                merged: Tri::Yes,
                on_staging: Tri::Unknown(
                    "deploy state unknown for acme/api: connect deployments so CoderHelm sees them"
                        .into(),
                ),
                in_production: Tri::Unknown(
                    "deploy state unknown for acme/api: connect deployments so CoderHelm sees them"
                        .into(),
                ),
                out: Tri::Yes,
            },
        );
        let v = build(&i, &NoBrain, NOW);
        assert_eq!(v["items"][0]["stage"], "merged");
        assert_eq!(v["items"][0]["deploy"]["production"]["state"], "unknown");
        assert!(v["unknowns"][0]
            .as_str()
            .unwrap()
            .contains("deploy state unknown for acme/api"));
        i.states.get_mut("ACME-4").unwrap().in_production = Tri::Yes;
        assert_eq!(build(&i, &NoBrain, NOW)["items"][0]["stage"], "deployed");
    }

    #[test]
    fn an_item_that_waits_shows_what_it_waits_on_and_whether_it_is_met() {
        let mut i = input(vec![raw("ACME-1", "indeterminate"), raw("ACME-2", "new")]);
        i.rules = vec![rule("ACME-2", RuleKind::StartAfter, Some("ACME-1"))];
        i.states.insert(
            "ACME-1".into(),
            ItemState {
                merged: Tri::No,
                on_staging: Tri::No,
                in_production: Tri::No,
                out: Tri::No,
            },
        );
        let v = build(&i, &NoBrain, NOW);
        let two = &v["items"][1];
        assert_eq!(two["waits_on"][0]["text"], "Waits on ACME-1 to merge");
        assert_eq!(two["waits_on"][0]["met"], false);
        assert_eq!(two["status_line"], "Waits on ACME-1 to merge");
        assert_eq!(v["rules"][0]["met"], false);
        // What the page says once CoderHelm has the ticket.
        assert_eq!(two["waits_on"][0]["waits_for"], "ACME-1 to merge");
        assert_eq!(two["waits_on"][0]["holds_start"], true);
        assert_eq!(two["waits_on"][0]["unknown_reason"], Value::Null);
    }

    #[test]
    fn a_ticket_in_progress_says_what_is_really_at_work_on_it() {
        let mut i = input(vec![raw("ACME-1", "indeterminate")]);
        let line = |i: &Input| build(i, &NoBrain, NOW)["items"][0]["status_line"].clone();
        let run = |ticket: &str, state: &str| RunIn {
            ticket: ticket.into(),
            fact: RunFact {
                id: "run-1".into(),
                state: state.into(),
                step: 0,
                steps_total: 0,
                last_event_at: NOW - 60,
                started_at: NOW - 600,
                asked_at: 0,
                runs_on: None,
                placed: None,
            },
            repo: "acme/api".into(),
            pr_number: 0,
            pr_outcome: String::new(),
            created_at: NOW - 600,
            merged_at: 0,
        };
        assert_eq!(line(&i), "In progress in Jira");
        i.prs = vec![pr("acme/api", 41, "closed", &["ACME-1"])];
        let closed = "In progress in Jira; its last pull request was closed without merging";
        assert_eq!(line(&i), closed);
        // A run that ended is not building it.
        i.runs = vec![run("ACME-1", "cancelled")];
        assert_eq!(line(&i), closed);
        i.runs = vec![run("ACME-1", "running")];
        assert_eq!(line(&i), "CoderHelm is building it");
    }

    #[test]
    fn waves_are_layers_of_the_binding_rules_and_the_sprint_out_goes_last() {
        let mut i = input(vec![
            raw("ACME-1", "new"),
            raw("ACME-2", "new"),
            raw("ACME-3", "new"),
            raw("ACME-9", "new"),
            raw("ACME-7", "done"),
        ]);
        i.rules = vec![
            rule("ACME-2", RuleKind::StartAfter, Some("ACME-1")),
            rule("ACME-3", RuleKind::StartAfter, Some("ACME-2")),
            rule("ACME-9", RuleKind::AfterSprintOut, None),
            rule("ACME-3", RuleKind::DeployAfter, Some("ACME-1")),
        ];
        let v = build(&i, &NoBrain, NOW);
        let w = v["waves"].as_array().unwrap();
        assert_eq!(w[0]["label"], "Now, in parallel");
        assert_eq!(w[0]["keys"], json!(["ACME-1"]));
        assert_eq!(w[1]["keys"], json!(["ACME-2"]));
        assert_eq!(w[1]["label"], "After ACME-1 merges");
        assert_eq!(w[2]["keys"], json!(["ACME-3"]));
        assert_eq!(w[3]["label"], "Deploy order");
        assert_eq!(w[4]["label"], "After the sprint is out");
        assert_eq!(w[4]["keys"], json!(["ACME-9"]));
        // The finished ticket is in no wave.
        assert!(!v["waves"].to_string().contains("ACME-7"));
    }

    #[test]
    fn a_suggested_rule_is_not_a_wave_edge() {
        let mut i = input(vec![raw("ACME-1", "new"), raw("ACME-2", "new")]);
        let mut r = rule("ACME-2", RuleKind::StartAfter, Some("ACME-1"));
        r.binding = false;
        r.source = Source::CoderhelmSuggested;
        i.rules = vec![r];
        let v = build(&i, &NoBrain, NOW);
        assert_eq!(v["waves"].as_array().unwrap().len(), 1);
        assert_eq!(v["items"][1]["waits_on"], json!([]));
    }

    /// Four sprints' worth of finished tickets: two weeks each, 26 done.
    fn past(n: usize) -> Vec<crate::course_pace::PastSprint> {
        // 2026-10-05 is a Monday.
        let mon = 1_791_158_400;
        (0..n as i64)
            .map(|k| crate::course_pace::PastSprint {
                name: format!("Sprint {k}"),
                start: mon + k * 14 * 86_400,
                end: mon + (k * 14 + 13) * 86_400,
                done: 26,
                finishes: None,
            })
            .collect()
    }

    #[test]
    fn the_forecast_says_when_history_is_too_thin_and_never_shows_zero() {
        let mut i = input(vec![raw("ACME-1", "new"), raw("ACME-2", "done")]);
        i.prs = vec![pr("acme/web", 2, "merged", &["ACME-2"])];
        i.pace = Some(past(1));
        let v = build(&i, &NoBrain, NOW);
        assert_eq!(v["forecast"]["total"], 2);
        assert!(v["forecast"]["likely_done"].is_null());
        assert_eq!(v["forecast"]["at_risk"], json!([]));
        assert!(v["forecast"]["basis"]
            .as_str()
            .unwrap()
            .starts_with("Not enough history to forecast yet"));
    }

    #[test]
    fn the_forecast_is_the_teams_pace_whoever_does_the_work() {
        // Twenty tickets, none of them CoderHelm's: no run, no pull request.
        let raws: Vec<RawItem> = (1..=20).map(|n| raw(&format!("ACME-{n}"), "new")).collect();
        let mut i = input(raws);
        i.pace = Some(past(3));
        let v = build(&i, &NoBrain, NOW);
        let f = &v["forecast"];
        assert_eq!(f["pace"]["state"], "ok");
        let likely = f["likely_done"].as_u64().unwrap();
        assert!(
            likely > 0,
            "a sprint of the team's own tickets must not forecast zero"
        );
        // At risk and the forecast add up to the sprint: they cannot disagree.
        assert_eq!(f["at_risk"].as_array().unwrap().len() as u64 + likely, 20);
        assert!(f["basis"]
            .as_str()
            .unwrap()
            .contains("The team finished 26 tickets in each of its last 3 sprints"));
    }

    #[test]
    fn with_the_finished_tickets_unread_nothing_says_how_many_are_done() {
        let raws: Vec<RawItem> = (1..=20).map(|n| raw(&format!("ACME-{n}"), "new")).collect();
        let mut i = input(raws);
        i.pace = Some(past(3));
        i.done_missing = true;
        let f = build(&i, &NoBrain, NOW)["forecast"].clone();
        for k in ["done", "likely_done", "range"] {
            assert!(f[k].is_null(), "{k}: {f}");
        }
        assert_eq!(f["total"], 20);
        assert_eq!(f["at_risk"], json!([]));
        assert_eq!(f["done_read"], false);
        assert!(f["basis"].as_str().unwrap().contains("aren't counted yet"));
    }

    #[test]
    fn what_joined_after_the_sprint_started_is_named_and_unknown_is_not_zero() {
        let mut i = input(vec![raw("ACME-1", "new"), raw("ACME-2", "new")]);
        let start = i.sprint.as_ref().unwrap().start;
        assert!(build(&i, &NoBrain, NOW)["forecast"]["added"].is_null());
        i.raw[0].joined_at = start - 60;
        i.raw[1].joined_at = start + 86_400;
        i.raw[1].points = Some(3.0);
        assert_eq!(
            build(&i, &NoBrain, NOW)["forecast"]["added"],
            json!({"tickets": 1, "points": 3.0, "keys": ["ACME-2"]})
        );
    }

    #[test]
    fn a_kanban_board_has_throughput_and_wip_age_not_a_sprint_end() {
        let mut i = input(vec![raw("ACME-1", "indeterminate")]);
        i.board.kind = "kanban".into();
        i.sprint = None;
        i.raw[0].status_since = NOW - 3 * 86_400;
        i.prs = vec![pr("acme/web", 2, "merged", &["ACME-9"])];
        let v = build(&i, &NoBrain, NOW);
        assert_eq!(v["forecast"]["kind"], "kanban");
        assert_eq!(v["forecast"]["throughput"], json!({"done": 1, "days": 28}));
        assert_eq!(
            v["forecast"]["wip_age"]["oldest"],
            json!({"key": "ACME-1", "days": 3.0})
        );
        assert_eq!(v["forecast"]["wip_age"]["median_days"], 3.0);
        assert!(v["forecast"]["likely_done"].is_null());
        assert!(v["sprint"].is_null());
    }

    struct Brain;
    impl CourseBrain for Brain {
        fn infer(&self, _f: &CourseFacts) -> Vec<ProposedRule> {
            vec![ProposedRule {
                subject: "ACME-2".into(),
                kind: RuleKind::StartAfter,
                object: Some("ACME-1".into()),
                condition: Some(Condition::Merged),
                evidence: vec![Evidence {
                    text: "ACME-2 queries orders.delivery_window, a column ACME-1 adds in migration 0042".into(),
                    repo: Some("acme/api".into()),
                    path: Some("api/orders/list.ts".into()),
                    line: Some(12),
                }],
            }]
        }
        fn stuck(&self, _f: &CourseFacts, _n: i64) -> Vec<Stuck> {
            vec![Stuck {
                key: "ACME-1".into(),
                kind: "pr_waiting_review".into(),
                since: NOW - 3 * 86_400,
                reason: "Its pull request has waited for review for 3 days".into(),
                action: None,
            }]
        }
        fn suggest(&self, _f: &CourseFacts, _n: i64) -> Vec<Suggestion> {
            Vec::new()
        }
    }

    #[test]
    fn an_inferred_rule_is_offered_with_its_evidence_and_dismissed_until_the_facts_change() {
        let mut i = input(vec![raw("ACME-1", "indeterminate"), raw("ACME-2", "new")]);
        let v = build(&i, &Brain, NOW);
        let s = &v["suggestions"][0];
        assert_eq!(s["kind"], "order");
        assert_eq!(s["action"]["kind"], "add_rule");
        assert_eq!(s["action"]["payload"]["subject_key"], "ACME-2");
        assert!(s["why"]
            .as_str()
            .unwrap()
            .contains("orders.delivery_window"));
        assert_eq!(s["evidence"][0]["path"], "api/orders/list.ts");
        // Dismissed at the same facts: hidden.
        let id = s["id"].as_str().unwrap().to_string();
        let facts = facts_of(&i, &[]);
        let fp = visible_suggestions(&i, &Brain, &facts, &Brain.infer(&facts), NOW)[0]
            .fingerprint
            .clone();
        i.dismissed = vec![(id.clone(), fp)];
        assert_eq!(build(&i, &Brain, NOW)["suggestions"], json!([]));
        // The facts changed (other evidence): it is back.
        i.dismissed = vec![(id, "an older fingerprint".into())];
        assert_eq!(
            build(&i, &Brain, NOW)["suggestions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        // Once it is a rule, it is no longer offered.
        i.dismissed.clear();
        i.rules = vec![rule("ACME-2", RuleKind::StartAfter, Some("ACME-1"))];
        assert_eq!(build(&i, &Brain, NOW)["suggestions"], json!([]));
    }

    #[test]
    fn work_waiting_on_stuck_work_is_stuck_for_that_reason() {
        let mut i = input(vec![raw("ACME-1", "indeterminate"), raw("ACME-2", "new")]);
        i.rules = vec![rule("ACME-2", RuleKind::StartAfter, Some("ACME-1"))];
        let v = build(&i, &Brain, NOW);
        let stuck = v["stuck"].as_array().unwrap();
        assert_eq!(stuck.len(), 2);
        assert_eq!(stuck[1]["key"], "ACME-2");
        assert_eq!(stuck[1]["kind"], "blocked_chain");
        assert!(stuck[1]["reason"]
            .as_str()
            .unwrap()
            .contains("ACME-1, which is stuck"));
        assert_eq!(v["items"][1]["status_line"], stuck[1]["reason"]);
    }

    struct StuckWithAction;
    impl CourseBrain for StuckWithAction {
        fn infer(&self, _f: &CourseFacts) -> Vec<ProposedRule> {
            Vec::new()
        }
        fn stuck(&self, _f: &CourseFacts, _n: i64) -> Vec<Stuck> {
            vec![Stuck {
                key: "ACME-1".into(),
                kind: "pr_waiting_review".into(),
                since: NOW - 86_400,
                reason: "Waiting for review for a day".into(),
                action: Some(SuggestedAction {
                    kind: "ask_review".into(),
                    label: "Ask Dana to review".into(),
                    payload: json!({"repo": "acme/web", "number": 3}),
                }),
            }]
        }
        fn suggest(&self, _f: &CourseFacts, _n: i64) -> Vec<Suggestion> {
            Vec::new()
        }
    }

    #[test]
    fn a_stuck_rows_action_is_a_suggestion_that_can_be_accepted() {
        let i = input(vec![raw("ACME-1", "indeterminate")]);
        let v = build(&i, &StuckWithAction, NOW);
        let id = v["stuck"][0]["suggestion_id"].as_str().unwrap().to_string();
        let s = v["suggestions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["id"] == id.as_str())
            .unwrap();
        assert_eq!(s["action"]["kind"], "ask_review");
        assert!(
            v["stuck"][0]["since"].as_str().unwrap().ends_with('Z'),
            "an ISO time"
        );
        // The same facts give the same id.
        assert_eq!(
            build(&i, &StuckWithAction, NOW)["stuck"][0]["suggestion_id"],
            id.as_str()
        );
    }

    #[test]
    fn a_stuck_rows_suggestion_is_found_by_the_route_and_a_dismissal_hides_it() {
        let mut i = input(vec![raw("ACME-1", "indeterminate")]);
        let cycle = cycle_times(&i.runs, &i.prs);
        let facts = facts_of(&i, &cycle);
        let stuck = stuck_of(&i, &StuckWithAction, &facts, NOW);
        // The route reads the same set the page does: the stuck row's
        // own suggestion is among it, so accepting its id is not a 404.
        let (all, links) = suggestions_with_stuck(&i, &StuckWithAction, &facts, &[], &stuck, NOW);
        let id = links[0].clone().unwrap();
        assert!(all.iter().any(|s| s.id == id));
        // Dismissed at its fingerprint: gone from the list, and the row no
        // longer points at it.
        let fp = all.iter().find(|s| s.id == id).unwrap().fingerprint.clone();
        i.dismissed = vec![(id.clone(), fp)];
        let (all, links) = suggestions_with_stuck(&i, &StuckWithAction, &facts, &[], &stuck, NOW);
        assert!(all.iter().all(|s| s.id != id));
        assert_eq!(links[0], None);
        let v = build(&i, &StuckWithAction, NOW);
        assert!(v["stuck"][0]["suggestion_id"].is_null());
    }

    #[test]
    fn a_ticket_in_qa_is_in_review_and_says_jiras_word() {
        let mut r = raw("ACME-1", "indeterminate");
        r.status = "QA".into();
        let v = build(&input(vec![r]), &NoBrain, NOW);
        assert_eq!(v["items"][0]["stage"], "in_review");
        assert_eq!(v["items"][0]["status_line"], "QA in Jira");
    }

    #[test]
    fn a_done_ticket_with_a_closed_unmerged_pull_request_is_done_without_code() {
        let p = pr("acme/web", 7, "closed", &["ACME-1"]);
        assert_eq!(
            stage_of("done", "Done", &[], &[&p], None),
            Stage::DoneNoCode,
            "Jira says done and nothing is open, merged or running"
        );
        // A ticket that is not done in Jira stays to plan.
        assert_eq!(stage_of("new", "To Do", &[], &[&p], None), Stage::ToPlan);
        // An open pull request still wins.
        let open = pr("acme/web", 8, "open", &["ACME-1"]);
        assert_eq!(
            stage_of("done", "Done", &[], &[&open], None),
            Stage::InReview
        );
    }

    #[test]
    fn one_ticket_is_cut_from_the_overview() {
        let mut i = input(vec![raw("ACME-1", "new"), raw("ACME-2", "new")]);
        i.rules = vec![rule("ACME-2", RuleKind::StartAfter, Some("ACME-1"))];
        let v = build(&i, &NoBrain, NOW);
        let one = item_of(&v, "acme-1").unwrap();
        assert_eq!(one["item"]["key"], "ACME-1");
        assert_eq!(
            one["rules"].as_array().unwrap().len(),
            1,
            "a rule about it as the object"
        );
        assert!(item_of(&v, "ACME-99").is_none());
    }
}
