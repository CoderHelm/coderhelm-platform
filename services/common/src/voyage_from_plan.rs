//! A plan grown up: any plan can become a voyage, in place, and CoderHelm
//! suggests it when a plan is too big for one run.
//!
//! The plan's row becomes the voyage's row and keeps its id, so links and
//! runs stay valid. Every task becomes an item in one milestone with its
//! order, files, ticket (its key kept), acceptance criteria (as "done when"
//! checks), covered criteria and run; the plan's success criteria become
//! requirements, its approvals, rejections and edits become decisions, and
//! its chat stays linked. The voyage opens in `breakdown`, so the person can
//! split tasks into items and milestones. Nothing is lost.
//!
//! A task whose run is working keeps that run: its item starts `running`,
//! which the auto-advance never starts again ([`crate::voyage_run::startable`]).

use std::collections::{BTreeSet, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;

use crate::voyage::{
    Check, Decision, DecisionKind, Dep, Health, Item, ItemState, MadeFromPlan, Milestone,
    Readiness, Requirement, Scope, Settings, Source, SourceKind, TicketLink, Voyage, VoyageState,
    VoyageSuggestion,
};

/// The most tasks the plan chat calls ideal for one plan ("2-5 tasks is
/// ideal", the plan chat's own instruction in `routes/plans.rs`): past it, a
/// plan is more than the plan flow is shaped for.
pub const PLAN_IDEAL_MAX_TASKS: usize = 5;
/// The id of the source that holds the plan's success criteria.
pub const PLAN_SOURCE_ID: &str = "plan";

type Row = HashMap<String, AttributeValue>;

fn s(r: &Row, k: &str) -> String {
    r.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn n(r: &Row, k: &str) -> u64 {
    r.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .map(|f| f.max(0.0) as u64)
        .unwrap_or(0)
}

fn list(r: &Row, k: &str) -> Vec<String> {
    r.get(k)
        .and_then(|v| v.as_l().ok())
        .map(|l| l.iter().filter_map(|v| v.as_s().ok().cloned()).collect())
        .unwrap_or_default()
}

/// A plan as its rows say.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlanIn {
    pub id: String,
    pub title: String,
    pub description: String,
    pub repo: String,
    pub chat_id: String,
    pub criteria: Vec<String>,
    pub created_at: String,
    pub created_by: String,
    pub kind: String,
    pub tasks: Vec<TaskIn>,
}

/// A plan task as its row says.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskIn {
    pub id: String,
    pub title: String,
    pub description: String,
    pub acceptance_criteria: String,
    pub repo: String,
    /// The row's own word (`draft`, `approved`, `waiting`, `filed`...).
    pub status: String,
    /// The derived state (`draft`, `queued`, `working`, `needs_you`,
    /// `failed`, `in_review`, `merged`, `dropped`).
    pub state: String,
    pub depends_on: String,
    pub depends_on_all: Vec<String>,
    /// Files it touches, when the row lists them (`files` or `touches`).
    pub files: Vec<String>,
    pub covers: Vec<String>,
    pub order: u64,
    pub run_id: String,
    pub pr_url: String,
    pub issue_url: String,
    pub jira_ticket_key: String,
    pub jira_ticket_url: String,
    pub tokens: u64,
    pub attempts: u64,
    pub approved_at: String,
    pub approved_by: String,
    pub rejected_at: String,
    pub rejected_by: String,
    pub edited_at: String,
    pub edited_by: String,
    pub added_by_kind: String,
    pub created_at: String,
}

/// The plan and its tasks from their rows (`PLAN#<id>`, `PLAN#<id>#TASK#…`).
pub fn plan_in(plan: &Row, tasks: &[Row]) -> PlanIn {
    let mut out = PlanIn {
        id: s(plan, "plan_id"),
        title: s(plan, "title"),
        description: s(plan, "description"),
        repo: s(plan, "repo"),
        chat_id: s(plan, "chat_id"),
        criteria: list(plan, "criteria"),
        created_at: s(plan, "created_at"),
        created_by: s(plan, "created_by"),
        kind: s(plan, "kind"),
        tasks: tasks
            .iter()
            .map(|t| {
                let mut files = list(t, "files");
                for f in list(t, "touches") {
                    if !files.contains(&f) {
                        files.push(f);
                    }
                }
                TaskIn {
                    id: s(t, "task_id"),
                    title: s(t, "title"),
                    description: s(t, "description"),
                    acceptance_criteria: s(t, "acceptance_criteria"),
                    repo: s(t, "repo"),
                    status: s(t, "status"),
                    state: s(t, "state"),
                    depends_on: s(t, "depends_on"),
                    depends_on_all: list(t, "depends_on_all"),
                    files,
                    covers: list(t, "covers"),
                    order: n(t, "task_order"),
                    run_id: s(t, "run_id"),
                    pr_url: s(t, "pr_url"),
                    issue_url: s(t, "issue_url"),
                    jira_ticket_key: s(t, "jira_ticket_key"),
                    jira_ticket_url: s(t, "jira_ticket_url"),
                    tokens: n(t, "run_tokens"),
                    attempts: n(t, "attempts"),
                    approved_at: s(t, "approved_at"),
                    approved_by: s(t, "approved_by"),
                    rejected_at: s(t, "rejected_at"),
                    rejected_by: s(t, "rejected_by"),
                    edited_at: s(t, "edited_at"),
                    edited_by: s(t, "edited_by"),
                    added_by_kind: s(t, "added_by_kind"),
                    created_at: s(t, "created_at"),
                }
            })
            .collect(),
    };
    if out.id.is_empty() {
        out.id = s(plan, "sk").trim_start_matches("PLAN#").to_string();
    }
    out.tasks.sort_by(|a, b| {
        a.order
            .cmp(&b.order)
            .then(a.created_at.cmp(&b.created_at))
            .then(a.id.cmp(&b.id))
    });
    out
}

/// "Done when" checks from a task's acceptance criteria: one per line, list
/// marks and numbers taken off.
pub fn checks(acceptance: &str) -> Vec<Check> {
    acceptance
        .lines()
        .map(|l| {
            let l = l.trim();
            let l = l
                .strip_prefix("- [ ] ")
                .or_else(|| l.strip_prefix("- [x] "))
                .or_else(|| l.strip_prefix("- "))
                .or_else(|| l.strip_prefix("* "))
                .unwrap_or(l);
            // "1. ", "2) "
            let digits = l.chars().take_while(|c| c.is_ascii_digit()).count();
            let rest = &l[digits..];
            let l = if digits > 0 && (rest.starts_with(". ") || rest.starts_with(") ")) {
                &rest[2..]
            } else {
                l
            };
            l.trim().to_string()
        })
        .filter(|l| !l.is_empty())
        .map(|text| Check {
            text,
            source: "the plan".into(),
            met: false,
        })
        .collect()
}

/// The ticket a task made, keeping its key.
pub fn ticket(t: &TaskIn) -> Option<TicketLink> {
    if let Some(key) = crate::order_rules::valid_key(&t.jira_ticket_key) {
        return Some(TicketLink {
            tracker: "jira".into(),
            key,
            url: t.jira_ticket_url.clone(),
            linked: true,
        });
    }
    let path = t.issue_url.trim().split_once("://")?.1;
    let parts: Vec<&str> = path.trim_end_matches('/').split('/').collect();
    match parts.as_slice() {
        [_host, owner, repo, "issues", num] => {
            let key = crate::voyage::github_key(&format!("{owner}/{repo}"), num.parse().ok()?)?;
            Some(TicketLink {
                tracker: "github".into(),
                key,
                url: t.issue_url.clone(),
                linked: true,
            })
        }
        _ => None,
    }
}

/// Where a task's work is, as an item state. A working run keeps its item
/// `running`, so nothing starts a second run on it.
pub fn item_state(t: &TaskIn) -> ItemState {
    let has_ticket = ticket(t).is_some();
    match t.state.as_str() {
        "merged" => ItemState::Merged,
        "in_review" => ItemState::InReview,
        "working" | "needs_you" => ItemState::Running,
        "failed" if !t.run_id.is_empty() => ItemState::Failed,
        "dropped" => ItemState::Dropped,
        _ => match t.status.as_str() {
            "rejected" => ItemState::Dropped,
            "running" if !t.run_id.is_empty() => ItemState::Running,
            crate::plan_dependents::WAITING => ItemState::Waiting,
            _ if has_ticket || !t.run_id.is_empty() => ItemState::Waiting,
            _ => ItemState::Draft,
        },
    }
}

fn deps(t: &TaskIn, ids: &BTreeSet<&str>) -> Vec<Dep> {
    let task = crate::plan_dependents::Task {
        task_id: t.id.clone(),
        depends_on: t.depends_on.clone(),
        depends_on_all: t.depends_on_all.clone(),
        ..Default::default()
    };
    let mut out: Vec<Dep> = Vec::new();
    for (id, condition) in task.waits() {
        if id != t.id && ids.contains(id.as_str()) && !out.iter().any(|d| d.item == id) {
            out.push(Dep {
                item: id,
                condition,
                why: "From the plan".into(),
            });
        }
    }
    out
}

/// The voyage a plan becomes, and the decisions its history carries. Keys
/// for items with no ticket are given after (`voyage_store::ensure_keys`).
pub fn to_voyage(
    p: &PlanIn,
    title: Option<&str>,
    owner: &str,
    owner_name: &str,
    now: &str,
) -> (Voyage, Vec<Decision>) {
    let milestone = Milestone {
        id: format!("{}-m1", p.id),
        n: 1,
        title: if p.title.trim().is_empty() {
            "Everything from the plan".into()
        } else {
            p.title.trim().to_string()
        },
        end_check: Default::default(),
        state: Default::default(),
        approved_by: String::new(),
        done_at: String::new(),
    };
    let ids: BTreeSet<&str> = p.tasks.iter().map(|t| t.id.as_str()).collect();
    let mut items: Vec<Item> = Vec::new();
    for (k, t) in p.tasks.iter().enumerate() {
        let tk = ticket(t);
        let state = item_state(t);
        let pr_number = t
            .pr_url
            .rsplit_once("/pull/")
            .and_then(|(_, n)| n.trim_end_matches('/').parse().ok())
            .unwrap_or(0);
        items.push(Item {
            id: t.id.clone(),
            n: format!("1.{}", k + 1),
            key: tk.as_ref().map(|x| x.key.clone()).unwrap_or_default(),
            aliases: Vec::new(),
            milestone_id: milestone.id.clone(),
            title: if t.title.trim().is_empty() {
                "Untitled task".into()
            } else {
                t.title.trim().to_string()
            },
            brief: t.description.clone(),
            repo: if t.repo.trim().is_empty() {
                p.repo.clone()
            } else {
                t.repo.clone()
            },
            done_when: checks(&t.acceptance_criteria),
            touches: t.files.clone(),
            areas: Vec::new(),
            touches_note: String::new(),
            not_in_item: String::new(),
            size: Default::default(),
            size_note: String::new(),
            readiness: Readiness::Ready,
            depends_on: deps(t, &ids),
            run_where: None,
            tracker: None,
            assignee: String::new(),
            run_where_by: String::new(),
            assigned_by: String::new(),
            assignee_id: String::new(),
            assigned_by_id: String::new(),
            assigned_at: String::new(),
            accept: Default::default(),
            accept_print: String::new(),
            run_on: String::new(),
            run_on_label: String::new(),
            answered_at: String::new(),
            decline_reason: String::new(),
            told_at: String::new(),
            state,
            ticket: tk,
            runner: None,
            covers: t.covers.clone(),
            open_questions: Vec::new(),
            run_id: t.run_id.clone(),
            pr_url: t.pr_url.clone(),
            pr_number,
            status_line: String::new(),
            tracker_in_progress: String::new(),
            started_at: String::new(),
            tokens: t.tokens,
            failed_checks: 0,
            failed_runs: if state == ItemState::Failed {
                t.attempts.min(u8::MAX as u64) as u8
            } else {
                0
            },
            origin: "plan".into(),
            added_at: if t.created_at.is_empty() {
                now.to_string()
            } else {
                t.created_at.clone()
            },
            order: k as u32 + 1,
        });
    }
    let repos: Vec<String> = {
        let mut r: Vec<String> = Vec::new();
        for x in std::iter::once(&p.repo).chain(items.iter().map(|i| &i.repo)) {
            if !x.trim().is_empty() && !r.contains(x) {
                r.push(x.clone());
            }
        }
        r
    };
    let requirements: Vec<Requirement> = p
        .criteria
        .iter()
        .enumerate()
        .map(|(k, text)| {
            let id = format!("C{}", k + 1);
            Requirement {
                covered_by: items
                    .iter()
                    .filter(|i| i.covers.contains(&id))
                    .map(|i| i.id.clone())
                    .collect(),
                id,
                text: text.clone(),
                source_id: PLAN_SOURCE_ID.into(),
                anchor: format!("success criterion {}", k + 1),
            }
        })
        .collect();
    let sources = if p.criteria.is_empty() && p.description.trim().is_empty() {
        Vec::new()
    } else {
        vec![Source {
            id: PLAN_SOURCE_ID.into(),
            kind: SourceKind::Text,
            name: format!("Plan: {}", p.title.trim()),
            bytes: p.description.len() as u64,
            pages: 0,
            url: String::new(),
            status: "read".into(),
            requirements: requirements.len() as u32,
            problems: Vec::new(),
            added_by: owner_name.to_string(),
            added_at: if p.created_at.is_empty() {
                now.to_string()
            } else {
                p.created_at.clone()
            },
            version: 1,
        }]
    };
    let size = items
        .iter()
        .filter(|i| i.state != ItemState::Dropped)
        .count() as u32;
    let started = items.iter().any(|i| i.state != ItemState::Draft);
    let v = Voyage {
        id: p.id.clone(),
        title: title
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .unwrap_or(p.title.trim())
            .to_string(),
        goal: p.description.trim().to_string(),
        state: VoyageState::Breakdown,
        health: Health::None,
        health_note: String::new(),
        owner: owner.to_string(),
        owner_name: owner_name.to_string(),
        repos,
        out_of_scope: Vec::new(),
        priority: 0,
        settings: Settings::default(),
        milestones: vec![milestone],
        items,
        sources,
        requirements,
        questions: Vec::new(),
        reading: Default::default(),
        turns: Vec::new(),
        so_far: Default::default(),
        forecast: Default::default(),
        needs_you: Vec::new(),
        lanes: Vec::new(),
        since_yesterday: Vec::new(),
        recent_decisions: Vec::new(),
        decision_count: 0,
        scope: Scope {
            at_start: size,
            now: size,
            changes: Vec::new(),
            proposal_waiting: false,
        },
        sync: Default::default(),
        risks: Vec::new(),
        shape: Default::default(),
        waves: Vec::new(),
        tokens: p.tasks.iter().map(|t| t.tokens).sum(),
        laptop_tokens: 0,
        waits_on: Vec::new(),
        can: Vec::new(),
        viewer: String::new(),
        run_places: Default::default(),
        created_at: if p.created_at.is_empty() {
            now.to_string()
        } else {
            p.created_at.clone()
        },
        started_at: if started {
            now.to_string()
        } else {
            String::new()
        },
        done_at: String::new(),
        made_from_plan: Some(MadeFromPlan {
            plan_id: p.id.clone(),
            title: p.title.clone(),
            chat_id: p.chat_id.clone(),
        }),
        template: String::new(),
        from_jira_epic: String::new(),
    };
    (v, decisions(p, owner, owner_name, now))
}

fn decision(
    kind: DecisionKind,
    text: String,
    by: &str,
    at: &str,
    affects: Vec<String>,
) -> Decision {
    Decision {
        id: String::new(),
        kind,
        text,
        by: by.to_string(),
        by_name: by.to_string(),
        approved_by: String::new(),
        at: at.to_string(),
        affects,
    }
}

/// The plan's history as decisions (approvals, rejections, changes,
/// tasks added after approval), oldest first, ending with "Made from plan".
pub fn decisions(p: &PlanIn, owner: &str, owner_name: &str, now: &str) -> Vec<Decision> {
    let mut out: Vec<Decision> = Vec::new();
    for t in &p.tasks {
        let aff = vec![t.id.clone()];
        if !t.approved_at.is_empty() {
            out.push(decision(
                DecisionKind::Approval,
                format!("Approved the task \"{}\" in the plan.", t.title),
                &t.approved_by,
                &t.approved_at,
                aff.clone(),
            ));
        }
        if !t.rejected_at.is_empty() {
            out.push(decision(
                DecisionKind::Drop,
                format!("Rejected the task \"{}\" in the plan.", t.title),
                &t.rejected_by,
                &t.rejected_at,
                aff.clone(),
            ));
        }
        if !t.edited_at.is_empty() {
            out.push(decision(
                DecisionKind::Scope,
                format!("Changed the task \"{}\" in the plan.", t.title),
                &t.edited_by,
                &t.edited_at,
                aff.clone(),
            ));
        }
        if t.added_by_kind == "person" || t.added_by_kind == "agent" {
            out.push(decision(
                DecisionKind::Scope,
                format!(
                    "Added the task \"{}\" to the plan ({}).",
                    t.title,
                    if t.added_by_kind == "agent" {
                        "by CoderHelm"
                    } else {
                        "by hand"
                    }
                ),
                if t.added_by_kind == "agent" {
                    "coderhelm"
                } else {
                    ""
                },
                &t.created_at,
                aff.clone(),
            ));
        }
    }
    out.sort_by(|a, b| a.at.cmp(&b.at));
    let mut made = decision(
        DecisionKind::Scope,
        format!("Made from plan {}", p.title.trim()),
        owner,
        now,
        p.tasks.iter().map(|t| t.id.clone()).collect(),
    );
    made.by_name = owner_name.to_string();
    out.push(made);
    out
}

/// Whether a plan looks too big for one run, from signals CoderHelm already
/// has: more tasks than the plan chat calls ideal, tasks in several
/// repositories, or an estimate of more runs than that ideal. `None` when
/// none fired (or the plan is done or already a voyage).
pub fn suggestion(
    tasks_open: usize,
    repos: &[String],
    estimate_runs_high: Option<usize>,
) -> Option<VoyageSuggestion> {
    let mut signals: Vec<String> = Vec::new();
    let mut why: Vec<String> = Vec::new();
    if tasks_open > PLAN_IDEAL_MAX_TASKS {
        signals.push("tasks".into());
        why.push(format!(
            "its {tasks_open} open tasks are more than the {PLAN_IDEAL_MAX_TASKS} a plan holds well"
        ));
    }
    let distinct: BTreeSet<String> = repos
        .iter()
        .map(|r| r.trim().to_ascii_lowercase())
        .filter(|r| !r.is_empty())
        .collect();
    if distinct.len() > 1 {
        signals.push("repos".into());
        why.push(format!("it touches {} repositories", distinct.len()));
    }
    if let Some(runs) = estimate_runs_high.filter(|r| *r > PLAN_IDEAL_MAX_TASKS) {
        signals.push("estimate".into());
        why.push(format!(
            "this team's recent runs put it at up to {runs} runs"
        ));
    }
    if signals.is_empty() {
        return None;
    }
    let reason = match why.len() {
        1 => why[0].clone(),
        _ => {
            let last = why.pop().unwrap_or_default();
            format!("{} and {last}", why.join(", "))
        }
    };
    let mut r = reason;
    if let Some(c) = r.get(..1) {
        r = format!("{}{}", c.to_uppercase(), &r[1..]);
    }
    Some(VoyageSuggestion {
        reason: format!("{r}. A voyage runs it in order, in milestones, with a forecast."),
        signals,
    })
}

#[cfg(test)]
mod tests;
