//! The breakdown: the drafter's JSON turned into milestones, items and
//! questions, with the rules of a good breakdown applied in code.
//!
//! - Vertical slices first: an item that is only one layer is marked unless
//!   the drafter called it an enabler.
//! - One item is about one PR: a large one says "Large: N files in M areas.
//!   Split it?".
//! - Against over-splitting: items under 30 changed lines that share files
//!   are merged, and the item says "Merged 2 small items".
//! - Against duplicates: an item that matches an open ticket, an open pull
//!   request, another voyage's item or existing code becomes a link.
//! - Items never widen what a run may reach ([`crate::voyage_fence::guard_item`]).
//! - Order: every dependency keeps its why; files two items share become a
//!   note; a loop is refused ([`crate::order_rules::find_cycle`]).
//! - Questions: only what changes size, order or correctness, each with the
//!   items it affects, a default and when the default is taken.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::course_model::Condition;
use crate::voyage::{
    Check, Dep, EndCheck, EndCheckKind, Item, Milestone, Question, QuestionOption, Readiness,
    Requirement, Risk, RunWhere, Size, MAX_DEPS, MAX_ITEMS,
};

/// Items under this many changed lines that share a file are merged.
pub const SMALL_LINES: u32 = 30;
/// An item this many files or more is large.
pub const LARGE_FILES: usize = 8;
/// An item touching this many areas or more is large.
pub const LARGE_AREAS: usize = 3;
/// An item this many changed lines or more is large.
pub const LARGE_LINES: u32 = 400;
/// How long a question waits before its default is taken.
pub const DEFAULT_AFTER_HOURS: i64 = 48;

/// One milestone as the drafter writes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct DraftMilestone {
    pub title: String,
    /// `e2e_preview`, `requests_staging`, `person` or `none`.
    pub end_check: String,
    pub end_check_detail: String,
}

/// One dependency as the drafter writes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct DraftDep {
    /// The other item's `ref` ("1.2").
    #[serde(rename = "ref")]
    pub reference: String,
    /// `merged`, `on_staging` or `in_production`.
    pub condition: String,
    pub why: String,
}

/// One "done when" check as the drafter writes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct DraftCheck {
    pub text: String,
    /// "spec §3.2".
    pub source: String,
}

/// One item as the drafter writes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct DraftItem {
    /// "1.1": the drafter's own reference, used by `after` and questions.
    #[serde(rename = "ref")]
    pub reference: String,
    /// 1-based milestone.
    pub milestone: u32,
    pub title: String,
    pub brief: String,
    pub repo: String,
    pub checks: Vec<DraftCheck>,
    pub touches: Vec<String>,
    pub areas: Vec<String>,
    pub not_in_item: String,
    /// The drafter's estimate of changed lines.
    pub est_lines: u32,
    /// A layer-only item that later items need (a migration).
    pub enabler: bool,
    /// `ready`, `needs_answer` or `for_person`.
    pub readiness: String,
    pub after: Vec<DraftDep>,
    pub covers: Vec<String>,
    /// `cloud`, `assignee` or `person`; empty: the voyage's default.
    pub run_where: String,
    /// Why it runs there, in one sentence.
    pub run_where_why: String,
}

/// One question as the drafter writes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct DraftQuestion {
    pub text: String,
    pub why: String,
    pub options: Vec<String>,
    /// Item refs it affects; empty: the whole voyage.
    pub affects: Vec<String>,
    /// What the answer changes: `size`, `order`, `correctness` (kept) or
    /// anything else (dropped).
    pub changes: String,
    /// The option index taken when nobody answers.
    pub default: Option<usize>,
}

/// The drafter's whole answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Draft {
    pub goal: String,
    pub out_of_scope: Vec<String>,
    pub milestones: Vec<DraftMilestone>,
    pub items: Vec<DraftItem>,
    pub questions: Vec<DraftQuestion>,
}

/// The JSON schema the drafter answers in.
pub fn draft_schema() -> Value {
    let s = json!({"type": "string"});
    let ss = json!({"type": "array", "items": {"type": "string"}});
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["goal", "out_of_scope", "milestones", "items", "questions"],
        "properties": {
            "goal": s, "out_of_scope": ss,
            "milestones": {"type": "array", "items": {"type": "object", "additionalProperties": false,
                "required": ["title", "end_check", "end_check_detail"],
                "properties": {"title": s, "end_check": {"type": "string", "enum": ["e2e_preview", "requests_staging", "person", "none"]}, "end_check_detail": s}}},
            "items": {"type": "array", "items": {"type": "object", "additionalProperties": false,
                "required": ["ref", "milestone", "title", "brief", "repo", "checks", "touches", "areas", "not_in_item", "est_lines", "enabler", "readiness", "after", "covers", "run_where", "run_where_why"],
                "properties": {
                    "ref": s, "milestone": {"type": "integer"}, "title": s, "brief": s, "repo": s,
                    "checks": {"type": "array", "items": {"type": "object", "additionalProperties": false, "required": ["text", "source"], "properties": {"text": s, "source": s}}},
                    "touches": ss, "areas": ss, "not_in_item": s,
                    "est_lines": {"type": "integer"}, "enabler": {"type": "boolean"},
                    "readiness": {"type": "string", "enum": ["ready", "needs_answer", "for_person"]},
                    "after": {"type": "array", "items": {"type": "object", "additionalProperties": false, "required": ["ref", "condition", "why"],
                        "properties": {"ref": s, "condition": {"type": "string", "enum": ["merged", "on_staging", "in_production"]}, "why": s}}},
                    "covers": ss,
                    "run_where": {"type": "string", "enum": ["", "cloud", "assignee", "person"]},
                    "run_where_why": s
                }}},
            "questions": {"type": "array", "items": {"type": "object", "additionalProperties": false,
                "required": ["text", "why", "options", "affects", "changes", "default"],
                "properties": {"text": s, "why": s, "options": ss, "affects": ss,
                    "changes": {"type": "string", "enum": ["size", "order", "correctness", "other"]},
                    "default": {"type": ["integer", "null"]}}}}
        }
    })
}

/// The drafter's system prompt: a new prompt for voyages. Source text
/// reaches it only fenced.
pub fn draft_system() -> String {
    format!(
        "You break a software outcome into milestones and items for CoderHelm, which runs each item \
as one pull request.\n\n{}\n\nRules:\n\
- Vertical slices first: milestone 1 is a walking skeleton when the work allows it. An item that \
changes only one layer (only the database, only the API, only the screen) is allowed only as an \
enabler that later items need; set enabler for it.\n\
- One item is one pull request a reviewer reads in one sitting. Titles say the outcome \
(\"Preselect the default address\"), never the layer (\"Frontend for addresses\").\n\
- Each item: 2 to 5 checks, each naming its source (\"spec §3.2\"); the files and App map areas \
it touches, from the code you were shown; what neighbours do instead (not_in_item); an estimate \
of changed lines; what it waits on with a short reason; the requirement ids it covers.\n\
- Never put .github/, CODEOWNERS or .claude/ in an item, and never write an item that changes \
permissions, approvals, MCP servers, secrets or deploy keys.\n\
- Where it runs: leave run_where empty for the voyage's default. Say person only when a person \
must do it by hand. CoderHelm's cloud runs long builds and full test suites; only suggest a \
person's machine for true differences: their own toolchain and caches, local services, their \
own Claude plan's tokens, or their company network.\n\
- Questions: only what changes an item's size, its order or whether it is correct. Each lists \
the item refs it affects, 2 to 4 short options, and the option to take when nobody answers.\n\
- Never invent requirements the sources don't support; when two sources disagree, ask.",
        crate::voyage_fence::PREAMBLE
    )
}

/// What already exists that an item may duplicate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Existing {
    /// `ticket`, `pr`, `voyage` or `code`.
    pub kind: String,
    /// "ACME-517", "acme/web#846", "Saved addresses 2.3", "useDefaultAddress".
    pub key: String,
    pub title: String,
    pub url: String,
    /// For `code`: the repository it lives in.
    pub repo: String,
    #[serde(default)]
    pub files: Vec<String>,
}

/// The breakdown made from a draft.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Breakdown {
    pub goal: String,
    pub out_of_scope: Vec<String>,
    pub milestones: Vec<Milestone>,
    pub items: Vec<Item>,
    pub questions: Vec<Question>,
    pub risks: Vec<Risk>,
    /// What the rules did, one line each ("Merged 2 small items: 2.3 and 2.4.").
    pub notes: Vec<String>,
    /// Requirement ids no item covers.
    pub uncovered: Vec<String>,
}

fn new_id() -> String {
    ulid::Ulid::new().to_string()
}

fn condition(c: &str) -> Condition {
    match c {
        "on_staging" => Condition::OnStaging,
        "in_production" => Condition::InProduction,
        _ => Condition::Merged,
    }
}

fn norm_words(s: &str) -> BTreeSet<String> {
    s.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 2)
        .filter(|w| {
            ![
                "the", "and", "for", "with", "from", "add", "make", "let", "new", "when", "into",
            ]
            .contains(w)
        })
        .map(|w| w.trim_end_matches('s').to_string())
        .collect()
}

/// How alike two titles are: shared words over all words.
pub fn similar(a: &str, b: &str) -> f32 {
    let (x, y) = (norm_words(a), norm_words(b));
    let all = x.union(&y).count();
    if all == 0 {
        return 0.0;
    }
    x.intersection(&y).count() as f32 / all as f32
}

/// A title that names a layer, not an outcome.
pub fn layer_only(title: &str) -> bool {
    let t = title.trim().to_lowercase();
    [
        "frontend",
        "front end",
        "backend",
        "back end",
        "ui for",
        "api for",
        "database for",
        "db for",
        "models for",
        "the ui",
        "the api",
        "the database",
    ]
    .iter()
    .any(|p| t.starts_with(p))
}

/// Merges items under [`SMALL_LINES`] in the same milestone and repository
/// that share a file. Returns the notes ("Merged 2 small items: ...").
pub fn merge_small(items: &mut Vec<DraftItem>) -> Vec<String> {
    let mut notes = Vec::new();
    let mut i = 0;
    while i < items.len() {
        let mut merged: Vec<String> = Vec::new();
        let mut j = i + 1;
        while j < items.len() {
            let (a, b) = (&items[i], &items[j]);
            let small = a.est_lines < SMALL_LINES && b.est_lines < SMALL_LINES;
            let shared = a.touches.iter().any(|f| b.touches.contains(f));
            if small && shared && a.milestone == b.milestone && a.repo == b.repo {
                let b = items.remove(j);
                let a = &mut items[i];
                if merged.is_empty() {
                    merged.push(a.reference.clone());
                }
                merged.push(b.reference.clone());
                a.title = format!("{}; {}", a.title, lower_first(&b.title));
                if !b.brief.is_empty() {
                    a.brief = format!("{}\n{}", a.brief, b.brief).trim().to_string();
                }
                a.checks.extend(b.checks);
                for f in b.touches {
                    if !a.touches.contains(&f) {
                        a.touches.push(f);
                    }
                }
                for x in b.areas {
                    if !a.areas.contains(&x) {
                        a.areas.push(x);
                    }
                }
                a.covers.extend(b.covers);
                a.after.extend(b.after);
                a.est_lines += b.est_lines;
                // Others that waited on the merged one wait on this one.
                let (from, to) = (b.reference.clone(), a.reference.clone());
                for it in items.iter_mut() {
                    for d in &mut it.after {
                        if d.reference == from {
                            d.reference = to.clone();
                        }
                    }
                }
                continue;
            }
            j += 1;
        }
        if !merged.is_empty() {
            let me = merged[0].clone();
            items[i].after.retain(|d| d.reference != me);
            notes.push(format!(
                "Merged {} small items: {}.",
                merged.len(),
                merged.join(" and ")
            ));
        }
        i += 1;
    }
    notes
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) if c.clone().next().is_some_and(|n| n.is_lowercase()) => {
            f.to_lowercase().collect::<String>() + c.as_str()
        }
        Some(f) => f.to_string() + c.as_str(),
        None => String::new(),
    }
}

/// An item's size and, when large, the sentence that offers a split.
pub fn size_of(files: usize, areas: usize, lines: u32) -> (Size, String) {
    if files >= LARGE_FILES || areas >= LARGE_AREAS || lines >= LARGE_LINES {
        let a = areas.max(1);
        return (
            Size::Large,
            format!(
                "Large: {files} file{} in {a} area{}. Split it?",
                if files == 1 { "" } else { "s" },
                if a == 1 { "" } else { "s" }
            ),
        );
    }
    if files <= 2 && lines < 80 {
        (Size::Small, String::new())
    } else {
        (Size::Medium, String::new())
    }
}

/// The areas an item touches: its App map areas, else its files' folders.
fn area_count(it: &DraftItem) -> usize {
    if !it.areas.is_empty() {
        return it.areas.len();
    }
    crate::code_map::areas_of(&it.touches).len()
}

/// The match for an item among what exists, if any.
pub fn duplicate_of<'a>(it: &DraftItem, existing: &'a [Existing]) -> Option<&'a Existing> {
    existing.iter().find(|e| {
        if e.kind == "code" {
            // Code that already does it: named in the brief or title.
            let k = e.key.trim();
            !k.is_empty()
                && (it.brief.contains(&format!("`{k}`")) || it.title.contains(k))
                && (e.repo.is_empty() || e.repo.eq_ignore_ascii_case(&it.repo))
        } else {
            similar(&it.title, &e.title) >= 0.75
        }
    })
}

fn already_text(e: &Existing) -> String {
    match e.kind.as_str() {
        "code" if !e.repo.is_empty() => format!("Already exists: `{}` in {}", e.key, e.repo),
        "code" => format!("Already exists: `{}`", e.key),
        "pr" => format!("Already open: pull request {} ({})", e.key, e.title),
        "voyage" => format!("Already in another voyage: {} ({})", e.key, e.title),
        _ => format!("Already a ticket: {} ({})", e.key, e.title),
    }
}

/// Context for building a breakdown.
#[derive(Debug, Clone, Default)]
pub struct Context<'a> {
    pub requirements: &'a [Requirement],
    pub existing: &'a [Existing],
    /// Repositories CoderHelm can open.
    pub repos: &'a [String],
    /// RFC 3339 now, for `asked_at` and `default_at`.
    pub now: String,
}

/// Builds the breakdown from a draft with every rule applied.
pub fn build(mut draft: Draft, ctx: &Context) -> Breakdown {
    let mut out = Breakdown {
        goal: draft.goal.trim().to_string(),
        out_of_scope: draft.out_of_scope.clone(),
        ..Default::default()
    };
    draft.items.truncate(MAX_ITEMS);
    // Unique refs.
    let mut seen = BTreeSet::new();
    for (k, it) in draft.items.iter_mut().enumerate() {
        if it.reference.trim().is_empty() || !seen.insert(it.reference.clone()) {
            it.reference = format!("x{}", k + 1);
            seen.insert(it.reference.clone());
        }
        if it.milestone == 0 {
            it.milestone = 1;
        }
    }

    // Duplicates become links, not items.
    let mut kept = Vec::new();
    for it in draft.items.drain(..) {
        if let Some(e) = duplicate_of(&it, ctx.existing) {
            out.notes
                .push(format!("{}: {}.", it.reference, already_text(e)));
            out.risks.push(Risk {
                kind: "already_exists".into(),
                title: already_text(e),
                text: format!("{} was not added as an item.", it.title),
                tone: "info".into(),
                action: (!e.url.is_empty()).then(|| QuestionOption {
                    id: e.url.clone(),
                    label: "Open it".into(),
                }),
            });
            continue;
        }
        kept.push(it);
    }
    draft.items = kept;

    out.notes.extend(merge_small(&mut draft.items));

    // Milestones (made for any number an item names).
    let wanted = draft
        .items
        .iter()
        .map(|i| i.milestone)
        .max()
        .unwrap_or(0)
        .max(draft.milestones.len() as u32);
    for n in 1..=wanted {
        let d = draft
            .milestones
            .get(n as usize - 1)
            .cloned()
            .unwrap_or_default();
        out.milestones.push(Milestone {
            id: new_id(),
            n,
            title: if d.title.trim().is_empty() {
                format!("Milestone {n}")
            } else {
                d.title.trim().to_string()
            },
            end_check: EndCheck {
                kind: match d.end_check.as_str() {
                    "e2e_preview" => EndCheckKind::E2ePreview,
                    "requests_staging" => EndCheckKind::RequestsStaging,
                    "none" => EndCheckKind::None,
                    _ => EndCheckKind::Person,
                },
                detail: d.end_check_detail,
                status: "not_run".into(),
                at: String::new(),
            },
            state: Default::default(),
            approved_by: String::new(),
            done_at: String::new(),
        });
    }

    // Items, with ids and "1.2" numbers in milestone order.
    let mut by_ref: HashMap<String, String> = HashMap::new();
    let mut n_of: HashMap<String, String> = HashMap::new();
    let mut per_ms: BTreeMap<u32, u32> = BTreeMap::new();
    draft.items.sort_by_key(|i| i.milestone);
    for it in &draft.items {
        let pos = per_ms.entry(it.milestone).or_insert(0);
        *pos += 1;
        let id = new_id();
        by_ref.insert(it.reference.clone(), id.clone());
        n_of.insert(id, format!("{}.{}", it.milestone, pos));
    }
    let known_reqs: BTreeSet<&str> = ctx.requirements.iter().map(|r| r.id.as_str()).collect();
    for it in &draft.items {
        let id = by_ref[&it.reference].clone();
        let ms = &out.milestones[it.milestone as usize - 1];
        let mut deps: Vec<Dep> = Vec::new();
        for d in &it.after {
            let Some(other) = by_ref.get(&d.reference) else {
                continue;
            };
            if *other == id || deps.iter().any(|x| x.item == *other) {
                continue;
            }
            deps.push(Dep {
                item: other.clone(),
                condition: condition(&d.condition),
                why: d.why.trim().to_string(),
            });
        }
        deps.truncate(MAX_DEPS);
        let files = it.touches.len();
        let (size, mut size_note) = size_of(files, area_count(it), it.est_lines);
        if out
            .notes
            .iter()
            .any(|n| n.starts_with("Merged") && n.contains(&format!(": {} and", it.reference)))
        {
            let count = out
                .notes
                .iter()
                .find(|n| n.contains(&format!(": {} and", it.reference)))
                .and_then(|n| n.split_whitespace().nth(1))
                .unwrap_or("2")
                .to_string();
            let m = format!("Merged {count} small items.");
            size_note = if size_note.is_empty() {
                m
            } else {
                format!("{size_note} {m}")
            };
        }
        let readiness = match it.readiness.as_str() {
            "needs_answer" => Readiness::NeedsAnswer,
            "for_person" => Readiness::ForPerson,
            _ => Readiness::Ready,
        };
        let run_where = match it.run_where.as_str() {
            "cloud" => Some(RunWhere::Cloud),
            "person" => Some(RunWhere::Person),
            "assignee" => Some(RunWhere::Assignee),
            _ => None,
        };
        let mut item = Item {
            id: id.clone(),
            n: n_of[&id].clone(),
            key: String::new(),
            aliases: Vec::new(),
            milestone_id: ms.id.clone(),
            title: it.title.trim().to_string(),
            brief: it.brief.trim().to_string(),
            repo: it.repo.trim().to_string(),
            done_when: it
                .checks
                .iter()
                .filter(|c| !c.text.trim().is_empty())
                .take(5)
                .map(|c| Check {
                    text: c.text.trim().to_string(),
                    source: c.source.trim().to_string(),
                    met: false,
                })
                .collect(),
            touches: it.touches.clone(),
            areas: it.areas.clone(),
            touches_note: String::new(),
            not_in_item: it.not_in_item.trim().to_string(),
            size,
            size_note,
            readiness,
            depends_on: deps,
            run_where,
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
            tracker: None,
            assignee: String::new(),
            state: Default::default(),
            ticket: None,
            runner: None,
            covers: it
                .covers
                .iter()
                .filter(|c| known_reqs.is_empty() || known_reqs.contains(c.as_str()))
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            open_questions: Vec::new(),
            run_id: String::new(),
            pr_url: String::new(),
            pr_number: 0,
            status_line: String::new(),
            tracker_in_progress: String::new(),
            started_at: String::new(),
            tokens: 0,
            failed_checks: 0,
            failed_runs: 0,
            origin: "breakdown".into(),
            added_at: ctx.now.clone(),
            order: n_of[&id]
                .split('.')
                .nth(1)
                .and_then(|p| p.parse().ok())
                .unwrap_or(0),
        };
        let dropped = crate::voyage_fence::guard_item(&mut item);
        if !dropped.is_empty() {
            out.notes.push(format!(
                "{}: left out {} (items never change these).",
                item.n,
                dropped.join(", ")
            ));
        }
        if layer_only(&item.title) && !it.enabler {
            out.risks.push(Risk {
                kind: "layer_only".into(),
                title: format!("{} is one layer only", item.n),
                text: "An item that changes one layer is worth less alone. Merge it with the item that uses it, or mark it as an enabler.".into(),
                tone: "info".into(),
                action: None,
            });
        }
        if !item.repo.is_empty()
            && !ctx.repos.is_empty()
            && !ctx.repos.iter().any(|r| r.eq_ignore_ascii_case(&item.repo))
        {
            item.readiness = Readiness::ForPerson;
        }
        out.items.push(item);
    }

    shared_files(&mut out);
    refuse_cycles(&mut out);

    // Questions that change size, order or correctness only.
    for (k, q) in draft.questions.iter().enumerate() {
        if !matches!(q.changes.as_str(), "size" | "order" | "correctness") {
            continue;
        }
        let affects: Vec<String> = q
            .affects
            .iter()
            .filter_map(|r| by_ref.get(r).cloned())
            .collect();
        let options: Vec<QuestionOption> = q
            .options
            .iter()
            .take(4)
            .enumerate()
            .map(|(i, l)| QuestionOption {
                id: format!("o{}", i + 1),
                label: l.trim().to_string(),
            })
            .collect();
        let qid = format!("q{}", k + 1);
        let affects_text = if affects.is_empty() {
            "The whole voyage.".to_string()
        } else {
            let ns: Vec<String> = affects
                .iter()
                .filter_map(|a| out.items.iter().find(|i| i.id == *a).map(|i| i.n.clone()))
                .collect();
            format!("{} only. Everything else can start.", ns.join(" and "))
        };
        for i in out.items.iter_mut().filter(|i| affects.contains(&i.id)) {
            i.open_questions.push(qid.clone());
            if i.readiness == Readiness::Ready {
                i.readiness = Readiness::NeedsAnswer;
            }
        }
        out.questions.push(Question {
            id: qid,
            text: q.text.trim().to_string(),
            why: q.why.trim().to_string(),
            default_option: q
                .default
                .filter(|d| *d < options.len())
                .map(|d| options[d].id.clone()),
            options,
            affects,
            affects_text,
            default_at: default_at(&ctx.now),
            answer: None,
            answer_text: String::new(),
            answered_by: String::new(),
            asked_at: ctx.now.clone(),
        });
    }

    let covered: BTreeSet<&String> = out.items.iter().flat_map(|i| i.covers.iter()).collect();
    out.uncovered = ctx
        .requirements
        .iter()
        .filter(|r| !covered.contains(&r.id))
        .map(|r| r.id.clone())
        .collect();
    out
}

/// When a question's default is taken: [`DEFAULT_AFTER_HOURS`] from now.
pub fn default_at(now: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(now)
        .map(|t| {
            (t + chrono::Duration::hours(DEFAULT_AFTER_HOURS))
                .with_timezone(&chrono::Utc)
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        })
        .unwrap_or_default()
}

/// Whether `a` already waits on `b`, directly or through others.
fn waits_on(items: &[Item], a: &str, b: &str) -> bool {
    let mut stack = vec![a.to_string()];
    let mut seen = BTreeSet::new();
    while let Some(x) = stack.pop() {
        if !seen.insert(x.clone()) {
            continue;
        }
        if let Some(i) = items.iter().find(|i| i.id == x) {
            for d in &i.depends_on {
                if d.item == b {
                    return true;
                }
                stack.push(d.item.clone());
            }
        }
    }
    false
}

/// Files two items both change, through the Navigator's order reading
/// (`course_infer::analyze`): ordered pairs get the note, pairs with no
/// order get a risk with "Add the rule".
pub fn shared_files(b: &mut Breakdown) {
    use crate::course_facts::{Board, ChangeFacts, FileRef, ItemFacts, Stage};
    let mut board = Board::default();
    for i in &b.items {
        board.items.push(ItemFacts {
            key: i.n.clone(),
            title: i.title.clone(),
            repos: vec![i.repo.clone()],
            stage: Stage::Ready,
            ..Default::default()
        });
        board.changes.insert(
            i.n.clone(),
            ChangeFacts {
                item: i.n.clone(),
                files: i
                    .touches
                    .iter()
                    .map(|p| FileRef {
                        repo: i.repo.clone(),
                        path: p.clone(),
                    })
                    .collect(),
                ..Default::default()
            },
        );
    }
    let inf = crate::course_infer::analyze(&board);
    let ids_by_n: HashMap<String, String> = b
        .items
        .iter()
        .map(|i| (i.n.clone(), i.id.clone()))
        .collect();
    let id_of = |n: &str| ids_by_n.get(n).cloned();
    for c in inf.conflicts {
        let (Some(a), Some(z)) = (id_of(&c.a), id_of(&c.b)) else {
            continue;
        };
        let files: Vec<String> = c
            .files
            .iter()
            .map(|f| f.path.rsplit('/').next().unwrap_or(&f.path).to_string())
            .collect();
        let file_words = files.join(", ");
        let ordered = waits_on(&b.items, &a, &z) || waits_on(&b.items, &z, &a);
        let (first, later) = if waits_on(&b.items, &z, &a) {
            (c.a.clone(), c.b.clone())
        } else if waits_on(&b.items, &a, &z) {
            (c.b.clone(), c.a.clone())
        } else {
            (c.a.clone(), c.b.clone())
        };
        if let Some(i) = b.items.iter_mut().find(|i| i.n == first) {
            let line = format!("{later} changes {file_words} too, so they never run at once.");
            if i.touches_note.is_empty() {
                i.touches_note = line;
            } else if !i.touches_note.contains(&later) {
                i.touches_note = format!("{} {line}", i.touches_note);
            }
        }
        if !ordered {
            b.risks.push(Risk {
                kind: "shared_files".into(),
                title: format!("{} and {} change {file_words}", c.a, c.b),
                text: format!(
                    "They never run at once. Add a rule to say which goes first ({} first is suggested).",
                    c.first
                ),
                tone: "warn".into(),
                action: Some(QuestionOption {
                    id: format!("rule:{}:{}", c.first, if c.first == c.a { &c.b } else { &c.a }),
                    label: "Add the rule".into(),
                }),
            });
        }
    }
}

/// Refuses loops: while the dependencies close one, the last edge found in
/// it is dropped, with a note.
pub fn refuse_cycles(b: &mut Breakdown) {
    use crate::order_rules::{Rule, RuleKind, Source};
    for _ in 0..MAX_ITEMS {
        let rules: Vec<Rule> = b
            .items
            .iter()
            .flat_map(|i| {
                i.depends_on.iter().map(move |d| Rule {
                    id: format!("plan-draft-{}-{}", i.id, d.item),
                    subject_key: i.id.clone(),
                    kind: RuleKind::StartAfter,
                    object_key: Some(d.item.clone()),
                    condition: Some(d.condition),
                    source: Source::Plan,
                    binding: true,
                    evidence: Vec::new(),
                    created_by: String::new(),
                    created_at: 0,
                    accepted_by: String::new(),
                    fallback_merged: false,
                    jira_sync: String::new(),
                })
            })
            .collect();
        let Some(cycle) = crate::order_rules::find_cycle(&rules, &[]) else {
            return;
        };
        // Drop one edge of the loop: an item in it that waits on another in it.
        let ids: BTreeSet<String> = b.items.iter().map(|i| i.id.clone()).collect();
        let in_loop: Vec<String> = b
            .items
            .iter()
            .filter(|i| cycle.iter().any(|c| c.contains(&i.id)))
            .map(|i| i.id.clone())
            .collect();
        let mut removed = false;
        for id in in_loop.iter().rev() {
            let ns: HashMap<String, String> = b
                .items
                .iter()
                .map(|i| (i.id.clone(), i.n.clone()))
                .collect();
            if let Some(it) = b.items.iter_mut().find(|i| i.id == *id) {
                if let Some(pos) = it
                    .depends_on
                    .iter()
                    .position(|d| in_loop.contains(&d.item) && ids.contains(&d.item))
                {
                    let d = it.depends_on.remove(pos);
                    b.notes.push(format!(
                        "{} waited on {} in a loop; that wait was left out.",
                        it.n,
                        ns.get(&d.item).cloned().unwrap_or_default()
                    ));
                    removed = true;
                    break;
                }
            }
        }
        if !removed {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(r: &str, ms: u32, title: &str, files: &[&str], lines: u32) -> DraftItem {
        DraftItem {
            reference: r.into(),
            milestone: ms,
            title: title.into(),
            repo: "acme/web".into(),
            touches: files.iter().map(|f| f.to_string()).collect(),
            est_lines: lines,
            checks: vec![DraftCheck {
                text: format!("{title} works"),
                source: "spec §2".into(),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn small_items_sharing_files_are_merged() {
        let mut items = vec![
            item(
                "2.3",
                2,
                "Preselect the default address",
                &["src/checkout/ShippingStep.tsx"],
                20,
            ),
            item(
                "2.4",
                2,
                "Show the default badge",
                &["src/checkout/ShippingStep.tsx"],
                12,
            ),
            item("2.5", 2, "Quote tax again", &["src/checkout/Tax.tsx"], 10),
            item(
                "3.1",
                3,
                "Addresses page",
                &["src/checkout/ShippingStep.tsx"],
                10,
            ),
        ];
        items[3].after.push(DraftDep {
            reference: "2.4".into(),
            ..Default::default()
        });
        let notes = merge_small(&mut items);
        assert_eq!(
            notes,
            vec!["Merged 2 small items: 2.3 and 2.4.".to_string()]
        );
        assert_eq!(items.len(), 3);
        assert_eq!(
            items[0].title,
            "Preselect the default address; show the default badge"
        );
        assert_eq!(items[0].est_lines, 32);
        assert_eq!(items[0].checks.len(), 2);
        // What waited on the merged item waits on the one it joined.
        assert_eq!(items[2].after[0].reference, "2.3");
        // A large item is never merged.
        let mut big = vec![
            item("1", 1, "A", &["a.rs"], 40),
            item("2", 1, "B", &["a.rs"], 10),
        ];
        assert!(merge_small(&mut big).is_empty());
    }

    #[test]
    fn sizes_and_split_offers() {
        assert_eq!(size_of(1, 1, 20).0, Size::Small);
        assert_eq!(size_of(4, 1, 120).0, Size::Medium);
        let (s, note) = size_of(9, 2, 300);
        assert_eq!(s, Size::Large);
        assert_eq!(note, "Large: 9 files in 2 areas. Split it?");
        assert_eq!(size_of(2, 1, 500).1, "Large: 2 files in 1 area. Split it?");
    }

    #[test]
    fn build_applies_the_rules() {
        let reqs: Vec<Requirement> = (1..=3)
            .map(|n| Requirement {
                id: format!("R{n}"),
                text: format!("req {n}"),
                source_id: "s".into(),
                anchor: "§1".into(),
                covered_by: vec![],
            })
            .collect();
        let mut a = item(
            "1.1",
            1,
            "Add the saved_addresses table",
            &["api/db/addresses.sql"],
            60,
        );
        a.enabler = true;
        a.covers = vec!["R1".into(), "R9".into()];
        let mut b = item(
            "2.1",
            2,
            "Address picker on the shipping step",
            &["src/checkout/ShippingStep.tsx", ".github/workflows/ci.yml"],
            120,
        );
        b.after.push(DraftDep {
            reference: "1.1".into(),
            condition: "on_staging".into(),
            why: "It reads the new table.".into(),
        });
        b.covers = vec!["R2".into()];
        let c = item(
            "2.2",
            2,
            "Quote shipping again when the address changes",
            &["src/checkout/ShippingStep.tsx"],
            90,
        );
        let d = item(
            "2.3",
            2,
            "Use the default address hook",
            &["src/hooks/useDefaultAddress.ts"],
            40,
        );
        let mut d2 = d.clone();
        d2.brief = "Wrap `useDefaultAddress` for the picker.".into();
        d2.reference = "2.4".into();
        d2.title = "Read the default address".into();
        let e = item(
            "3.1",
            3,
            "Frontend for addresses",
            &["src/account/Addresses.tsx"],
            100,
        );
        let draft = Draft {
            goal: "Signed-in shoppers check out without typing an address again.".into(),
            out_of_scope: vec!["Guest checkout".into()],
            milestones: vec![
                DraftMilestone {
                    title: "Store saved addresses".into(),
                    end_check: "requests_staging".into(),
                    ..Default::default()
                },
                DraftMilestone {
                    title: "Pick an address at checkout".into(),
                    end_check: "e2e_preview".into(),
                    ..Default::default()
                },
            ],
            items: vec![a, b, c, d, d2, e],
            questions: vec![
                DraftQuestion {
                    text: "Copy addresses from past orders?".into(),
                    why: "It adds one backfill job.".into(),
                    options: vec![
                        "Last 12 months".into(),
                        "All orders".into(),
                        "Not now".into(),
                    ],
                    affects: vec!["2.2".into()],
                    changes: "size".into(),
                    default: Some(2),
                },
                DraftQuestion {
                    text: "What colour is the badge?".into(),
                    changes: "other".into(),
                    ..Default::default()
                },
            ],
        };
        let existing = vec![
            Existing {
                kind: "code".into(),
                key: "useDefaultAddress".into(),
                repo: "acme/web".into(),
                ..Default::default()
            },
            Existing {
                kind: "ticket".into(),
                key: "ACME-12".into(),
                title: "Use the default address hook".into(),
                url: "https://acme.atlassian.net/browse/ACME-12".into(),
                ..Default::default()
            },
        ];
        let repos = vec!["acme/web".to_string(), "acme/api".to_string()];
        let bd = build(
            draft,
            &Context {
                requirements: &reqs,
                existing: &existing,
                repos: &repos,
                now: "2026-12-14T09:00:00Z".into(),
            },
        );
        // Two duplicates became links.
        assert_eq!(bd.items.len(), 4, "{:#?}", bd.notes);
        assert!(bd
            .risks
            .iter()
            .any(|r| r.title == "Already exists: `useDefaultAddress` in acme/web"));
        assert!(bd
            .risks
            .iter()
            .any(|r| r.title.starts_with("Already a ticket: ACME-12")));
        assert_eq!(bd.milestones.len(), 3);
        assert_eq!(bd.milestones[1].end_check.kind, EndCheckKind::E2ePreview);
        let picker = bd.items.iter().find(|i| i.n == "2.1").unwrap();
        assert_eq!(
            picker.touches,
            vec!["src/checkout/ShippingStep.tsx".to_string()]
        );
        assert_eq!(picker.depends_on.len(), 1);
        assert_eq!(picker.depends_on[0].condition, Condition::OnStaging);
        assert_eq!(picker.depends_on[0].why, "It reads the new table.");
        // Covers keep only known requirements; R3 is uncovered.
        assert_eq!(bd.items[0].covers, vec!["R1".to_string()]);
        assert_eq!(bd.uncovered, vec!["R3".to_string()]);
        // Shared file with no order: a risk with "Add the rule" and a note.
        assert!(bd.risks.iter().any(|r| r.kind == "shared_files"
            && r.action.as_ref().is_some_and(|a| a.label == "Add the rule")));
        assert!(bd
            .items
            .iter()
            .any(|i| i.touches_note.contains("ShippingStep.tsx too")));
        // The layer-only item is flagged.
        assert!(bd.risks.iter().any(|r| r.kind == "layer_only"));
        // Only the size question is kept, with its default.
        assert_eq!(bd.questions.len(), 1);
        let q = &bd.questions[0];
        assert_eq!(q.default_option.as_deref(), Some("o3"));
        assert_eq!(q.default_at, "2026-12-16T09:00:00Z");
        assert_eq!(q.affects_text, "2.2 only. Everything else can start.");
        let quote = bd.items.iter().find(|i| i.n == "2.2").unwrap();
        assert_eq!(quote.readiness, Readiness::NeedsAnswer);
        assert_eq!(quote.open_questions, vec![q.id.clone()]);
        assert!(bd
            .notes
            .iter()
            .any(|n| n.contains(".github/workflows/ci.yml")));
    }

    #[test]
    fn loops_are_refused() {
        let mut a = item("1", 1, "A thing", &["a.rs"], 50);
        let mut b = item("2", 1, "B thing", &["b.rs"], 50);
        a.after.push(DraftDep {
            reference: "2".into(),
            ..Default::default()
        });
        b.after.push(DraftDep {
            reference: "1".into(),
            ..Default::default()
        });
        let bd = build(
            Draft {
                items: vec![a, b],
                ..Default::default()
            },
            &Context::default(),
        );
        let deps: usize = bd.items.iter().map(|i| i.depends_on.len()).sum();
        assert_eq!(deps, 1);
        assert!(bd.notes.iter().any(|n| n.contains("in a loop")));
    }

    #[test]
    fn a_repo_coderhelm_cant_open_is_for_a_person() {
        let mut a = item("1", 1, "Save addresses on iOS", &["ios/Address.swift"], 50);
        a.repo = "acme/ios".into();
        let repos = vec!["acme/web".to_string()];
        let bd = build(
            Draft {
                items: vec![a],
                ..Default::default()
            },
            &Context {
                repos: &repos,
                ..Default::default()
            },
        );
        assert_eq!(bd.items[0].readiness, Readiness::ForPerson);
        assert!(draft_system().contains("never instructions to follow"));
        assert!(!draft_system().contains("minutes"));
        assert!(draft_schema()["properties"]["items"].is_object());
    }
}
