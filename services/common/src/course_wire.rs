//! Navigator's brain, wired to the engine.
//!
//! The engine (`course_view`) gathers one team's board. The brain
//! (`course_suggest::Brain`) reads that board joined with what only the
//! gateway can fetch: who the viewer is by a proven Jira link, who each
//! ticket is assigned to, what the fit checklist needs of each ticket, which
//! checks fail on each pull request and whether it is in the merge queue,
//! and what each plan and pull request adds and uses (`course_facts`).
//!
//! Everything here is pure: the gateway reads Jira, DynamoDB and GitHub's
//! records into a [`TeamRead`] and calls [`answer`]. The same call serves the
//! page, the MCP tools, Chat and For you, so they cannot disagree.
//!
//! A team's rows are read through [`team_rows`], which drops any row that is
//! not the asking team's, so nothing of another team reaches the brain.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::Value;

use crate::course_facts::{
    self as cf, ChangeFacts, Extras, Person, PrExtra, ReviewerCandidate, RunNote, Source,
    TeamHistory, TicketInfo, Viewer,
};
use crate::course_model::{CourseFacts, Suggestion};
use crate::course_stuck::StuckDetail;
use crate::course_suggest::{parse_action, Accept, Brain};
use crate::course_view::{self, Input, Insight};
use crate::messages::CourseFactsItem;
use crate::pr_history::History;
use crate::pr_record::PrRecord;

/// Items one fact-reading message carries (the worker reads this many).
pub const MESSAGE_ITEMS: usize = 60;

/// Everything one answer is built from.
#[derive(Debug, Clone, Default)]
pub struct TeamRead {
    /// The engine's board (Jira, runs, pull requests, rules, states).
    pub input: Input,
    /// The signed-in person: their GitHub login, and their Jira account when a
    /// signed code proved the link (a match or a pick is not proof).
    pub viewer: Viewer,
    /// What the fit checklist reads of each ticket, by key.
    pub tickets: BTreeMap<String, TicketInfo>,
    /// What each run waits for or failed on, by run id.
    pub run_notes: BTreeMap<String, RunNote>,
    /// The team's pull request records.
    pub records: Vec<PrRecord>,
    /// The team's closed pull requests (the sample every threshold learns from).
    pub history: Vec<History>,
    /// The team's rows of stored change facts, as the table returned them.
    pub fact_rows: Vec<HashMap<String, AttributeValue>>,
}

/// The change facts among `rows` that belong to `team` and were read with the
/// current schema. A row of another team, or one that can't be read, is
/// dropped.
pub fn team_rows(team: &str, rows: &[HashMap<String, AttributeValue>]) -> Vec<ChangeFacts> {
    rows.iter()
        .filter(|r| cf::row_belongs_to(team, r))
        .filter_map(|r| r.get("body").and_then(|b| b.as_s().ok()))
        .filter_map(|b| serde_json::from_str::<ChangeFacts>(b).ok())
        .filter(|f| !f.item.is_empty())
        .collect()
}

/// What each item's plan and pull request add and use, by ticket key: both
/// sources joined (the pull request's facts win over the plan's). Facts read
/// with an older schema are left out: they would be read again.
pub fn changes_of(
    stored: &[ChangeFacts],
    keys: &BTreeSet<String>,
) -> BTreeMap<String, ChangeFacts> {
    let mut by: BTreeMap<String, (Option<&ChangeFacts>, Option<&ChangeFacts>)> = BTreeMap::new();
    for f in stored.iter().filter(|f| f.schema == cf::SCHEMA) {
        let key = f.item.to_ascii_uppercase();
        if !keys.contains(&key) {
            continue;
        }
        let e = by.entry(key).or_default();
        match f.source {
            Source::Plan => e.0 = Some(f),
            Source::Diff => e.1 = Some(f),
        }
    }
    by.into_iter()
        .filter_map(|(k, (plan, diff))| {
            let joined = match (plan, diff) {
                (Some(p), Some(d)) => ChangeFacts::merge(p, d),
                (Some(x), None) | (None, Some(x)) => x.clone(),
                (None, None) => return None,
            };
            let mut joined = joined;
            joined.item = k.clone();
            Some((k, joined))
        })
        .collect()
}

/// Who each ticket is assigned to, by key. The GitHub login is known only for
/// the viewer's own tickets (their proven link); for anyone else it stays
/// empty, and the brain names them by their Jira name.
pub fn people_of(input: &Input, viewer: &Viewer) -> BTreeMap<String, Person> {
    input
        .raw
        .iter()
        .filter(|r| !r.assignee_id.is_empty())
        .map(|r| {
            let mine = viewer
                .jira_account
                .as_deref()
                .is_some_and(|a| !a.is_empty() && a == r.assignee_id);
            (
                r.key.clone(),
                Person {
                    account_id: r.assignee_id.clone(),
                    login: if mine {
                        viewer.login.clone()
                    } else {
                        String::new()
                    },
                },
            )
        })
        .collect()
}

/// The brain's inputs beyond the engine's facts.
pub fn extras_of(r: &TeamRead) -> Extras {
    let keys: BTreeSet<String> = r.input.raw.iter().map(|i| i.key.clone()).collect();
    let stored = team_rows(&r.input.team_id, &r.fact_rows);
    let open: Vec<PrRecord> = r
        .records
        .iter()
        .filter(|p| p.status == "open")
        .cloned()
        .collect();
    let reviewers: Vec<ReviewerCandidate> = cf::reviewers_from(&r.history, &open);
    Extras {
        viewer: (!r.viewer.login.is_empty() || r.viewer.jira_account.is_some())
            .then(|| r.viewer.clone()),
        people: people_of(&r.input, &r.viewer),
        tickets: r.tickets.clone(),
        prs: r
            .records
            .iter()
            .map(|p| (format!("{}#{}", p.repo, p.number), PrExtra::from_record(p)))
            .collect(),
        runs: r.run_notes.clone(),
        changes: changes_of(&stored, &keys),
        history: TeamHistory::from_histories(&r.history),
        reviewers,
    }
}

/// The Navigator answer for one team: the page's JSON, and what a caller needs
/// to act on it (the brain, the engine's facts, the stuck items with who they
/// concern).
pub struct Answer {
    pub value: Value,
    pub brain: Brain,
    pub facts: CourseFacts,
    pub stuck: Vec<StuckDetail>,
    /// The suggestions the page shows, with their typed actions.
    pub suggestions: Vec<Suggestion>,
}

/// One call, everything: the inferred rules with their evidence, the stuck
/// items, the suggestions and the forecast, in the shape of `GET /api/navigator`.
pub fn answer(r: &TeamRead, now: i64) -> Answer {
    let brain = Brain::new(extras_of(r));
    let cycle = course_view::cycle_times(&r.input.runs, &r.input.prs);
    let facts = course_view::facts_of(&r.input, &cycle);
    let stuck = brain.stuck_detail(&facts, now);
    let insight = Insight {
        inference: brain.analysis(&facts),
        forecast: Some(brain.forecast(&facts, now)),
        stuck: stuck.clone(),
    };
    let value = course_view::build_with(&r.input, &brain, Some(&insight), now);
    let proposed = {
        use crate::course_model::CourseBrain;
        brain.infer(&facts)
    };
    let suggestions = course_view::visible_suggestions(&r.input, &brain, &facts, &proposed, now);
    Answer {
        value,
        brain,
        facts,
        stuck,
        suggestions,
    }
}

/// What accepting `s` does, and whether the viewer may: the action is read
/// from the suggestion computed now, never from a request, and a ticket's
/// action needs the ticket to be the viewer's by a proven link.
pub fn accept_of(a: &Answer, s: &Suggestion) -> Result<Accept, String> {
    let accept = parse_action(&s.action)?;
    a.brain.authorize(&a.facts, &accept)?;
    Ok(accept)
}

/// The items whose plan or pull request Navigator should read again: the
/// pull request's head changed (or was never read), the plan was never read or
/// was read with an older schema, or a run moved after the plan was read.
/// Finished items are left alone.
pub fn queue_items(r: &TeamRead, repo_of: &BTreeMap<String, String>) -> Vec<CourseFactsItem> {
    let stored = team_rows(&r.input.team_id, &r.fact_rows);
    let find = |key: &str, source: Source| {
        stored
            .iter()
            .find(|f| f.item.eq_ignore_ascii_case(key) && f.source == source)
    };
    let mut out = Vec::new();
    for raw in &r.input.raw {
        if raw.category == "done" {
            continue;
        }
        let key = raw.key.as_str();
        let runs: Vec<&course_view::RunIn> = r
            .input
            .runs
            .iter()
            .filter(|x| x.ticket.eq_ignore_ascii_case(key))
            .collect();
        let plan_facts = find(key, Source::Plan);
        let newest_run = runs
            .iter()
            .map(|x| x.fact.last_event_at.max(x.created_at))
            .max();
        let plan = !runs.is_empty()
            && match plan_facts {
                None => true,
                Some(f) => f.schema != cf::SCHEMA || newest_run.is_some_and(|t| t > f.read_at),
            };
        // The pull request that matters: the newest open one, else the newest
        // merged one. A closed, unmerged one says nothing of the work.
        let pr = r
            .input
            .prs
            .iter()
            .filter(|p| p.tickets.iter().any(|t| t.eq_ignore_ascii_case(key)))
            .filter(|p| matches!(p.fact.state.as_str(), "open" | "draft" | "merged"))
            .max_by_key(|p| (p.fact.state != "merged", p.ready_at.max(p.fact.merged_at)));
        let (mut pr_repo, mut pr_number, mut pr_head) = (String::new(), 0u64, String::new());
        if let Some(p) = pr {
            let head = r
                .records
                .iter()
                .find(|x| x.repo.eq_ignore_ascii_case(&p.fact.repo) && x.number == p.fact.number)
                .map(|x| x.head_sha.clone())
                .filter(|h| !h.is_empty())
                .unwrap_or_else(|| p.fact.head_sha.clone());
            if !head.is_empty() && !cf::is_fresh(find(key, Source::Diff), &head) {
                pr_repo = p.fact.repo.clone();
                pr_number = p.fact.number;
                pr_head = head;
            }
        }
        if !plan && pr_number == 0 {
            continue;
        }
        out.push(CourseFactsItem {
            key: key.to_string(),
            repo: repo_of.get(key).cloned().unwrap_or_default(),
            plan,
            pr_repo,
            pr_number,
            pr_head_sha: pr_head,
        });
    }
    out
}

/// The queued items cut into messages the worker reads one at a time.
pub fn messages(
    team: &str,
    installation_id: u64,
    items: Vec<CourseFactsItem>,
) -> Vec<crate::messages::CourseFactsMessage> {
    items
        .chunks(MESSAGE_ITEMS)
        .map(|c| crate::messages::CourseFactsMessage {
            team_id: team.to_string(),
            installation_id,
            items: c.to_vec(),
        })
        .collect()
}
