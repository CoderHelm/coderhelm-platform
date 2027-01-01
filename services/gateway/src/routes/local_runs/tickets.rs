//! The person's own tickets on their machine, and starting one with them
//! (`runner_api::tickets`).
//!
//! - `GET /api/runner/tickets`: the team's kept sprint, filtered to the
//!   person's own tickets and the ones nobody has, and the open GitHub issues
//!   assigned to them; each with where its newest run stands. No model, and
//!   Jira is asked only for a key that isn't in the sprint.
//! - `POST /api/runner/tickets/start`: the ticket's one run, already with
//!   the person. It takes the same claim every other run of a ticket takes
//!   (`common::one_run_store`), so of two people, two windows, or a person
//!   and CoderHelm, one gets the ticket and the others hear who has it. The
//!   run is written as a taken-over one from the start (`session`): nothing
//!   is queued, no round starts and no model is called. Its brief and its
//!   ticket are kept like any round's, so the person can give it back
//!   (`handed`) and CoderHelm goes on from there on the run's own branch.
//!
//! Who may start is `common::start_work`'s rule, as for every other start:
//! an active member whose role may, who can write to the repository, within
//! the team's limits. The ticket is theirs or nobody's.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use common::git_conventions as gc;
use common::local_runs::store::{self, person_of};
use common::messages::{TicketMessage, TicketSource};
use common::one_run;
use common::one_run_store::{ClaimTable, Taken};
use common::run_status;
use common::start_work::{self as sw, World};
use runner_api::machines::LocalState;
use runner_api::run::{Brief, CloneGrant, Limits, RoundKind};
use runner_api::tickets::{
    StartWithMe, StartedWithMe, TicketList, TicketRow, TicketState, MAX_TICKETS,
};
use runner_api::{ErrorBody, ErrorCode};
use serde_json::Value;

use super::runner::{caller, mint_read_token, Caller};
use super::session::{gh_get, person_has_it, person_holder};
use super::{fail, ok, rfc, tables, unavailable, Shared};
use crate::routes::foryou::{repo_hints, sprint_ticket};
use crate::routes::foryou_link::user_of;
use crate::routes::run_start::{parse_ticket, TicketRef};
use crate::routes::{chat_work_tickets, course, team_jira, ticket_details, trigger_gate};
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

/// The audit log's word.
pub const STARTED: &str = "local_run_started_with_person";
/// The run record's field that says a person started it for themselves. Its
/// `local_branch` is the run's branch from the first moment.
pub const FIELD_STARTED: &str = common::local_runs::route::FIELD_PERSON_STARTED;
/// The round the run's brief is kept as: the first.
const ROUND: u32 = 1;
/// GitHub's search answers in this time or the list goes without it.
const ISSUES_WAIT: Duration = Duration::from_secs(3);
/// The team's newest runs looked through for tickets the person has that are
/// in no sprint, and for where a project's work went before.
const NEWEST: i32 = 150;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn st<'a>(i: &'a Item, k: &str) -> &'a str {
    i.get(k).and_then(|v| v.as_s().ok()).map_or("", |v| v)
}

fn num(i: &Item, k: &str) -> i64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

// ── Where a ticket stands ────────────────────────────────────────────────

/// What a ticket's runs say of it now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Standing {
    pub state: TicketState,
    pub run_id: String,
    pub doing: String,
    /// What to do when the run can't be taken over ([`instead`]).
    pub instead: String,
    /// The person's id, when another one has it.
    pub person: String,
    pub who: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub repo: String,
}

/// The words for what CoderHelm does with a run.
fn doing(run: &Item) -> String {
    match st(run, "status") {
        run_status::QUEUED => "starting".into(),
        run_status::AWAITING_CI => "checks".into(),
        run_status::AWAITING_CHANGE => crate::routes::foryou::waiting_of(run)
            .map(|w| format!("waits for {}", w.what))
            .unwrap_or_else(|| "waiting".into()),
        _ => match crate::routes::foryou::stage_of(run).0 {
            "planning" => "planning",
            "ci" => "checks",
            _ => "coding",
        }
        .into(),
    }
}

/// What a run on a person's machine waits for, in the list. `mine`: that
/// person reads it.
fn waiting(w: store::Wait, mine: bool) -> &'static str {
    use store::Wait as W;
    match (w, mine) {
        (W::Machine, true) => "waits for your machine",
        (W::Machine, false) => "waits for a machine",
        (W::PlanReset, true) => "waits for your Claude plan",
        (W::PlanReset, false) => "waits for a Claude plan",
        (W::Start, true) => "waits for you to start it",
        (W::Start, false) => "waits to be started",
        (W::Interrupted, true) => "interrupted, waits for you",
        (W::Interrupted, false) => "interrupted",
        (W::Files, true) => "waits for you, about files",
        (W::Files, false) => "waits, about files",
    }
}

/// What a run that goes on by itself waits for: the plan, the team's tokens
/// or its model, never a person's answer. `None`: it waits for a person.
fn waits_for(run: &Item) -> Option<String> {
    use common::token_room::{PauseKind, PLAN_BUILD_MINUTES};
    let p = common::run_wait::WaitingOn::of_item(run)?.pause?;
    let words = match p.kind {
        PauseKind::PlanLimit if p.limit == PLAN_BUILD_MINUTES => "waits, no build minutes left",
        PauseKind::PlanLimit => "waits, no runs left",
        PauseKind::TokenLimit | PauseKind::TokenRoom | PauseKind::DailyLimit => {
            "waits, token limit reached"
        }
        PauseKind::NoModelKey => "waits for a model key",
        PauseKind::ProviderRefused => "waits, model key refused",
        PauseKind::ProviderBusy => "waits for the model",
    };
    Some(words.into())
}

/// What `me` can do about CoderHelm's run when they can't take it over, as
/// the takeover itself would refuse it. Empty: they can.
fn instead(run: &Item, me: &str) -> String {
    let rec = common::local_runs::store::RunRecord::from_item(run);
    let assignee = st(run, common::local_runs::route::FIELD_ASSIGNEE);
    match super::session::cant_take(&rec, assignee, me) {
        None => String::new(),
        Some(super::session::CantTake::Checked(why)) => why.into(),
        Some(_) if waits_for(run).is_some() => CLOSE_IT.into(),
        Some(_) if st(run, "status") == run_status::NEEDS_INPUT => {
            "Answer it on its page, or close it there to do the ticket yourself.".into()
        }
        Some(_) => {
            format!("This run isn't on your machine. {CLOSE_IT}")
        }
    }
}

/// [`instead`] for what the run's row doesn't tell: finished work that waits
/// for its machine's check.
pub(super) async fn look_closer(state: &AppState, team: &str, runs: &[Item], at: &mut Standing) {
    let offered = matches!(at.state, TicketState::CoderHelm | TicketState::NeedsAnswer);
    if !offered || !at.instead.is_empty() {
        return;
    }
    let Some(run) = runs.iter().find(|r| st(r, "run_id") == at.run_id) else {
        return;
    };
    let rec = common::local_runs::store::RunRecord::from_item(run);
    if let Some(why) = super::session::not_yet(&tables(state), team, &rec).await {
        at.instead = why;
    }
}

/// Closing a run works in every state it can be in while it isn't over.
const CLOSE_IT: &str = "Close it on its page to do the ticket yourself.";

/// Where the ticket's runs leave it, for `me`. A person's own work comes
/// first, then a run that works, then one that waits for an answer, then an
/// open pull request. `Ready`: none of them. A run that never started because
/// an earlier one had the ticket says nothing.
pub fn standing(runs: &[Item], me: &str, now: chrono::DateTime<chrono::Utc>) -> Standing {
    let mut runs: Vec<&Item> = runs
        .iter()
        .filter(|r| trigger_gate::gave_way_to(r).is_none())
        .collect();
    runs.sort_by(|a, b| st(b, "run_id").cmp(st(a, "run_id")));
    let of = |r: &Item, state: TicketState| Standing {
        state,
        run_id: st(r, "run_id").into(),
        repo: st(r, "repo").into(),
        pr_number: num(r, "pr_number").max(0) as u64,
        pr_url: st(r, "pr_url").into(),
        ..Standing::default()
    };
    let held = |r: &&&Item| person_of(r).is_some();
    if let Some(r) = runs.iter().find(held) {
        let by = st(r, "local_taken_over_by");
        if by == me {
            return of(r, TicketState::WithYou);
        }
        return Standing {
            person: by.into(),
            who: if st(r, "runner_person") == by {
                st(r, "runner_person_name").into()
            } else {
                String::new()
            },
            ..of(r, TicketState::WithSomeone)
        };
    }
    if let Some(r) = runs
        .iter()
        .find(|r| trigger_gate::in_flight(st(r, "status"), store::idle_hours(r, now)))
    {
        let mine = st(r, "runner_person") == me;
        return Standing {
            doing: match store::waits_for(r, now.timestamp()) {
                Some(w) => waiting(w, mine).into(),
                None => doing(r),
            },
            instead: instead(r, me),
            ..of(r, TicketState::CoderHelm)
        };
    }
    let Some(r) = runs.first() else {
        return Standing::default();
    };
    if st(r, "status") == run_status::NEEDS_INPUT {
        if let Some(doing) = waits_for(r) {
            return Standing {
                doing,
                instead: instead(r, me),
                ..of(r, TicketState::CoderHelm)
            };
        }
        return Standing {
            instead: instead(r, me),
            ..of(r, TicketState::NeedsAnswer)
        };
    }
    // Letting a run go, or cancelling it, leaves its pull request open.
    let open = [run_status::COMPLETED, run_status::CANCELLED].contains(&st(r, "status"))
        && num(r, "pr_number") > 0
        && st(r, "pr_outcome").is_empty();
    if open {
        return of(r, TicketState::PullRequest);
    }
    Standing {
        repo: st(r, "repo").into(),
        ..Standing::default()
    }
}

/// Why the person can't start the ticket now, from where it stands. `None`:
/// they can, or they have it already.
fn stands_in_the_way(key: &str, at: &Standing) -> Option<String> {
    let who = if at.who.is_empty() {
        "Someone else on your team"
    } else {
        &at.who
    };
    match at.state {
        TicketState::WithSomeone => Some(format!("{who} is working on {key} already.")),
        TicketState::CoderHelm => Some(format!(
            "CoderHelm is on {key} already ({}). {}",
            at.doing,
            match at.instead.as_str() {
                "" => "Take that run over to go on yourself.",
                i => i,
            }
        )),
        TicketState::NeedsAnswer => Some(format!(
            "CoderHelm started {key} and waits for an answer. Answer it, or close it on its page to do the ticket yourself."
        )),
        TicketState::PullRequest => Some(format!(
            "{key} has a pull request open, #{}. Go on there.",
            at.pr_number
        )),
        _ => None,
    }
}

// ── The list ─────────────────────────────────────────────────────────────

/// Whether `word` finds the ticket: its key or its title, any case.
fn found_by(word: &str, key: &str, title: &str) -> bool {
    let w = word.trim().to_lowercase();
    w.is_empty() || key.to_lowercase().contains(&w) || title.to_lowercase().contains(&w)
}

/// An `https` address, or nothing.
fn safe_url(u: &str) -> String {
    if u.starts_with("https://") && !u.chars().any(|c| c.is_control() || c.is_whitespace()) {
        u.to_string()
    } else {
        String::new()
    }
}

/// The sprint's tickets for the person: without a search, their unfinished
/// ones and then the unfinished ones nobody has, each in the board's order,
/// as For you shows them. A search looks at every ticket of the sprint.
pub fn board_rows(issues: &[Value], account: &str, site: &str, word: &str) -> Vec<TicketRow> {
    let done: BTreeMap<&str, bool> = issues
        .iter()
        .filter_map(|i| Some((i["key"].as_str()?, i["status_category"] == "done")))
        .collect();
    let rows = |mine: bool| {
        issues
            .iter()
            .filter(move |i| {
                let who = i["assignee_id"].as_str().unwrap_or("");
                if mine {
                    who == account
                } else {
                    who != account && (who.is_empty() || !word.trim().is_empty())
                }
            })
            .filter_map(|i| {
                let key = i["key"].as_str()?;
                let title = i["summary"].as_str().unwrap_or("");
                let finished = i["status_category"] == "done";
                if (finished && word.trim().is_empty()) || !found_by(word, key, title) {
                    return None;
                }
                let other = i["assignee_id"].as_str().unwrap_or("");
                let other = !other.is_empty() && other != account;
                Some(TicketRow {
                    key: key.into(),
                    title: title.into(),
                    url: if chat_work_tickets::valid_key(key) && !site.is_empty() {
                        safe_url(&format!("{site}/browse/{key}"))
                    } else {
                        String::new()
                    },
                    state: match (finished, other) {
                        (true, _) => TicketState::Done,
                        (_, true) => TicketState::WithSomeone,
                        _ => TicketState::Ready,
                    },
                    who: if other {
                        i["assignee"].as_str().unwrap_or("").into()
                    } else {
                        String::new()
                    },
                    waits_for: i["blocked_by"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .filter(|b| done.get(b) == Some(&false))
                        .map(str::to_string)
                        .collect(),
                    mine: !other && i["assignee_id"].as_str() == Some(account),
                    ..TicketRow::default()
                })
            })
            .collect::<Vec<_>>()
    };
    let mut out = rows(true);
    out.extend(rows(false));
    out
}

/// The open issues GitHub's search found, in repositories on for runs.
pub fn issue_rows(items: &[Value], on: &[String], word: &str) -> Vec<TicketRow> {
    items
        .iter()
        .filter_map(|i| {
            let repo = i["repository_url"]
                .as_str()?
                .rsplit_once("/repos/")
                .map(|(_, r)| r)?;
            let repo = on.iter().find(|r| r.eq_ignore_ascii_case(repo))?;
            let key = format!("{repo}#{}", i["number"].as_u64()?);
            let title = i["title"].as_str().unwrap_or("");
            if i["pull_request"].is_object() || !found_by(word, &key, title) {
                return None;
            }
            Some(TicketRow {
                key,
                title: title.into(),
                url: safe_url(i["html_url"].as_str().unwrap_or("")),
                repo: repo.clone(),
                mine: true,
                ..TicketRow::default()
            })
        })
        .collect()
}

/// A run's ticket id and repository for a row's key.
fn run_key(key: &str) -> (String, Option<String>) {
    match key.rsplit_once('#') {
        Some((repo, number)) => (format!("GH-{number}"), Some(repo.to_string())),
        None => (key.to_string(), None),
    }
}

/// The ticket's runs, in its repository for a GitHub issue.
async fn runs_of(state: &AppState, team: &str, key: &str) -> Result<Vec<Item>, String> {
    let (id, repo) = run_key(key);
    let out = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
        .expression_attribute_values(":tid", s(team))
        .expression_attribute_values(":ticket", s(&id))
        .send()
        .await
        .map_err(|e| DisplayErrorContext(&e).to_string())?;
    Ok(out
        .items
        .unwrap_or_default()
        .into_iter()
        .filter(|i| {
            repo.as_deref()
                .is_none_or(|r| st(i, "repo").eq_ignore_ascii_case(r))
        })
        .collect())
}

/// The team's newest runs.
async fn newest_runs(state: &AppState, team: &str) -> Vec<Item> {
    let r = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", s(team))
        .scan_index_forward(false)
        .limit(NEWEST)
        .send()
        .await;
    r.ok().and_then(|o| o.items).unwrap_or_default()
}

/// The person's tickets in runs they have that no other list names.
fn also_with_me(runs: &[Item], me: &str, have: &[TicketRow], word: &str) -> Vec<TicketRow> {
    let mut out: Vec<TicketRow> = Vec::new();
    for r in runs {
        if person_of(r).is_none() || st(r, "local_taken_over_by") != me {
            continue;
        }
        let key = match st(r, "ticket_id").strip_prefix("GH-") {
            Some(number) => format!("{}#{number}", st(r, "repo")),
            None => st(r, "ticket_id").to_string(),
        };
        let listed = |l: &[TicketRow]| l.iter().any(|t| t.key == key);
        if key.is_empty() || listed(have) || listed(&out) || !found_by(word, &key, st(r, "title")) {
            continue;
        }
        out.push(TicketRow {
            key,
            title: st(r, "title").into(),
            repo: st(r, "repo").into(),
            mine: true,
            ..TicketRow::default()
        });
    }
    out
}

/// Puts a ticket's standing on its row.
fn place(row: &mut TicketRow, at: Standing) {
    // Finished in the tracker, or somebody else's there: a run that ended
    // changes neither.
    if at.state == TicketState::Ready {
        if row.repo.is_empty() && row.repos.is_empty() {
            row.repo = at.repo;
        }
        return;
    }
    row.state = at.state;
    row.run_id = at.run_id;
    row.doing = at.doing;
    row.instead = at.instead;
    row.who = at.who;
    row.pr_number = at.pr_number;
    row.pr_url = safe_url(&at.pr_url);
    if !at.repo.is_empty() {
        row.repo = at.repo;
        row.repos.clear();
    }
}

/// `?q=`.
#[derive(Debug, Default, serde::Deserialize)]
pub struct Search {
    #[serde(default)]
    pub q: String,
}

/// The note's words for a tracker the list went without.
const LINK_JIRA: &str =
    "CoderHelm doesn't know which Jira account is yours. Link it on For you in the dashboard, and your Jira tickets show here.";

/// Said only to a person who sees no ticket at all.
/// An admin is given the page to connect it on.
pub fn no_jira(admin: bool) -> String {
    use common::local_runs::links::absolute;
    let why = "Jira isn't connected to CoderHelm, so only GitHub issues show here.";
    if admin {
        let app = common::public_urls::app_url_from_env();
        let page = absolute(app, "/settings/integrations/jira");
        return format!("{why} Connect it: {page}");
    }
    format!("{why} An admin connects it in Settings, Integrations.")
}

/// What the tracker gave.
#[derive(Default)]
struct FromJira {
    rows: Vec<TicketRow>,
    hints: BTreeMap<String, Value>,
    as_of: i64,
    note: String,
    failed: bool,
    /// The team has no Jira connected.
    none: bool,
}

async fn from_jira(state: &Arc<AppState>, c: &Caller, word: &str) -> FromJira {
    let team = c.member.team_id.as_str();
    let (jira, projects) = tokio::join!(
        chat_work_tickets::load(state, team),
        course::team_projects(state, team)
    );
    let Some(app) = jira.app.as_ref() else {
        return FromJira {
            none: true,
            ..FromJira::default()
        };
    };
    // As For you shows their sprint; acting on a ticket asks for proof.
    let account = crate::identity::shown_jira(state, &c.member, &user_of(&c.member)).await;
    let Some(account) = account else {
        return FromJira {
            note: LINK_JIRA.into(),
            ..FromJira::default()
        };
    };
    let keys: Vec<String> = projects.into_iter().map(|(k, _)| k).collect();
    if keys.is_empty() {
        return FromJira {
            note: "No Jira project is on for CoderHelm yet. An admin turns one on in Settings, Integrations.".into(),
            ..FromJira::default()
        };
    }
    match team_jira::read(state, team, app, &keys, None, false).await {
        Ok(served) => {
            let mut issues = served.board.issues.clone();
            // A key that isn't in the sprint is looked up by itself.
            let key = word.trim().to_ascii_uppercase();
            let known = |l: &[Value]| l.iter().any(|i| i["key"].as_str() == Some(&key));
            if chat_work_tickets::valid_key(&key) && !known(&issues) {
                let http = team_jira::http_for(team);
                let one = [key.clone()];
                if let Ok(l) = chat_work_tickets::ask_jira(&*http, app, &one, None).await {
                    issues.extend(l.into_iter().filter(|i| i["key"].as_str() == Some(&key)));
                }
            }
            FromJira {
                rows: board_rows(&issues, &account, &app.site, word),
                hints: issues
                    .into_iter()
                    .filter_map(|i| Some((i["key"].as_str()?.to_string(), i)))
                    .collect(),
                as_of: served.board.at,
                note: if served.board.truncated && word.trim().is_empty() {
                    "The sprint has more tickets than CoderHelm reads at once. Search for one by its key.".into()
                } else {
                    String::new()
                },
                failed: false,
                none: false,
            }
        }
        Err(team_jira::Missing::Old) => FromJira {
            note: "Your Jira site runs an older CoderHelm app that can't list a sprint. An admin updates it in Atlassian Administration.".into(),
            failed: true,
            ..FromJira::default()
        },
        Err(team_jira::Missing::Failed(e)) => FromJira {
            note: format!("Jira couldn't be read: {}.", e.trim_end_matches('.')),
            failed: true,
            ..FromJira::default()
        },
    }
}

/// The open issues assigned to the person on GitHub. `None`: not read.
async fn from_github(state: &AppState, login: &str, team: &str) -> Option<Vec<Value>> {
    if login.is_empty() || !login.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Some(Vec::new());
    }
    let installation = super::session::team_installation(state, team).await?;
    let read = async {
        let token = super::installation_token(state, installation).await.ok()?;
        let path = format!("/search/issues?q=is:issue+is:open+assignee:{login}&sort=updated&per_page={MAX_TICKETS}");
        match gh_get(state, &token, &path, false).await {
            Ok((200, v)) => v["items"].as_array().cloned(),
            _ => None,
        }
    };
    tokio::time::timeout(ISSUES_WAIT, read).await.ok()?
}

/// `GET /api/runner/tickets`: the person's tickets and the ones nobody has.
#[utoipa::path(get, path = "/api/runner/tickets", tag = "Runner",
    params(("q" = Option<String>, Query, description = "Only tickets whose key or title has this, finished ones too")),
    responses((status = 200, body = TicketList), (status = 403, body = ErrorBody)))]
pub async fn list(
    State(state): State<Shared>,
    headers: HeaderMap,
    Query(q): Query<Search>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if c.member.require_role(1).is_err() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::AccessDenied,
            "Your role doesn't allow starting runs, so there are no tickets to work on here.",
        );
    }
    ok(apart(|| list_for(&state, &c, &q.q)).await)
}

async fn list_for(state: &Arc<AppState>, c: &Caller, word: &str) -> TicketList {
    let word = common::truncate_str(word.trim(), 100).to_string();
    let team = c.member.team_id.clone();
    let me = c.member.sub.clone();
    let login = c.member.github_login.clone().unwrap_or_default();
    let (jira, issues, runs, repos) = tokio::join!(
        apart(|| from_jira(state, c, &word)),
        apart(|| from_github(state, &login, &team)),
        newest_runs(state, &team),
        crate::routes::brain::load_repos(state, &team),
    );
    let on: Vec<String> = repos.into_iter().map(|r| r.name).collect();
    let mut rows = jira.rows;
    for r in &mut rows {
        let Some(raw) = jira.hints.get(&r.key) else {
            continue;
        };
        let (mut named, _) = repo_hints(&sprint_ticket(raw), &on, &runs);
        named.retain(|n| on.iter().any(|o| o.eq_ignore_ascii_case(n)));
        match named.as_slice() {
            [one] => r.repo = one.clone(),
            _ => r.repos = named,
        }
    }
    let mut note = jira.note;
    let mut failed = jira.failed;
    match &issues {
        Some(l) => rows.extend(issue_rows(l, &on, &word)),
        None => {
            failed = true;
            if note.is_empty() {
                note = "GitHub's issues couldn't be read just now.".into();
            }
        }
    }
    let mut also = also_with_me(&runs, &me, &rows, &word);
    also.append(&mut rows);
    let mut rows = also;
    let total = rows.len() as u32;
    if jira.none && note.is_empty() && rows.is_empty() && word.is_empty() {
        note = no_jira(c.member.require_role(3).is_ok());
    }
    rows.truncate(MAX_TICKETS);
    let now = chrono::Utc::now();
    let stands = |key: String| {
        let (team, me) = (&team, &me);
        async move {
            let runs = runs_of(state, team, &key).await?;
            let mut at = standing(&runs, me, now);
            look_closer(state, team, &runs, &mut at).await;
            Ok::<_, String>(at)
        }
    };
    let standings = futures::future::join_all(rows.iter().map(|r| stands(r.key.clone()))).await;
    for (r, at) in rows.iter_mut().zip(standings) {
        match at {
            Ok(at) => place(r, at),
            Err(e) => {
                tracing::warn!(ticket = %r.key, error = %e, "A ticket's runs weren't read for the list");
                failed = true;
                if note.is_empty() {
                    note = "Some tickets couldn't be checked for runs just now.".into();
                }
            }
        }
    }
    TicketList {
        tickets: rows,
        total,
        as_of: match jira.as_of {
            0 if failed => String::new(),
            0 => rfc(super::now()),
            at => rfc(at),
        },
        note,
        failed,
        repos: on,
    }
}

// ── Starting one with the person ─────────────────────────────────────────

/// A ticket as read just now.
#[derive(Debug, Clone, Default)]
struct Ticket {
    /// The key a person sees.
    key: String,
    /// The run record's ticket id.
    id: String,
    title: String,
    /// The ticket's own text.
    body: String,
    /// Its newest comments and linked tickets, for the person's session.
    around: String,
    kind: Option<String>,
    number: u64,
    /// Its repositories, as far as they are known.
    repos: Vec<String>,
}

fn no(message: &str) -> Response {
    fail(StatusCode::CONFLICT, ErrorCode::Invalid, message)
}

/// A `start_work` refusal as the runner reads it.
fn refused(r: sw::Refusal) -> Response {
    let status = StatusCode::from_u16(r.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let code = match status {
        StatusCode::FORBIDDEN => ErrorCode::AccessDenied,
        StatusCode::TOO_MANY_REQUESTS => ErrorCode::RateLimited,
        s if s.is_server_error() => ErrorCode::Unavailable,
        _ => ErrorCode::Invalid,
    };
    fail(status, code, &r.message())
}

/// Whether the ticket is the person's to start: assigned to their account,
/// or to nobody. `name`: the assignee's, as Jira says it.
fn theirs(key: &str, assignee_id: Option<&str>, name: &str, account: &str) -> Result<(), String> {
    match assignee_id {
        Some(a) if !a.is_empty() && a == account => Ok(()),
        Some("") => Ok(()),
        // An answer that doesn't name an account says at least that nobody
        // is on it.
        None if name.is_empty() => Ok(()),
        _ if name.is_empty() => Err(format!("{key} is assigned to someone else.")),
        None => Err(format!(
            "{key} is assigned to {name}, and CoderHelm can't tell whether that is you."
        )),
        _ => Err(format!("{key} is assigned to {name}.")),
    }
}

async fn jira_ticket(state: &Arc<AppState>, c: &Caller, key: &str) -> Result<Ticket, Response> {
    let team = c.member.team_id.as_str();
    let proof = crate::identity::jira_proof(state, team, &user_of(&c.member)).await;
    let Some(account) = proof.proven().map(str::to_string) else {
        return Err(no(
            "CoderHelm can't be sure which Jira account is yours yet. Confirm it once on For you in the dashboard, then start the ticket.",
        ));
    };
    let read = ticket_details::gather(state, team, key).await;
    // Who has it now is only Jira's to say: the board CoderHelm keeps can be
    // days old.
    if let Some(why) = &read.jira_off {
        tracing::warn!(ticket = %key, error = %why, "A ticket wasn't read from Jira, so it wasn't started");
        return Err(no(&format!(
            "{key} couldn't be read from Jira just now, so nothing was started. Try again in a moment."
        )));
    }
    let Some(asked) = read.jira.as_ref() else {
        return Err(no(&format!(
            "CoderHelm couldn't read {key} in Jira, so nothing was started. It may have moved to another project, or CoderHelm may not have access to it. Try again in a moment."
        )));
    };
    let raw = read.board.as_ref().unwrap_or(asked);
    let assignee = asked["assignee_id"]
        .as_str()
        .or_else(|| raw["assignee_id"].as_str());
    let name = asked["assignee"]
        .as_str()
        .or_else(|| raw["assignee"].as_str())
        .unwrap_or("")
        .trim();
    // Taken off everyone since the board was read.
    let assignee = if asked["assignee"].as_str() == Some("") {
        Some("")
    } else {
        assignee
    };
    theirs(key, assignee, name, &account).map_err(|m| no(&m))?;
    let t = read.ticket();
    if t.category == "done" {
        return Err(no(&format!("{key} is finished in Jira already.")));
    }
    let mut around = String::new();
    let comments = read.comment_lines();
    if !comments.is_empty() {
        around.push_str("Newest comments:\n");
        for l in &comments {
            around.push_str(&format!("- {l}\n"));
        }
    }
    let linked = read.linked();
    if !linked.is_empty() {
        around.push_str("Linked tickets:\n");
        for l in &linked {
            let v = |k: &str| l[k].as_str().unwrap_or("").to_string();
            around.push_str(
                format!(
                    "- {} {} {} {}",
                    v("relation"),
                    v("key"),
                    v("summary"),
                    v("status")
                )
                .trim_end(),
            );
            around.push('\n');
        }
    }
    let mut runs = newest_runs(state, team).await;
    runs.extend(read.runs.iter().cloned());
    let mut repos = repo_hints(&t, &read.team_repos, &runs).0;
    if repos.is_empty() {
        repos.extend(
            read.runs
                .iter()
                .map(|r| st(r, "repo").to_string())
                .find(|r| r.contains('/')),
        );
    }
    Ok(Ticket {
        key: key.into(),
        id: key.into(),
        title: t.title,
        body: t.description,
        around,
        kind: Some(t.issue_type).filter(|k| !k.is_empty()),
        number: 0,
        repos,
    })
}

async fn github_ticket(
    state: &AppState,
    login: &str,
    token: &str,
    repo: &str,
    number: u64,
) -> Result<Ticket, Response> {
    let key = format!("{repo}#{number}");
    let read = gh_get(
        state,
        token,
        &format!("/repos/{repo}/issues/{number}"),
        false,
    )
    .await;
    let issue = match read {
        Ok((200, v)) => v,
        Ok((403 | 404 | 410, _)) => {
            return Err(no(&format!(
                "CoderHelm can't see {key}. Check the number, and that the repository is connected to CoderHelm."
            )))
        }
        Ok((status, _)) => return Err(unavailable("GitHub issue not read", status)),
        Err(e) => return Err(unavailable("GitHub issue not read", e)),
    };
    if issue["pull_request"].is_object() {
        return Err(no(&format!("{key} is a pull request, not a ticket.")));
    }
    if issue["state"].as_str() == Some("closed") {
        return Err(no(&format!("{key} is closed already.")));
    }
    let on: Vec<&str> = issue["assignees"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|a| a["login"].as_str())
        .collect();
    if !on.is_empty() && !on.iter().any(|a| a.eq_ignore_ascii_case(login)) {
        return Err(no(&format!("{key} is assigned to {}.", on.join(" and "))));
    }
    Ok(Ticket {
        key,
        id: format!("GH-{number}"),
        title: issue["title"].as_str().unwrap_or("").into(),
        body: issue["body"].as_str().unwrap_or("").into(),
        around: String::new(),
        kind: common::messages::ticket_type_of_github(&issue),
        number,
        repos: vec![repo.to_string()],
    })
}

/// The repository the work goes in: the person's pick, else the ticket's own
/// when there is exactly one.
fn pick_repo(t: &Ticket, picked: &str) -> Result<String, String> {
    let picked = picked.trim();
    if !picked.is_empty() {
        return Ok(picked.to_string());
    }
    match t.repos.as_slice() {
        [one] => Ok(one.clone()),
        [] => Err(format!(
            "CoderHelm doesn't know which repository {} is for. Pick one.",
            t.key
        )),
        many => Err(format!(
            "{} is for more than one repository ({}). Pick the one to start with.",
            t.key,
            many.join(", ")
        )),
    }
}

/// The run's own branch: the team's pattern, and when GitHub has a branch by
/// that name, or doesn't say, the run's own ending behind it. Never a name a
/// ticket's words could turn into something else.
fn branch_name(
    conventions: &gc::GitConventions,
    m: &TicketMessage,
    run: &str,
    free: bool,
) -> String {
    let reference = match m.source {
        TicketSource::Github if m.issue_number > 0 => format!("#{}", m.issue_number),
        _ => m.ticket_id.clone(),
    };
    let tokens = gc::Tokens::new(&reference, &m.ticket_id, &m.title);
    let tail = run[run.len().saturating_sub(6)..].to_ascii_lowercase();
    let name = gc::branch(
        conventions.branch_template(),
        &tokens,
        if free { "" } else { &tail },
    );
    let plain = name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'));
    if plain && gc::is_valid_branch(&name) {
        name
    } else {
        format!("coderhelm/{}", run.to_ascii_lowercase())
    }
}

async fn conventions(state: &AppState, team: &str) -> gc::GitConventions {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(gc::SETTINGS_SK))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .map(|i| gc::GitConventions::from_item(&i))
        .unwrap_or_default()
}

/// The run's item: taken over by the person before anything ever ran.
#[allow(clippy::too_many_arguments)]
fn run_item(
    c: &Caller,
    m: &TicketMessage,
    run: &str,
    branch: &str,
    base_sha: &str,
    at: i64,
) -> Item {
    let me = c.member.sub.as_str();
    let repo = format!("{}/{}", m.repo_owner, m.repo_name);
    let now = chrono::Utc::now().to_rfc3339();
    let mut item: Item = [
        ("team_id", s(&m.team_id)),
        ("run_id", s(run)),
        ("status", s(run_status::QUEUED)),
        (
            "status_run_id",
            common::run_ending::working(common::run_ending::Working::Queued, run).sri_attr(),
        ),
        ("team_repo", s(&format!("{}#{repo}", m.team_id))),
        ("ticket_source", s(m.source.as_str())),
        ("ticket_id", s(&m.ticket_id)),
        (
            "ticket_body",
            s(if m.source.keeps_body() { &m.body } else { "" }),
        ),
        ("issue_number", n(m.issue_number as i64)),
        ("title", s(&m.title)),
        ("repo", s(&repo)),
        ("sender", s(&m.sender)),
        ("base_branch", s(&m.base_branch)),
        ("installation_id", n(m.installation_id as i64)),
        ("route_assignee", s(me)),
        ("assignee_id", s(me)),
        ("created_at", s(&now)),
        ("updated_at", s(&now)),
        // Its person has it from the first moment (`session::takeover_as`).
        ("executor", s("local")),
        ("origin_executor", s("local")),
        ("origin_device", s(&c.device.device_id)),
        (
            "local_state",
            s(common::local_runs::store::state_str(LocalState::TakenOver)),
        ),
        ("local_taken_over_by", s(me)),
        ("local_taken_over_at", s(&rfc(at))),
        // `local_handed_device` comes once the machine has the copy.
        (FIELD_STARTED, s(me)),
        ("local_round", n(i64::from(ROUND))),
        ("local_round_kind", s(RoundKind::Initial.as_str())),
        ("local_base_sha", s(base_sha)),
        ("local_branch", s(branch)),
        ("runner_device", s(&c.device.device_id)),
        ("runner_person", s(me)),
        ("runner_person_name", s(&c.device.person_name)),
        ("runner_machine", s(&c.device.machine_name)),
        ("lease_holder", s(&person_holder(me))),
        ("lease_until", n(at + runner_api::LEASE_SECS)),
        ("lease_epoch", n(1)),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    if let Some(r) = &m.requester {
        item.insert("requester_key".into(), s(&r.key));
        if !r.email.is_empty() {
            item.insert("requester_email".into(), s(&r.email));
        }
    }
    item
}

/// Who holds a ticket another start won, in words.
async fn who_has_it(state: &AppState, team: &str, me: &str, key: &str) -> String {
    let runs = runs_of(state, team, key).await.unwrap_or_default();
    let mut at = standing(&runs, me, chrono::Utc::now());
    name_them(state, team, &mut at).await;
    look_closer(state, team, &runs, &mut at).await;
    if at.state == TicketState::WithYou {
        return format!("You started {key} just now in another window or on another machine.");
    }
    stands_in_the_way(key, &at)
        .unwrap_or_else(|| format!("{key} was started just now by somebody else."))
}

/// The name of the person who has the ticket, when the run doesn't say it.
async fn name_them(state: &AppState, team: &str, at: &mut Standing) {
    if at.state == TicketState::WithSomeone && at.who.is_empty() && !at.person.is_empty() {
        if let Ok(Some(m)) = super::member(state, team, &at.person).await {
            at.who = super::display_name(&m);
        }
    }
}

/// The read-only credential for the run's repository.
async fn clone_grant(
    state: &AppState,
    installation: u64,
    repo: &str,
) -> Result<CloneGrant, String> {
    let name = repo.split_once('/').map_or(repo, |(_, n)| n);
    let body = common::hybrid::broker::MintBody {
        repositories: vec![name.to_string()],
        permissions: [
            ("contents".to_string(), "read".to_string()),
            ("metadata".to_string(), "read".to_string()),
        ]
        .into_iter()
        .collect(),
        withheld: Vec::new(),
    };
    let (token, expires_at) = mint_read_token(state, installation, &body).await?;
    Ok(CloneGrant {
        url: format!("https://github.com/{repo}.git"),
        username: "x-access-token".into(),
        token,
        expires_at,
    })
}

/// The run the person has already, for the machine that opens it: with its
/// brief and a new credential, so a machine without its copy can make one.
async fn already(state: &AppState, c: &Caller, key: &str, run_id: &str) -> Response {
    let t = tables(state);
    let team = c.member.team_id.as_str();
    let rec = match t.run_local(team, run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => return no(&format!("{key}'s run is gone. Try again.")),
        Err(e) => return unavailable("Run not read", e),
    };
    let mut out = StartedWithMe {
        run_id: run_id.into(),
        ticket: key.into(),
        already: true,
        message: format!("You have {key} already."),
        ..StartedWithMe::default()
    };
    // Only a run a person started has its brief written for a copy made
    // now; a run they took over has its copy where it was coded.
    let item = runs_of(state, team, key).await.unwrap_or_default();
    let item = item.iter().find(|i| st(i, "run_id") == run_id);
    if let Some(i) = item {
        let (push_to, no_push) = by_branch(state, c, &rec, i).await;
        if no_push.is_some_and(|n| n.code == "other_machine") {
            // A second copy could never be given back.
            let on = match st(i, "runner_machine") {
                "" => "another machine of yours",
                name => name,
            };
            return no(&format!(
                "You have {key} already, and its copy is on {on}. Open coderhelm there to go on, or give it back from there first."
            ));
        }
        out.push_to = push_to;
    }
    if item.is_some_and(|i| !st(i, FIELD_STARTED).is_empty()) {
        out.branch = item.map_or("", |i| st(i, "local_branch")).into();
        out.brief = match t
            .blob(&common::local_runs::store::Tables::blob_key(
                team, run_id, rec.round, "brief",
            ))
            .await
        {
            Ok(b) => b,
            Err(e) => return unavailable("Run brief not read", e),
        };
        if let Some(i) = super::session::team_installation(state, team).await {
            if let Some(b) = &mut out.brief {
                match pushed_tip(state, i, &rec.repo, &out.branch).await {
                    Ok(Some(tip)) => b.base_sha = tip,
                    Ok(None) => {}
                    // A copy without the work on the branch is never made.
                    Err(e) => return unavailable("Run branch not read", e),
                }
            }
            out.clone = match clone_grant(state, i, &rec.repo).await {
                Ok(g) => Some(g),
                Err(e) => return unavailable("Clone token not minted", e),
            };
        }
    }
    ok(out)
}

/// Where the run's branch is on GitHub: a new copy starts from the work the
/// person pushed there. `None`: nothing is pushed yet.
async fn pushed_tip(
    state: &AppState,
    installation: u64,
    repo: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    if branch.is_empty() {
        return Ok(None);
    }
    let token = super::installation_token(state, installation).await?;
    let path = format!("/repos/{repo}/git/ref/heads/{branch}");
    match gh_get(state, &token, &path, false).await? {
        (404, _) => Ok(None),
        (200, v) => v["object"]["sha"]
            .as_str()
            .filter(|t| runner_api::upload::looks_like_sha(t))
            .map(|t| Some(t.to_string()))
            .ok_or_else(|| "the branch has no commit".into()),
        (status, _) => Err(format!("GitHub answered {status}")),
    }
}

/// The branch the run is given back from, or why there is none
/// (`by_branch::push_to`). Without one the machine asks again before it
/// pushes.
async fn by_branch(
    state: &AppState,
    c: &Caller,
    rec: &common::local_runs::store::RunRecord,
    item: &Item,
) -> (String, Option<runner_api::handed::NoPush>) {
    let device = Some(c.device.device_id.as_str());
    super::by_branch::named(state, &c.member.team_id, rec, item, device).await
}

/// `POST /api/runner/tickets/start`: one run of the ticket, with the person
/// who asks from its first moment.
#[utoipa::path(post, path = "/api/runner/tickets/start", tag = "Runner", request_body = StartWithMe,
    responses((status = 200, body = StartedWithMe), (status = 403, body = ErrorBody),
        (status = 409, description = "Somebody has the ticket, or its repository has to be picked", body = ErrorBody),
        (status = 429, body = ErrorBody)))]
pub async fn start(
    State(state): State<Shared>,
    headers: HeaderMap,
    Json(req): Json<StartWithMe>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    match apart(|| start_for(&state, &c, &req)).await {
        Ok(r) | Err(r) => r,
    }
}

/// `f`'s work on the heap, made in a frame of its own: a start is long, and
/// all of it in one frame is more than a thread's stack holds.
#[inline(never)]
fn apart<F: std::future::Future>(f: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(f())
}

/// What a start is made from, once the person may start it.
struct Ready {
    asked: TicketRef,
    /// The ticket's key as its runs keep it.
    key: String,
    ticket: Ticket,
    repo: String,
    base_branch: String,
    base_sha: String,
    installation: u64,
    token: String,
    clone: CloneGrant,
    /// Whose starts are counted.
    member: String,
}

async fn start_for(
    state: &Arc<AppState>,
    c: &Caller,
    req: &StartWithMe,
) -> Result<Response, Response> {
    let ready = apart(|| may_begin(state, c, req)).await?;
    let (message, brief, branch) = apart(|| written(state, c, &ready)).await;
    apart(|| begin(state, c, &ready, &message, brief, branch)).await
}

/// Said while the worker that runs now would not leave the ticket to them
/// (`one_run::LEAVES_TO_PERSON`).
const UPDATING: &str =
    "CoderHelm is being updated, so you can't start a ticket yourself for a few minutes. Nothing was started. Try again soon.";

/// Whether they may start it, and everything read for it. The answer is
/// given here already when the ticket is theirs or somebody has it.
async fn may_begin(
    state: &Arc<AppState>,
    c: &Caller,
    req: &StartWithMe,
) -> Result<Ready, Response> {
    if c.member.require_role(1).is_err() {
        return Err(fail(
            StatusCode::FORBIDDEN,
            ErrorCode::AccessDenied,
            "Your role doesn't allow starting runs.",
        ));
    }
    let team = c.member.team_id.as_str();
    let me = c.member.sub.as_str();
    let login = c.member.github_login.clone().unwrap_or_default();
    let asked = parse_ticket(&req.ticket)
        .ok_or_else(|| no("Give a ticket: a GitHub issue, or a key such as WEB-42."))?;
    let kit = crate::routes::start_work::kit(state, team).await;
    let w = kit.world();
    let member = sw::member_who_may(&w, team, me).await.map_err(refused)?;

    // Theirs already, or somebody's: said before anything is read.
    let key = match &asked {
        TicketRef::Github { repo, number } => format!("{repo}#{number}"),
        TicketRef::Jira(k) => k.clone(),
    };
    let runs = runs_of(state, team, &key)
        .await
        .map_err(|e| unavailable("Runs of a ticket not read", e))?;
    let mut at = standing(&runs, me, chrono::Utc::now());
    if at.state == TicketState::WithYou {
        return Err(apart(|| already(state, c, &key, &at.run_id)).await);
    }
    name_them(state, team, &mut at).await;
    look_closer(state, team, &runs, &mut at).await;
    if let Some(why) = stands_in_the_way(&key, &at) {
        return Err(no(&why));
    }
    // No token is spent on it, so only the plan's runs are counted here. A
    // run that is given back is held to the token limits like any other.
    if let Some(why) = w.plan_reached(team).await {
        return Err(refused(sw::Refusal::Billing(why)));
    }
    if !super::by_branch::worker_says(state, one_run::LEAVES_TO_PERSON).await {
        return Err(no(UPDATING));
    }

    let installation = w
        .installation(team)
        .await
        .map_err(|e| unavailable("GitHub installation not read", e))?
        .ok_or_else(|| no("Connect GitHub to CoderHelm first (Settings, GitHub)."))?;
    let token = super::installation_token(state, installation)
        .await
        .map_err(|e| unavailable("GitHub token not made", e))?;
    let ticket = match &asked {
        TicketRef::Github { repo, number } => {
            // Whether they may see the issue at all, before it is read.
            sw::may_start(&w, team, me, repo).await.map_err(refused)?;
            apart(|| github_ticket(state, &login, &token, repo, *number)).await?
        }
        TicketRef::Jira(k) => apart(|| jira_ticket(state, c, k)).await?,
    };
    let repo = pick_repo(&ticket, &req.repo).map_err(|m| no(&m))?;
    if matches!(asked, TicketRef::Github { .. }) && !repo.eq_ignore_ascii_case(&ticket.repos[0]) {
        return Err(no("A GitHub issue is worked on in its own repository."));
    }
    sw::may_start(&w, team, me, &repo).await.map_err(refused)?;
    let known = w
        .repos(team)
        .await
        .map_err(|e| unavailable("Repositories not read", e))?
        .into_iter()
        .find(|r| r.name.eq_ignore_ascii_case(&repo))
        .ok_or_else(|| no(&format!("{repo} isn't one of your team's repositories.")))?;
    let repo = known.name;
    let base_branch = if known.branch.is_empty() {
        "main".to_string()
    } else {
        known.branch
    };
    let base_sha = match gh_get(
        state,
        &token,
        &format!(
            "/repos/{repo}/commits/{}",
            urlencoding::encode(&base_branch)
        ),
        false,
    )
    .await
    {
        Ok((200, v)) => v["sha"].as_str().unwrap_or("").to_string(),
        Ok((status, _)) => return Err(unavailable("Base branch not read", status)),
        Err(e) => return Err(unavailable("Base branch not read", e)),
    };
    if !runner_api::upload::looks_like_sha(&base_sha) {
        return Err(unavailable("Base branch not read", "no commit"));
    }
    let clone = apart(|| clone_grant(state, installation, &repo))
        .await
        .map_err(|e| unavailable("Clone token not minted", e))?;
    Ok(Ready {
        asked,
        key,
        ticket,
        repo,
        base_branch,
        base_sha,
        installation,
        token,
        clone,
        member: member.id,
    })
}

/// The run's ticket as CoderHelm would go on from it, its brief and its
/// branch. Nothing is saved yet.
async fn written(state: &AppState, c: &Caller, r: &Ready) -> (TicketMessage, Brief, String) {
    let team = c.member.team_id.as_str();
    let me = c.member.sub.as_str();
    let login = c.member.github_login.clone().unwrap_or_default();
    let (ticket, repo) = (&r.ticket, &r.repo);
    let run_id = ulid::Ulid::new().to_string();
    let (owner, name) = repo.split_once('/').unwrap_or((repo, ""));
    let message = TicketMessage {
        team_id: team.to_string(),
        installation_id: r.installation,
        source: match &r.asked {
            TicketRef::Github { .. } => TicketSource::Github,
            TicketRef::Jira(_) => TicketSource::Jira,
        },
        ticket_id: ticket.id.clone(),
        title: ticket.title.clone(),
        body: ticket.body.clone(),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        issue_number: ticket.number,
        sender: if login.is_empty() {
            c.member.email.clone()
        } else {
            login.clone()
        },
        requester: common::requester::Requester::member(
            c.member.github_login.as_deref(),
            &c.member.email,
        ),
        base_branch: r.base_branch.clone(),
        ticket_type: ticket.kind.clone(),
        assignee_id: Some(me.to_string()),
        started_by: Some(me.to_string()),
        // Given back, it is CoderHelm's to plan and code: the person said
        // they are done with it on their machine.
        route_override: Some("cloud".into()),
        plan_on: Some(runner_api::plan_here::PlanOn::Cloud.as_str().into()),
        ..TicketMessage::default()
    };
    let rules = conventions(state, team).await;
    let wanted = branch_name(&rules, &message, &run_id, true);
    let taken = gh_get(
        state,
        &r.token,
        &format!("/repos/{repo}/git/ref/heads/{wanted}"),
        false,
    )
    .await;
    let branch = match taken {
        Ok((404, _)) => wanted,
        _ => branch_name(&rules, &message, &run_id, false),
    };
    let brief = Brief {
        run_id: run_id.clone(),
        round: ROUND,
        kind: RoundKind::Initial,
        ticket_key: ticket.id.clone(),
        ticket_title: ticket.title.clone(),
        ticket_body: [ticket.body.trim(), ticket.around.trim()]
            .iter()
            .filter(|p| !p.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join("\n\n"),
        repo: repo.clone(),
        base_branch: r.base_branch.clone(),
        base_sha: r.base_sha.clone(),
        plan_summary: String::new(),
        plan: Vec::new(),
        fix: None,
        answers: Vec::new(),
        team_rules: Vec::new(),
        scope: Vec::new(),
        limits: Limits {
            max_turns: 0,
            wall_minutes: 0,
            stall_minutes: 0,
            model: String::new(),
            fallback_models: Vec::new(),
            commands: Vec::new(),
        },
        brain: Default::default(),
        my_db: None,
        plan_prompt: None,
        parts: Vec::new(),
        recheck: None,
        check_only: None,
    };
    (message, brief, branch)
}

/// Takes the ticket and writes its run.
async fn begin(
    state: &Arc<AppState>,
    c: &Caller,
    r: &Ready,
    message: &TicketMessage,
    brief: Brief,
    branch: String,
) -> Result<Response, Response> {
    let team = c.member.team_id.as_str();
    let me = c.member.sub.as_str();
    let (ticket, run_id) = (&r.ticket, brief.run_id.clone());
    let kit = crate::routes::start_work::kit(state, team).await;
    let w = kit.world();
    sw::count_start(w.kv(), team, &r.member, chrono::Utc::now())
        .await
        .map_err(refused)?;

    // From here on the ticket is this run's, or somebody else's.
    let claims = ClaimTable {
        dynamo: &state.dynamo,
        teams: &state.config.teams_table_name,
        runs: &state.config.runs_table_name,
    };
    let sk = one_run::claim_sk(&one_run::canonical(
        &message.source,
        &message.ticket_id,
        &r.repo,
        &message.body,
        None,
    ));
    match claims.take(team, &sk, &run_id).await {
        Ok(Taken::Mine) => {}
        Ok(Taken::Held(_)) | Ok(Taken::Moving) => {
            return Err(no(&who_has_it(state, team, me, &r.key).await))
        }
        // Not known whose it is: nothing starts.
        Err(e) => return Err(unavailable("Ticket claim not taken", e)),
    }
    let item = run_item(c, message, &run_id, &branch, &brief.base_sha, super::now());
    if let Err(e) = apart(|| write_run(state, c, message, &brief, &item)).await {
        // Nobody works on it: the ticket is free again.
        let gone = state
            .dynamo
            .delete_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", s(team))
            .key("run_id", s(&run_id))
            .send()
            .await;
        if gone.is_ok() {
            if let Err(e) = claims.let_go(team, &sk, &run_id).await {
                tracing::warn!(run_id, error = %e, "A ticket's claim wasn't let go");
            }
        }
        return Err(unavailable("Run not written for a person's ticket", e));
    }
    tables(state)
        .audit(team, &c.member.email, STARTED, &run_id, &ticket.key)
        .await;
    crate::routes::foryou::person_changed(state, &c.member).await;
    tracing::info!(team_id = %team, run_id = %run_id, "A person started a ticket for themselves");
    let rec = common::local_runs::store::RunRecord::from_item(&item);
    let (push_to, _) = apart(|| by_branch(state, c, &rec, &item)).await;
    Ok(ok(StartedWithMe {
        run_id,
        message: format!("{} is yours. CoderHelm leaves it to you.", ticket.key),
        ticket: ticket.key.clone(),
        already: false,
        push_to,
        branch,
        brief: Some(brief),
        clone: Some(r.clone.clone()),
    }))
}

/// The run and what it goes on from: its ticket and its brief first, so the
/// run is never there without them.
async fn write_run(
    state: &AppState,
    c: &Caller,
    m: &TicketMessage,
    brief: &Brief,
    item: &Item,
) -> Result<(), String> {
    use common::local_runs::store::Tables;
    let t = tables(state);
    let (team, run) = (m.team_id.as_str(), brief.run_id.as_str());
    t.put_blob(&Tables::blob_key(team, run, 0, "ticket"), m)
        .await?;
    t.put_blob(&Tables::blob_key(team, run, ROUND, "brief"), brief)
        .await?;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.runs_table_name)
        .set_item(Some(item.clone()))
        .condition_expression("attribute_not_exists(run_id)")
        .send()
        .await
        .map_err(|e| DisplayErrorContext(&e).to_string())?;
    // One of the team's runs in its counts, as every run whose record is
    // written; a counter never stops one.
    let counts = common::team_counts::DynamoCounts {
        dynamo: state.dynamo.clone(),
        table: state.config.analytics_table_name.clone(),
    };
    let at = st(item, "created_at");
    if let Err(e) = common::team_counts::count_run_started(&counts, team, run, at).await {
        tracing::warn!(run_id = %run, error = %e, "Could not count the run");
    }
    let who = super::display_name(&c.member);
    let head = format!("{who} is working on this");
    let more = format!("{who} started this ticket themselves, in their own session. They hand it to CoderHelm when they want it to go on.");
    person_has_it(
        state,
        team,
        run,
        &head,
        common::run_wait::WaitingOn::action(&head, &more, ""),
    )
    .await
}
