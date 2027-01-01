//! Talking to runs from the terminal, and a machine's round hearing what
//! people tell it (`runner_api::steer`).
//!
//! - `GET /api/runner/team-runs`: the team's newest runs, the person's own
//!   or the ones named, for `coderhelm runs` and `coderhelm watch`. With
//!   `?now=1` each says what it does now, for a program that follows runs.
//! - `GET /api/runner/runs/{run_id}/now`: one run in full, for the same
//!   (`coderhelm show --json`).
//! - `POST /api/runner/runs/{run_id}/cancel`: cancels a run (`x` in the
//!   watch, `coderhelm cancel`).
//! - `POST /api/runner/runs/{run_id}/retry`: tries a run again
//!   (`coderhelm retry`).
//! - `POST /api/runner/runs/{run_id}/answer`: answers a run's questions
//!   (`coderhelm answer`).
//! - `POST /api/runner/start`: starts a ticket on this machine.
//! - `POST /api/runner/runs/{run_id}/say`: `coderhelm say` and the lines
//!   typed in `coderhelm attach`, as the machine's person
//!   (`run_messages::say_once`, the run page's own path and checks).
//! - `GET /api/runner/runs/{run_id}/conversation?after=`: what
//!   `coderhelm attach` follows.
//! - `POST /api/runner/runs/{run_id}/steer`: the machine holding a round
//!   put messages into its Claude session (each marked taken by
//!   `local:<device>`, once) and, later, the reply. Only while the lease is
//!   this machine's, at that epoch.
//!
//! The messages themselves reach the machine with its lease, in the poll
//! ([`waiting_for`]).

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::dynamo_projection::Projection;
use common::steer::{self, Source};
use runner_api::run_now::RunView;
use runner_api::steer::{
    AnswerDone, AnswerPost, CancelAnswer, Conversation, RetryAnswer, RetryPost, RunQuestion,
    RunRow, RunRows, SayAnswer, SayPost, StartAnswer, StartPost, Taken, Told,
};
use runner_api::ErrorCode;

use super::runner::caller;
use super::{fail, ok, tables, unavailable, Shared};
use crate::routes::api::{cancel_from, CancelFrom};
use crate::routes::{run_messages, run_now};

/// Messages waiting for the running session of `run`, as the lease carries
/// them.
pub async fn waiting_for(
    state: &crate::AppState,
    team: &str,
    run: &str,
) -> Vec<runner_api::steer::Steer> {
    match steer::read(&state.dynamo, &state.config.runs_table_name, team, run).await {
        Ok(Some(all)) => all
            .into_iter()
            .filter(|m| m.waiting())
            .map(|m| runner_api::steer::Steer {
                id: m.id,
                at: m.at,
                by_name: m.by_name,
                source: m.source,
                text: m.text,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// A refusal from the run page's path, in the runner's error shape.
fn refused(r: run_messages::Refusal) -> Response {
    let (code, Json(v)) = r;
    let ec = match code {
        StatusCode::FORBIDDEN => ErrorCode::AccessDenied,
        StatusCode::TOO_MANY_REQUESTS => ErrorCode::RateLimited,
        _ => ErrorCode::Invalid,
    };
    fail(
        code,
        ec,
        v["error"].as_str().unwrap_or("That couldn't be done."),
    )
}

/// How many of the team's newest runs are looked through for the person's
/// own, and how many of those are answered.
const LOOK_THROUGH: i32 = 150;
const MINE: usize = 20;

/// `?ids=a,b&mine=1`, or `?q=`; with `&active=1` when the person typed since
/// the last time, and `&now=1` for what each run does now.
#[derive(Debug, Default, serde::Deserialize)]
pub struct Which {
    #[serde(default)]
    pub ids: Option<String>,
    #[serde(default)]
    pub mine: Option<String>,
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub active: Option<String>,
    #[serde(default)]
    pub now: Option<String>,
}

/// A terminal says `active=1` when its person typed something since it last
/// asked. The screen reads on by itself while nobody looks at it, and that
/// must not hold back what they would be told
/// (`common::local_runs::seen`).
fn typed(active: Option<&str>) -> bool {
    active == Some("1")
}

/// The fields a [`RunRow`] is made of.
pub(crate) const ROW_FIELDS: [&str; 38] = [
    "run_id",
    "status",
    "ticket_id",
    "title",
    "repo_owner",
    "repo_name",
    "updated_at",
    "created_at",
    "pr_url",
    "pr_number",
    "current_pass",
    "error_message",
    "error",
    "no_change",
    "covered_by",
    "waiting_on",
    "assignee_id",
    "route_assignee",
    "runner_person",
    "runner_machine",
    "executor",
    "local_state",
    "local_round",
    "route_reason",
    "route_why",
    "can_move",
    "move_ask",
    "cloud_code_started_at",
    "lease_holder",
    "lease_epoch",
    "lease_until",
    "team_kind",
    "repo",
    "run_repos",
    "local_round_kind",
    common::local_runs::given::PLAN_BRANCH,
    "plan_state",
    common::run_questions::FIELD_QUESTIONS,
];

type Item = std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>;

/// The fields read for the list: with what each run does `now`, more.
pub(crate) fn fields(now: bool) -> Vec<&'static str> {
    let more: &[&str] = if now { &run_now::FIELDS } else { &[] };
    ROW_FIELDS.iter().chain(more).copied().collect()
}

fn text(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// What can be answered on a run now: nothing once it goes on, or while a
/// person has it.
fn questions_of(i: &Item, status: &str) -> Vec<RunQuestion> {
    use crate::routes::{api::run_asked, run_answer};
    let asked = run_asked(i).map(|a| a.questions).unwrap_or_default();
    if run_answer::not_answerable(status, !asked.is_empty()).is_some()
        || run_answer::person_has(i).is_some()
    {
        return Vec::new();
    }
    asked
        .into_iter()
        .map(|q| RunQuestion {
            id: q.id,
            question: q.question,
            why: q.why,
            suggestions: q.suggestions,
            changes: q.changes,
            checked: q.checked,
        })
        .collect()
}

/// One run as the terminal lists it.
pub(crate) fn row_of(i: &Item, person: &str) -> RunRow {
    use common::local_runs::{move_run, store::RunRecord};
    let rec = RunRecord::from_item(i);
    let waiting = common::run_wait::WaitingOn::of_item(i);
    // A run paused on the team's monthly limit goes on by itself: it never
    // waits for an answer.
    let status = match &waiting {
        Some(w) if rec.status == "needs_input" && w.pause.is_some() => "paused".to_string(),
        _ => rec.status.clone(),
    };
    let first = |s: String| {
        let l = s.lines().find(|l| !l.trim().is_empty()).unwrap_or("");
        match common::conversation::cut_words(l, 200) {
            // One word longer than that has no place to end.
            cut if cut.is_empty() => common::truncate_str(l.trim(), 200).to_string(),
            cut => cut,
        }
    };
    // What the plan wrote when there was nothing to change.
    let found = |k: &str| {
        let v: serde_json::Value = serde_json::from_str(&text(i, k)).unwrap_or_default();
        first(v["reason"].as_str().unwrap_or_default().to_string())
    };
    let reason = match status.as_str() {
        "no_change" => found("no_change"),
        "covered_by_pr" => found("covered_by"),
        "failed" | "retried" => first(match text(i, "error_message") {
            m if m.trim().is_empty() => text(i, "error"),
            m => m,
        }),
        "needs_input" | "needs_outside_change" | "paused" => {
            waiting.map(|w| first(w.action)).unwrap_or_default()
        }
        _ => String::new(),
    };
    let mine = [
        rec.assignee_id.as_str(),
        rec.route_assignee.as_deref().unwrap_or(""),
    ]
    .contains(&person)
        || (rec.assignee_id.is_empty() && rec.person == person);
    use runner_api::machines::{Executor, LocalState};
    let interrupted = rec.state == Some(LocalState::Interrupted);
    let waits_there = rec.executor == Executor::Local
        && matches!(
            rec.state,
            Some(LocalState::Queued | LocalState::Offered | LocalState::WaitingForMachine)
        );
    let queued = matches!(status.as_str(), "pending" | "queued")
        || (run_now::goes_on(&status) && waits_there);
    let local = rec.executor == Executor::Local;
    let first_says = local
        .then(|| super::by_branch::says_first(&rec, i))
        .flatten();
    RunRow {
        run_id: rec.run_id.clone(),
        ticket: rec.ticket_key.clone(),
        title: text(i, "title"),
        repo: if rec.repo.is_empty() {
            text(i, "repo")
        } else {
            rec.repo.clone()
        },
        updated_at: text(i, "updated_at"),
        started_at: text(i, "created_at"),
        pr_url: text(i, "pr_url"),
        pr_number: i
            .get("pr_number")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0),
        // The record says "plan" until the coding is claimed.
        step: match text(i, "current_pass") {
            s if s == "plan" && local && super::by_branch::code_waits(&rec, i) => {
                "implement".into()
            }
            s => s,
        },
        reason,
        mine,
        machine: if rec.executor == Executor::Local {
            rec.machine_name.clone()
        } else {
            String::new()
        },
        takes_back: first_says == Some(Ok(())),
        no_push: first_says.and_then(Result::err),
        interrupted,
        queued,
        can_retry: crate::routes::api::RETRIED_FROM.contains(&status.as_str()),
        can_move: mine && move_run::may_move(&rec, &status, move_run::MoveTo::Assignee).is_ok(),
        questions: questions_of(i, &status),
        // Said by `team_runs`, which knows who asks.
        waits_since: String::new(),
        place: 0,
        live: None,
        status,
    }
}

/// These runs of the team, in the order asked; one it doesn't have is left
/// out.
async fn named(
    state: &crate::AppState,
    team: &str,
    ids: &[String],
    now: bool,
) -> Result<Vec<Item>, String> {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let p = Projection::of(fields(now));
    let reads = ids.iter().map(|id| {
        state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", A::S(team.to_string()))
            .key("run_id", A::S(id.clone()))
            .projection_expression(&p.expression)
            .set_expression_attribute_names(Some(p.names.clone()))
            .send()
    });
    let mut out = Vec::new();
    for r in futures::future::join_all(reads).await {
        match r {
            Ok(o) => out.extend(o.item),
            Err(e) => return Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
        }
    }
    Ok(out)
}

/// The team's newest runs.
async fn newest(state: &crate::AppState, team: &str, now: bool) -> Result<Vec<Item>, String> {
    let p = Projection::of(fields(now));
    state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :t")
        .expression_attribute_values(
            ":t",
            aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
        )
        .projection_expression(p.expression)
        .set_expression_attribute_names(Some(p.names))
        .scan_index_forward(false)
        .limit(LOOK_THROUGH)
        .send()
        .await
        .map(|o| o.items.unwrap_or_default())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

/// `GET /api/runner/team-runs`.
#[utoipa::path(get, path = "/api/runner/team-runs", tag = "Runner",
    params(("ids" = Option<String>, Query, description = "Run ids, comma separated, at most 30: these runs."),
        ("mine" = Option<String>, Query, description = "`1`: the person's own newest runs."),
        ("q" = Option<String>, Query, description = "Search words, as on the runs page: a ticket key, title or status."),
        ("active" = Option<String>, Query, description = "`1`: the person typed something since the last time."),
        ("now" = Option<String>, Query, description = "`1`: with what each run does now. A program asks this, so it never counts as the person being there.")),
    responses((status = 200, body = RunRows)))]
pub async fn team_runs(
    State(state): State<Shared>,
    headers: HeaderMap,
    Query(which): Query<Which>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (team, person) = (&c.device.team_id, &c.device.person_id);
    let mine = which.mine.as_deref() == Some("1");
    let with_now = which.now.as_deref() == Some("1");
    // The team's list and a search are only ever a command someone typed,
    // but for a program that follows the runs.
    if typed(which.active.as_deref()) || (!mine && which.ids.is_none() && !with_now) {
        super::dash::by_hand(&state, team, person).await;
    }
    let mut ids: Vec<String> = which
        .ids
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|i| !i.is_empty())
        .take(runner_api::steer::MAX_IDS)
        .map(str::to_string)
        .collect();
    let unread = |e: String| unavailable("Runs not read for a terminal", e);
    let mut runs: Vec<RunRow> = Vec::new();
    let mut read: Vec<Item> = Vec::new();
    // Read on the way to those, and not answered.
    let mut more: Vec<Item> = Vec::new();
    if mine {
        match newest(&state, team, with_now).await {
            Ok(items) => {
                for i in items {
                    let r = row_of(&i, person);
                    if r.mine && runs.len() < MINE {
                        runs.push(r);
                        read.push(i);
                    } else if with_now {
                        more.push(i);
                    }
                }
            }
            Err(e) => return unread(e),
        }
        ids.retain(|i| !runs.iter().any(|r| r.run_id == *i));
    } else if ids.is_empty() {
        // As the runs page lists them, with its rules for what shows.
        let q: crate::routes::api::RunsQuery =
            serde_json::from_value(serde_json::json!({ "limit": 20, "q": which.q }))
                .unwrap_or_default();
        match crate::routes::api::list_runs(
            State(state.clone()),
            Extension(c.member.clone()),
            Query(q),
        )
        .await
        {
            Ok(Json(page)) => ids.extend(page.runs.into_iter().filter_map(|r| r.run_id)),
            Err(code) => {
                return fail(
                    code,
                    ErrorCode::Unavailable,
                    "The runs couldn't be read. Try again.",
                )
            }
        }
    }
    match named(&state, team, &ids, with_now).await {
        Ok(items) => {
            runs.extend(items.iter().map(|i| row_of(i, person)));
            read.extend(items);
        }
        Err(e) => return unread(e),
    }
    if runs.iter().any(|r| r.queued && run_now::goes_on(&r.status)) {
        match super::runner::line_of(&state, &c).await {
            Ok(line) => {
                for r in runs.iter_mut().filter(|r| r.queued) {
                    if let Some((since, place)) = line.get(&r.run_id) {
                        (r.waits_since, r.place) = (since.clone(), *place);
                    }
                }
            }
            // The rows are right without it: they only say less.
            Err(e) => tracing::warn!(error = %e, "Waiting rounds not read for a terminal"),
        }
    }
    if with_now {
        let room = room(&state, team, runs.iter().any(|r| r.status != "running")).await;
        let who = who(&c.member, person, room);
        for (r, i) in runs.iter_mut().zip(&read) {
            r.live = Some(Box::new(run_now::live(i, r, &who)));
        }
        read.extend(more);
        run_now::no_retry_beside(&mut runs, &read);
    }
    ok(RunRows { runs })
}

/// Whether the team's token limits leave room for more work. `asked` is
/// false when nothing that is said depends on it: then nothing is read.
async fn room(state: &crate::AppState, team: &str, asked: bool) -> bool {
    !asked
        || crate::routes::github_webhook::check_run_budget(state, team)
            .await
            .is_none()
}

fn who<'a>(member: &crate::models::Claims, person: &'a str, room: bool) -> run_now::Who<'a> {
    run_now::Who {
        person,
        member: member.require_role(1).is_ok(),
        room,
    }
}

/// What the run `item` does now, for the person of `claims`.
pub(crate) async fn now_of(
    state: &crate::AppState,
    claims: &crate::models::Claims,
    item: &Item,
) -> runner_api::run_now::RunNow {
    let row = row_of(item, &claims.sub);
    let room = room(state, &claims.team_id, row.status != "running").await;
    let mut live = run_now::live(item, &row, &who(claims, &claims.sub, room));
    no_refused_retry(state, claims, item, &mut live).await;
    live
}

/// Takes Retry away when another run of the ticket would refuse it, or when
/// that can't be read.
async fn no_refused_retry(
    state: &crate::AppState,
    claims: &crate::models::Claims,
    item: &Item,
    live: &mut runner_api::run_now::RunNow,
) {
    use runner_api::run_now::RETRY;
    if live.can.iter().any(|x| x == RETRY)
        && !matches!(
            crate::routes::api::beside(state, claims, &text(item, "run_id"), item).await,
            Ok(None)
        )
    {
        live.can.retain(|x| x != RETRY);
    }
}

/// `GET /api/runner/runs/{run_id}/now`: one run in full, for a program that
/// follows it. It only reads, and never counts as the person being there.
#[utoipa::path(get, path = "/api/runner/runs/{run_id}/now", tag = "Runner",
    params(("run_id" = String, Path)),
    responses((status = 200, body = RunView), (status = 404, body = runner_api::ErrorBody)))]
pub async fn now(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (team, person) = (&c.member.team_id, &c.device.person_id);
    let (files, item) = match crate::routes::api::read_run_openspec(&state, team, &run_id).await {
        Ok(r) => r,
        Err(StatusCode::NOT_FOUND) => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Err(_) => return unavailable("Run not read for a program", "the read failed"),
    };
    let mut row = row_of(&item, person);
    if row.queued && run_now::goes_on(&row.status) {
        // The rest is right without it: it only says less.
        if let Ok(line) = super::runner::line_of(&state, &c).await {
            if let Some((since, place)) = line.get(&row.run_id) {
                (row.waits_since, row.place) = (since.clone(), *place);
            }
        }
    }
    let room = room(&state, team, row.status != "running").await;
    let mut live = run_now::live(&item, &row, &who(&c.member, person, room));
    no_refused_retry(&state, &c.member, &item, &mut live).await;
    let rec = common::local_runs::store::RunRecord::from_item(&item);
    let plan = files.get("tasks").and_then(|v| v.as_str()).unwrap_or("");
    let mut tasks = run_now::cloud_tasks(&item, plan);
    if !tasks.is_empty() {
        (live.tasks_done, live.tasks_total) = run_now::counts(&item, plan);
    }
    if rec.executor == runner_api::machines::Executor::Local && rec.round > 0 {
        let (brief, events) = round_of(&state, team, &rec).await;
        if live.working && live.model.is_empty() {
            live.model = run_now::model_said(&events);
        }
        if live.working && live.phase_since.is_empty() {
            live.phase_since = run_now::began(&events);
        }
        // A round that fixes something has a part of the plan only: the
        // plan's own list says more then.
        let told = run_now::local_tasks(&brief, &events, live.working);
        let done = run_now::reported(&told, &events);
        let whole = !told.is_empty() && (tasks.is_empty() || told.len() == tasks.len());
        if whole && (done.is_some() || tasks.is_empty() || live.working) {
            let waits = told.iter().all(|t| t.state == "next");
            live.tasks_done = done.or(waits.then_some(0));
            live.tasks_total = u32::try_from(told.len()).ok();
            tasks = told;
        }
    }
    let page = format!(
        "{}/runs/detail?id={run_id}",
        common::public_urls::app_url_from_env().trim_end_matches('/')
    );
    let prs = common::run_prs::from_item(&item);
    let checks = match crate::routes::run_checks::open_pr(&prs, &row.repo) {
        Some((repo, pr)) => {
            let install = item.get("installation_id").and_then(|v| v.as_n().ok());
            let install = install.and_then(|n| n.parse().ok()).unwrap_or(0);
            crate::routes::run_checks::for_run(&state, team, install, &repo, pr).await
        }
        None => None,
    };
    let counts = checks.map(|c| runner_api::run_now::PullChecks {
        passed: c.counts.passed,
        failed: c.counts.failed,
        running: c.counts.running,
        queued: c.counts.queued,
        waiting: c.counts.waiting,
        skipped: c.counts.skipped,
    });
    ok(RunView {
        steps: run_now::steps(&item, &row, &live),
        spec: run_now::spec(&files, &row.title, page),
        pull_requests: run_now::pulls(&item, &row.repo, counts, live.working),
        tasks,
        live,
        ..Default::default()
    })
}

/// The plan's tasks of the run's round on a machine and what the round
/// reported, empty when that can't be read.
async fn round_of(
    state: &crate::AppState,
    team: &str,
    rec: &common::local_runs::store::RunRecord,
) -> (
    Vec<runner_api::run::PlanTask>,
    Vec<runner_api::progress::Event>,
) {
    let t = tables(state);
    let key = common::local_runs::store::Tables::blob_key(team, &rec.run_id, rec.round, "brief");
    let brief: Option<runner_api::run::Brief> = t.blob(&key).await.unwrap_or(None);
    let events = t.events(team, &rec.run_id, rec.round).await;
    let plan = brief
        .map(|b| b.tasks().cloned().collect())
        .unwrap_or_default();
    (plan, events.unwrap_or_default())
}

/// `POST /api/runner/runs/{run_id}/cancel`: cancels the run, as the button
/// on its page does and checked the same way. A machine working on it hears
/// at its next poll (`runner::renew_held`). A run that is with the person
/// who asks is let go: it ends, its ticket is free for anyone, and their
/// copy and their branch stay as they are.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/cancel", tag = "Runner",
    params(("run_id" = String, Path)),
    responses((status = 200, body = CancelAnswer), (status = 403, body = runner_api::ErrorBody),
        (status = 409, body = runner_api::ErrorBody), (status = 503, body = runner_api::ErrorBody)))]
pub async fn cancel(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    let rec = match tables(&state).run_local(&c.member.team_id, &run_id).await {
        Ok(r) => r.unwrap_or_default(),
        Err(e) => return unavailable("Run not read for a cancel", e),
    };
    let state_word = rec.state.map_or("", common::local_runs::store::state_str);
    let theirs = common::local_runs::store::with_person(&rec.status, state_word);
    let from = match theirs {
        true => CancelFrom::WithThem(&rec.status),
        false => CancelFrom::Working,
    };
    match cancel_from(&state, &c.member, &run_id, from).await {
        Ok(Json(r)) => {
            if theirs {
                crate::routes::foryou::person_changed(&state, &c.member).await;
            }
            ok(CancelAnswer { status: r.status })
        }
        Err(StatusCode::FORBIDDEN) => fail(
            StatusCode::FORBIDDEN,
            ErrorCode::AccessDenied,
            "Your role can't cancel runs. A member of your team can.",
        ),
        Err(StatusCode::SERVICE_UNAVAILABLE) => {
            unavailable("Run not cancelled", "the write failed")
        }
        Err(_) if theirs => {
            // Theirs a moment ago, or another person's.
            let (team, me) = (&c.member.team_id, &c.member.sub);
            match super::handed::try_field(&state, team, &run_id, "local_taken_over_by").await {
                Ok(by) if !by.is_empty() && by != *me => fail(
                    StatusCode::CONFLICT,
                    ErrorCode::NotYours,
                    "Someone else has this run, so only they can let it go here.",
                ),
                Ok(_) => fail(
                    StatusCode::CONFLICT,
                    ErrorCode::Invalid,
                    "This run isn't with you any more, so there is nothing to let go.",
                ),
                Err(e) => unavailable("Run not read after a cancel", e),
            }
        }
        Err(_) => fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "This run isn't working now, so there is nothing to cancel.",
        ),
    }
}

/// `POST /api/runner/start`: starts a ticket on the machine that asks, as
/// its person (`run_start::start`, its checks and limits).
#[utoipa::path(post, path = "/api/runner/start", tag = "Runner", request_body = StartPost,
    responses((status = 200, body = StartAnswer), (status = 400, body = runner_api::ErrorBody),
        (status = 403, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody)))]
pub async fn start(
    State(state): State<Shared>,
    headers: HeaderMap,
    Json(req): Json<StartPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    if c.member.require_role(1).is_err() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::AccessDenied,
            "Your role doesn't allow starting runs.",
        );
    }
    let body = crate::routes::run_start::StartRunBody {
        ticket: req.ticket,
        run_where: format!("machine:{}", c.device.device_id),
        ..Default::default()
    };
    // A ticket only: an empty one would read as an empty task.
    if body.ticket.trim().is_empty() {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "Give a ticket: a GitHub issue, or a key such as WEB-42.",
        );
    }
    let key = format!("terminal:{}", ulid::Ulid::new());
    match crate::routes::run_start::start(&state, &c.member, &body, &key).await {
        Ok(r) => ok(StartAnswer {
            // One that has a run already is told so, and nothing starts.
            said: if r.created {
                format!(
                    "Starting {} on this machine. It shows here within a minute.",
                    r.ticket_id
                )
            } else {
                r.message
            },
            ticket: r.ticket_id,
        }),
        Err(r) => refused(r),
    }
}

/// `POST /api/runner/runs/{run_id}/retry`: tries a run that ended again, as
/// the button on its page does and checked the same way.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/retry", tag = "Runner", request_body = RetryPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = RetryAnswer), (status = 403, body = runner_api::ErrorBody),
        (status = 409, body = runner_api::ErrorBody), (status = 429, body = runner_api::ErrorBody)))]
pub async fn retry(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<RetryPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    // Where it was asked from, or as the run went before.
    let run_where = match req.place.as_str() {
        "" => None,
        "cloud" => Some("cloud".to_string()),
        "here" => Some(format!("machine:{}", c.device.device_id)),
        _ => {
            return fail(
                StatusCode::BAD_REQUEST,
                ErrorCode::Invalid,
                "A retry goes here, to the cloud, or where the run went before.",
            )
        }
    };
    let done = crate::routes::api::retry_run(
        State(state),
        Extension(c.member),
        Path(run_id),
        Query(crate::routes::api::RetryWhere { run_where }),
    );
    let no = match done.await {
        Ok(Json(r)) => return ok(RetryAnswer { status: r.status }),
        Err(no) => no,
    };
    if let Some(why) = &no.why {
        return fail(no.status, ErrorCode::Invalid, why);
    }
    match no.status {
        StatusCode::FORBIDDEN => fail(
            StatusCode::FORBIDDEN,
            ErrorCode::AccessDenied,
            "Your role can't retry runs. A member of your team can.",
        ),
        StatusCode::TOO_MANY_REQUESTS => fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "The monthly token limit is reached, so no new run can start.",
        ),
        StatusCode::NOT_FOUND => fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "Your team has no run with this id.",
        ),
        StatusCode::INTERNAL_SERVER_ERROR => fail(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::Unavailable,
            "The retry couldn't be started. Try again.",
        ),
        _ => fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "This run can't be tried again: it still works, it was tried again already, or its work is done.",
        ),
    }
}

/// `POST /api/runner/runs/{run_id}/answer`: answers a run's questions, as
/// the run page does and checked the same way.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/answer", tag = "Runner", request_body = AnswerPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = AnswerDone), (status = 400, body = runner_api::ErrorBody),
        (status = 403, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody),
        (status = 429, body = runner_api::ErrorBody)))]
pub async fn answer(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<AnswerPost>,
) -> Response {
    use crate::routes::run_answer;
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    let body = run_answer::AnswerRun {
        answers: req
            .answers
            .into_iter()
            .map(|a| run_answer::GivenAnswer {
                question_id: a.question_id,
                answer: a.answer,
            })
            .collect(),
    };
    match run_answer::answer(&state, &c.member, &run_id, body).await {
        Ok(a) => ok(AnswerDone {
            status: a.status,
            run_id: a.run_id,
        }),
        // A machine reads 404 as a server from before this command.
        Err((StatusCode::NOT_FOUND, _)) => fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "Your team has no run with this id.",
        ),
        Err(r) => refused(r),
    }
}

/// `POST /api/runner/runs/{run_id}/say`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/say", tag = "Runner", request_body = SayPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = SayAnswer), (status = 403, body = runner_api::ErrorBody),
        (status = 404, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody)))]
pub async fn say(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<SayPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    let (text, key) = (&req.text, &req.key);
    match run_messages::say_once(&state, &c.member, &run_id, text, Source::Cli, key).await {
        Ok(s) => ok(SayAnswer {
            id: s.message.id.clone(),
            read: s.message.was_read(),
            read_at: s.message.read_at.clone(),
            run_id: s.run_id,
            route: s.route,
            followup_run_id: s.followup_run_id,
            message: s.message.waiting().then_some(runner_api::steer::Steer {
                id: s.message.id,
                at: s.message.at,
                by_name: s.message.by_name,
                source: s.message.source,
                text: s.message.text,
            }),
            said: s.said,
        }),
        Err(r) => refused(r),
    }
}

/// `?after=`, and `active=1` as in [`Which`].
#[derive(Debug, Default, serde::Deserialize)]
pub struct After {
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default)]
    pub active: Option<String>,
}

/// `GET /api/runner/runs/{run_id}/conversation`.
#[utoipa::path(get, path = "/api/runner/runs/{run_id}/conversation", tag = "Runner",
    params(("run_id" = String, Path), ("after" = Option<String>, Query),
        ("active" = Option<String>, Query, description = "`1`: the person typed something since the last time.")),
    responses((status = 200, body = Conversation), (status = 404, body = runner_api::ErrorBody)))]
pub async fn conversation(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Query(q): Query<After>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if typed(q.active.as_deref()) {
        super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    }
    let item = match run_messages::read_run(&state, &c.member.team_id, &run_id).await {
        Ok(i) => i,
        Err(r) => return refused(r),
    };
    let conv = run_messages::conversation_of(&run_id, &item, q.after.as_deref());
    let v = serde_json::to_value(&conv).unwrap_or_default();
    match serde_json::from_value::<Conversation>(v) {
        Ok(mut out) => {
            for (said, m) in out.messages.iter_mut().zip(&conv.messages) {
                said.read = m.was_read();
                said.mine = m.by == c.member.sub;
            }
            out.told = told(&item);
            ok(out)
        }
        Err(e) => unavailable("Conversation not shaped", e),
    }
}

/// What the run asked, what people answered in CoderHelm, and why it
/// stopped, oldest first.
fn told(i: &Item) -> Vec<Told> {
    use crate::routes::api::{run_answers, run_asked};
    let mut out = Vec::new();
    if let Some(asked) = run_asked(i) {
        out.extend(asked.questions.into_iter().map(|q| Told {
            id: format!("asked-{}", q.id),
            at: asked.asked_at.clone(),
            kind: "question".into(),
            by_name: String::new(),
            text: q.question,
        }));
    }
    out.extend(run_answers(i).into_iter().map(|a| Told {
        id: format!("answered-{}", a.question_id),
        at: a.answered_at,
        kind: "answer".into(),
        by_name: a.author,
        text: a.answer,
    }));
    let why = match text(i, "error_message") {
        m if m.trim().is_empty() => text(i, "error"),
        m => m,
    };
    if text(i, "status") == common::run_status::FAILED && !why.trim().is_empty() {
        // When it stopped isn't on the record: its last change may be later.
        out.push(Told {
            id: "stopped".into(),
            kind: "error".into(),
            text: common::rendered::strip_ansi(&why),
            ..Default::default()
        });
    }
    out
}

/// `POST /api/runner/runs/{run_id}/steer`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/steer", tag = "Runner", request_body = Taken,
    params(("run_id" = String, Path)),
    responses((status = 200), (status = 409, body = runner_api::ErrorBody)))]
pub async fn taken(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<Taken>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let team = c.device.team_id.clone();
    let rec = match tables(&state).run_local(&team, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Err(e) => return unavailable("Run not read for a message", e),
    };
    if !rec.lease.is(&c.holder(), req.epoch) {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This machine isn't working the run now.",
        );
    }
    let by = c.holder();
    let table = &state.config.runs_table_name;
    let few =
        |ids: &[String]| -> Vec<String> { ids.iter().take(steer::MAX_MESSAGES).cloned().collect() };
    for id in req.taken.iter().take(steer::MAX_MESSAGES) {
        steer::mark_taken(&state.dynamo, table, &team, &run_id, id, &by, "").await;
    }
    if !req.read.is_empty() {
        // The words that come with it are its reply to the same messages.
        let words = match req.read == req.replied {
            true => req.reply.as_str(),
            false => "",
        };
        let ids = few(&req.read);
        steer::mark_read(&state.dynamo, table, &team, &run_id, &ids, words).await;
    }
    if req.read != req.replied && !req.replied.is_empty() && !req.reply.trim().is_empty() {
        let ids = few(&req.replied);
        steer::set_reply(&state.dynamo, table, &team, &run_id, &ids, &req.reply).await;
    }
    (StatusCode::OK, Json(serde_json::json!({ "ok": true }))).into_response()
}
