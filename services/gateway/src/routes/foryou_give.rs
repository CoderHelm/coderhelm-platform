//! Give to CoderHelm, from the For you page.
//!
//! - `GET /api/foryou/give?key=BOOK-112` ([`preview`]): what CoderHelm knows
//!   before it starts: the fit, the repositories, the files the ticket names,
//!   the tests, and that the plan comes first. The planner has no dry-run
//!   mode, so the preview says what is known and that the plan is written
//!   at the start of the run (and, with "Draft a plan first", waits for the
//!   person's OK before any code).
//! - `POST /api/foryou/give` ([`give`]): records the person as the owner
//!   (`FORYOU#GIVE#<ticket>`), then asks the team's Jira app to add the
//!   team's trigger label to the ticket. Jira sends that change like any
//!   person's label, and the run starts through the label path
//!   (`jira_webhook::ticket_triggers`), crediting the owner
//!   ([`owner_for_event`]). CoderHelm is the delegate; the ticket stays
//!   assigned to the person. Answered at once; the page then shows the run
//!   from the runs table as it starts. With `start_after` (or `start_now`) it
//!   also says when: the order rule and the give are one action
//!   (`give_start::give_with`).

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::foryou::{self, Given};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use super::foryou::{reads, repo_hints, sprint_ticket, Sprint};
use super::foryou_link::user_of;
use super::give_start::{self, Order, Start, StartAfter};
use crate::models::Claims;
use crate::AppState;

type Refusal = (StatusCode, Json<Value>);

fn refuse(code: StatusCode, msg: &str) -> Refusal {
    (code, Json(json!({ "error": msg })))
}

#[derive(Deserialize)]
pub struct KeyQuery {
    pub key: String,
}

/// The ticket, from the person's own sprint: only a ticket assigned to them.
async fn own_ticket(
    state: &Arc<AppState>,
    claims: &Claims,
    key: &str,
) -> Result<
    (
        super::foryou::SprintTicket,
        String,
        Arc<super::foryou::Reads>,
    ),
    Refusal,
> {
    if !super::chat_work_tickets::valid_key(key) {
        return Err(refuse(StatusCode::BAD_REQUEST, "That isn't a Jira key."));
    }
    let user = user_of(claims);
    let proof = crate::identity::jira_proof(state, &claims.team_id, &user).await;
    let Some(account) = proof.proven().map(str::to_string) else {
        // Only the ticket's own assignee gives it: the answer says how to
        // prove it, and the sheet does that in place.
        return Err((
            StatusCode::CONFLICT,
            Json(crate::identity::needs_proof_for(state, &claims.team_id, &proof).await),
        ));
    };
    let r = reads(state, claims, Some(&account), false).await;
    let Sprint::Ok(list) = &r.sprint else {
        return Err(refuse(
            StatusCode::CONFLICT,
            "Your sprint couldn't be read from Jira, so nothing was started.",
        ));
    };
    let Some(raw) = list.iter().find(|v| v["key"].as_str() == Some(key)) else {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Only a ticket in your open sprint, assigned to you, can be given from here.",
        ));
    };
    Ok((sprint_ticket(raw), account, r))
}

/// GET /api/foryou/give?key= — what is known before anything starts.
pub async fn preview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<KeyQuery>,
) -> Result<Json<Value>, Refusal> {
    let (t, _, r) = own_ticket(&state, &claims, q.key.trim()).await?;
    let waits = {
        let store = super::course::rules_store(&state);
        let facts = super::course_hooks::facts(&state);
        let cmp = super::course::compare(&state, &claims.team_id).await;
        let order = Order {
            store: &store,
            facts: &facts,
            cmp: &cmp,
            team: &claims.team_id,
            now: chrono::Utc::now().timestamp(),
        };
        order.waits(&t.key).await.unwrap_or_default()
    };
    let repos = super::brain::load_repos(&state, &claims.team_id).await;
    let names: Vec<String> = repos.iter().map(|x| x.name.clone()).collect();
    let (hint, source) = repo_hints(&t, &names, &r.runs);
    let facts = foryou::TicketFacts {
        key: t.key.clone(),
        title: t.title.clone(),
        description: t.description.clone(),
        issue_type: t.issue_type.clone(),
        labels: t.labels.clone(),
        components: t.components.clone(),
        priority: t.priority.clone(),
        points: t.points,
        repos: hint.clone(),
        repo_source: source.into(),
        tests: None,
        tests_why: String::new(),
    };
    let mut facts = facts;
    if hint.len() == 1 {
        let read = super::foryou_tests::for_repos(&state, &claims.team_id, &hint).await;
        let named = foryou::named_files(&t.description);
        let (has, why) = foryou::tests_signal(&hint[0], read.get(&hint[0]), &named);
        facts.tests = has;
        facts.tests_why = why;
    }
    let fit = foryou::fit(&facts);
    let criteria: Vec<String> = t
        .description
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with("- [ ]") || l.starts_with("[ ]") || l.starts_with("AC:"))
        .map(|l| {
            l.trim_start_matches("- [ ]")
                .trim_start_matches("[ ]")
                .trim_start_matches("AC:")
                .trim()
                .to_string()
        })
        .filter(|l| !l.is_empty())
        .take(8)
        .collect();
    // A plan this ticket's newest run already wrote (a "Draft a plan first"
    // run, or one at work): shown as written, steps, files and tests.
    let newest = r
        .runs
        .iter()
        .filter(|x| x.get("ticket_id").and_then(|v| v.as_s().ok()) == Some(&t.key))
        .max_by_key(|x| {
            x.get("created_at")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        })
        .and_then(|x| x.get("run_id").and_then(|v| v.as_s().ok()).cloned());
    let written = match &newest {
        Some(run) => match super::api::read_run_openspec(&state, &claims.team_id, run).await {
            Ok((files, _)) => {
                let text = |k: &str| files.get(k).and_then(Value::as_str).unwrap_or_default();
                Some((
                    run.clone(),
                    common::plan_view::parse(text("tasks"), text("design")),
                ))
            }
            Err(_) => None,
        },
        None => None,
    }
    .filter(|(_, v)| !v.is_empty());
    let plan = match &written {
        Some((run, view)) => json!({
            "available": true,
            "run_id": run,
            "text": "The plan CoderHelm's planner wrote for this ticket, before any code.",
            "view": view,
        }),
        None => json!({
            "available": false,
            "text": "CoderHelm writes its plan from the ticket and the code before any change. With \"Pause after the plan\" it plans only, then shows you every step, file and test for your OK before it codes.",
        }),
    };
    Ok(Json(json!({
        "key": t.key,
        "title": t.title,
        "points": t.points,
        "fit": fit,
        "repos": hint,
        "repo_source": source,
        "files": foryou::named_files(&t.description),
        "criteria": criteria,
        "plan": plan,
        "plan_first_default": fit.band != foryou::Band::Good,
        // That this server takes `start_after` and `start_now`, and what holds
        // the ticket's start already.
        "start": { "after": true, "waits": give_start::waits_json(&waits) },
        "owner": "you",
        "delegate": "CoderHelm",
        "effect": "The ticket stays assigned to you in Jira. CoderHelm opens one pull request on its own branch, and someone other than you approves it. You can stop it at any time.",
    })))
}

#[derive(Deserialize)]
pub struct GiveBody {
    pub key: String,
    #[serde(default)]
    pub plan_first: bool,
    /// Start after this ticket merges (or is in staging or production), in
    /// place of the order rules that hold it now.
    #[serde(default)]
    pub start_after: Option<StartAfter>,
    /// Start now: the order rules that hold it are removed. Neither this nor
    /// `start_after`: the order stands as it is.
    #[serde(default)]
    pub start_now: bool,
    /// Where this one ticket runs: `local` (its assignee's machine, only
    /// the assignee may pick it), `cloud`, or `machine:<device id>` (one
    /// machine of the team: an admin's pick, or the machine's owner's, with
    /// its owner's consent). Absent: the team's "Where work runs".
    #[serde(default, rename = "where")]
    pub run_where: Option<String>,
    /// Where this ticket's plan is written: `mac` (its assignee's machine,
    /// only the assignee may pick it) or `cloud`. Absent: the person's
    /// "Plan on this Mac too".
    #[serde(default)]
    pub plan_on: Option<String>,
}

/// POST /api/foryou/give — start CoderHelm on one of your sprint tickets.
pub async fn give(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<GiveBody>,
) -> Result<(StatusCode, Json<Value>), Refusal> {
    let allowed = claims.require_role(1);
    allowed.map_err(|_| refuse(StatusCode::FORBIDDEN, "Your role can't start runs."))?;
    let key = body.key.trim().to_string();
    if body
        .run_where
        .as_deref()
        .is_some_and(|w| !matches!(w, "local" | "cloud") && !w.starts_with("machine:"))
    {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "Where is local, cloud, or machine:<machine id>.",
        ));
    }
    // One machine for this run: checked now (the giver's own ticket is
    // assigned work).
    let run_where = match body.run_where.as_deref() {
        Some(w) => Some(
            super::local_runs::where_for(
                &state,
                &claims,
                w,
                runner_api::team_work::WorkKind::Assigned,
            )
            .await
            .map_err(|why| refuse(StatusCode::BAD_REQUEST, &why))?,
        ),
        None => None,
    };
    if body
        .plan_on
        .as_deref()
        .is_some_and(|p| runner_api::plan_here::PlanOn::parse(p).is_none())
    {
        return Err(refuse(StatusCode::BAD_REQUEST, "Plan on is mac or cloud."));
    }
    let (_, account, r) = own_ticket(&state, &claims, &key).await?;
    // A run already working on it: nothing doubles.
    let busy = r.runs.iter().any(|i| {
        i.get("ticket_id")
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            == Some(key.as_str())
            && i.get("status")
                .and_then(|v| v.as_s().ok())
                .is_some_and(|s| {
                    common::pr_view::RUN_ACTIVE.contains(&s.as_str())
                        || s == common::run_status::NEEDS_INPUT
                })
    });
    if busy {
        return Err(refuse(
            StatusCode::CONFLICT,
            &format!("CoderHelm is already working on {key}."),
        ));
    }
    if r.runs.iter().any(|i| {
        let s = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).map(String::as_str);
        s("ticket_id") == Some(key.as_str())
            && s("status") == Some(common::run_status::AWAITING_CHANGE)
    }) {
        return Err(refuse(
            StatusCode::CONFLICT,
            &format!("CoderHelm already has {key} and is waiting to start it."),
        ));
    }
    let t_now = chrono::Utc::now().timestamp();
    let start = give_start::start_of(
        &key,
        body.start_after.as_ref(),
        body.start_now,
        &user_of(&claims),
        t_now,
    )?;
    let jira = super::chat_work_tickets::load(&state, &claims.team_id).await;
    let Some(app) = jira.app.as_ref() else {
        return Err(refuse(StatusCode::CONFLICT, jira.off_words()));
    };
    let label = super::jira_webhook::trigger_label_of(&state, &claims.team_id).await;
    let owner_name = super::run_close::profile_name(&state, &claims)
        .await
        .unwrap_or_default();
    let table = state.config.settings_table_name.as_str();
    let team = claims.team_id.as_str();
    let store = super::course::rules_store(&state);
    let facts = super::course_hooks::facts(&state);
    let cmp = super::course::compare(&state, team).await;
    let order = Order {
        store: &store,
        facts: &facts,
        cmp: &cmp,
        team,
        now: t_now,
    };
    let changed = {
        let (state, claims, body) = (&state, &claims, &body);
        let (key, account, label) = (&key, &account, &label);
        give_start::give_with(&order, key, &start, |waits_for| async move {
            let before = foryou::read_given(&state.dynamo, table, team, key).await;
            let given = Given {
                ticket: key.clone(),
                owner: claims.sub.clone(),
                owner_name,
                owner_jira: account.clone(),
                plan_first: body.plan_first,
                given_at: t_now,
                approved_at: 0,
                started_at: 0,
                waits_for,
                approach: String::new(),
            };
            // How CoderHelm would do it, when the person asked for that
            // first: the run's planner starts from it.
            let given = super::ticket_details::given_with_approach(state, team, given).await;
            foryou::put_given(&state.dynamo, table, team, &given)
                .await
                .map_err(|e| {
                    warn!(error = %e, "For you: give not recorded");
                    refuse(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "That couldn't be saved. Try again.",
                    )
                })?;
            let http = common::mcp_remote::http::GuardedHttps;
            let why = match ask_give(&http, app, key, label, account).await {
                GiveAnswer::Given => return Ok(()),
                GiveAnswer::Old => format!(
                    "Your Jira site runs an older CoderHelm app that can't start work from here. Add the label {label} to {key} in Jira (you stay the owner), or ask your Jira admin to update the app."
                ),
                GiveAnswer::Refused(why) => format!("Jira didn't take it: {why}."),
            };
            // Nothing was given: the page must not say CoderHelm has it.
            let back = match &before {
                Some(g) => foryou::put_given(&state.dynamo, table, team, g).await,
                None => foryou::delete_given(&state.dynamo, table, team, key).await,
            };
            if let Err(e) = back {
                warn!(error = %e, "For you: a failed give wasn't taken back");
            }
            Err(refuse(StatusCode::CONFLICT, &why))
        })
        .await?
    };
    // The one-off choice of where it runs, read when its Jira event starts
    // the run (the ticket is the giver's own: they are its assignee).
    if run_where.is_some() || body.plan_on.is_some() {
        super::local_runs::remember_give_route(
            &state,
            team,
            &key,
            &claims.sub,
            run_where.as_deref().unwrap_or(""),
            body.plan_on.as_deref(),
        )
        .await;
    }
    // The run reads the order when it starts, which is after this.
    give_start::links_ignored(&state, team, &changed.change).await;
    give_start::links_written(&state, &claims, &changed.change).await;
    if start != Start::Keep {
        super::course::forget_all(&state, team).await;
    }
    super::foryou::person_changed(&state, &claims).await;
    info!(team_id = %claims.team_id, plan_first = body.plan_first, waits = changed.waits.len(), "For you: a ticket was given to CoderHelm");
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "state": if changed.waits.is_empty() { "starting" } else { "waiting" },
            "ticket": key,
            "plan_first": body.plan_first,
            "waits": give_start::waits_json(&changed.waits),
            "met": changed.met,
            "owner": "you",
            "delegate": "CoderHelm",
            "message": give_start::given_message(&key, &changed, body.plan_first),
        })),
    ))
}

/// What the Jira app said to a give.
#[derive(Debug, PartialEq)]
pub enum GiveAnswer {
    Given,
    /// The site's app predates the give mode.
    Old,
    Refused(String),
}

pub async fn ask_give(
    http: &dyn common::mcp_remote::http::Http,
    app: &super::chat_work_tickets::JiraApp,
    key: &str,
    label: &str,
    account: &str,
) -> GiveAnswer {
    use common::mcp_remote::http::{HttpRequest, Limit};
    let body = json!({"forge_secret": app.secret, "give": {"key": key, "label": label, "account_id": account}});
    let r = match http
        .send(HttpRequest::json(&app.issues_url, &body, Limit::Metadata))
        .await
    {
        Ok(r) => r,
        Err(e) => return GiveAnswer::Refused(format!("Jira couldn't be reached ({e})")),
    };
    if r.status != 200 {
        return GiveAnswer::Refused(format!("Jira's app answered {}", r.status));
    }
    let v = r.json().unwrap_or(Value::Null);
    if !v["given"].is_object() {
        return GiveAnswer::Old;
    }
    if v["given"]["ok"] == true {
        GiveAnswer::Given
    } else {
        GiveAnswer::Refused(
            v["given"]["why"]
                .as_str()
                .unwrap_or("it gave no reason")
                .to_string(),
        )
    }
}

/// The owner to credit for a Jira event on `ticket`: the person who gave it
/// from For you in the last minutes, once. `None` for any other event.
pub async fn owner_for_event(
    state: &AppState,
    team: &str,
    ticket: &str,
) -> Option<common::requester::Requester> {
    let table = &state.config.settings_table_name;
    let mut g = foryou::read_given(&state.dynamo, table, team, ticket).await?;
    let now = chrono::Utc::now().timestamp();
    if !foryou::awaits_event(&g, now) {
        return None;
    }
    g.started_at = now;
    if let Err(e) = foryou::put_given(&state.dynamo, table, team, &g).await {
        warn!(error = %e, "For you: give not marked started");
    }
    common::requester::Requester::jira_user(&json!({
        "accountId": g.owner_jira,
        "displayName": g.owner_name,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::chat_work_needs::tests::app;
    use crate::routes::chat_work_prs::tests::fake;

    #[tokio::test]
    async fn the_jira_app_adds_the_label_or_says_why_not() {
        let ok = fake(|r| {
            let body: Value = serde_json::from_slice(r.body.as_deref().unwrap_or(b"{}")).unwrap();
            assert_eq!(body["give"]["key"], "BOOK-112");
            assert_eq!(body["give"]["label"], "coderhelm");
            assert_eq!(body["give"]["account_id"], "557058:a1b2c3d4");
            (200, json!({"given": {"ok": true, "key": "BOOK-112"}}))
        });
        assert_eq!(
            ask_give(&ok, &app(), "BOOK-112", "coderhelm", "557058:a1b2c3d4").await,
            GiveAnswer::Given
        );
        let old = fake(|_| (200, json!({"issues": []})));
        assert_eq!(
            ask_give(&old, &app(), "BOOK-112", "coderhelm", "557058:a1b2c3d4").await,
            GiveAnswer::Old
        );
        let no = fake(|_| {
            (
                200,
                json!({"given": {"ok": false, "why": "BOOK-112 isn't assigned to you"}}),
            )
        });
        assert_eq!(
            ask_give(&no, &app(), "BOOK-112", "coderhelm", "557058:a1b2c3d4").await,
            GiveAnswer::Refused("BOOK-112 isn't assigned to you".into())
        );
    }
}
