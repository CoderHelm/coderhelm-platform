//! What became of a merged change after it deployed (`common::after_deploy`):
//! the read the run page shows, and what a person can ask for when something
//! got worse, from there or from For you.
//!
//! - The webhook hands a pull request to the worker when it opens and when it
//!   merges ([`on_pull_request`]); the worker reads the repository's setting
//!   and does the rest.
//! - [`ask`] starts a linked fix run, or CoderHelm's revert pull request. It
//!   checks the person's role, reads the answer from the record (never from
//!   the request), claims the ask so two people never start the same one, and
//!   writes a line in the team's audit log. Nothing here merges anything.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::after_deploy::{self as ad, Stage, Watch, Worse};
use common::foryou_signals as sig;
use common::messages::{AfterDeployMessage, AfterDeployStep};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};
use utoipa::{IntoParams, ToSchema};

use super::foryou_signals::{claim, finish_claim, refuse, release_claim, Refusal};
use crate::models::{Claims, TicketMessage, TicketSource, WorkerMessage};
use crate::AppState;

/// A pull request opened or merged: the worker writes down what should
/// change, or starts the watch. Whether the repository wants it is the
/// worker's read.
pub fn message_of(
    action: &str,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Option<AfterDeployMessage> {
    let pr = &payload["pull_request"];
    let step = match action {
        "opened" | "ready_for_review" => AfterDeployStep::Open,
        "closed" if pr["merged"].as_bool() == Some(true) => AfterDeployStep::Merged,
        _ => return None,
    };
    let repo = payload["repository"]["full_name"].as_str()?;
    // Only what reaches the default branch reaches production by it.
    if pr["base"]["ref"] != payload["repository"]["default_branch"] {
        return None;
    }
    Some(AfterDeployMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo: repo.to_string(),
        pr_number: pr["number"].as_u64().filter(|n| *n > 0)?,
        step,
    })
}

pub async fn on_pull_request(
    state: &AppState,
    action: &str,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) {
    let Some(m) = message_of(action, payload, installation_id, team_id) else {
        return;
    };
    let msg = WorkerMessage::AfterDeploy(m);
    if let Err(e) =
        super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &msg).await
    {
        warn!(error = ?e, "Could not hand a pull request on to be watched after its deploy");
    }
}

/// Which merged pull request.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct WhichPr {
    /// The repository, `owner/name`.
    pub repo: String,
    /// The pull request's number.
    pub pr: u64,
}

/// One of the two answers.
#[derive(Debug, Serialize, ToSchema)]
pub struct AfterDeployAnswer {
    /// `yes`, `no` or `could_not_tell`.
    #[schema(example = "yes")]
    pub is: String,
    /// Why, in a sentence or two.
    #[schema(example = "It hasn't happened since the deploy, in 48,210 lines logged.")]
    pub why: String,
}

/// Where the change went live.
#[derive(Debug, Serialize, ToSchema)]
pub struct AfterDeployed {
    /// When the deploy finished.
    #[schema(example = "2026-01-05T11:00:00Z")]
    pub at: String,
    /// The environment, as the repository names it.
    #[schema(example = "production")]
    pub environment: String,
    /// The deploy on GitHub, when it has a page.
    #[schema(example = "https://github.com/fernway/shop/actions/runs/7")]
    pub url: String,
}

/// Another change of the same hours. It may be part of what changed.
#[derive(Debug, Serialize, ToSchema)]
pub struct AlsoChanged {
    /// The change, by its title.
    #[schema(example = "Move the cart total into its own module (#40)")]
    pub what: String,
    /// Its page on GitHub.
    #[schema(example = "https://github.com/fernway/shop/pull/40")]
    pub url: String,
}

/// What a person already asked for.
#[derive(Debug, Serialize, ToSchema)]
pub struct AfterDeployAsk {
    /// `fix` or `revert`.
    #[schema(example = "fix")]
    pub op: String,
    /// Who asked.
    #[schema(example = "@dana")]
    pub by: String,
    /// What came of it.
    #[schema(example = "a fix run is working on it")]
    pub what: String,
    /// Where to see it.
    #[schema(example = "/runs")]
    pub url: String,
}

/// A merged change and what became of it after its deploy.
#[derive(Debug, Serialize, ToSchema)]
pub struct AfterDeploy {
    /// The repository, `owner/name`.
    #[schema(example = "fernway/shop")]
    pub repo: String,
    /// The pull request's number.
    #[schema(example = 41)]
    pub pr: u64,
    /// `written` while the pull request is open, `merged` until it is in
    /// production, `watching` while the hours after it pass, then `done`.
    #[schema(example = "watching")]
    pub stage: String,
    /// What should change, written before the merge.
    #[schema(example = "\"no such column: discount\" stops in the `/ecs/shop-api` logs.")]
    pub expected: String,
    /// How many hours after the deploy are watched.
    #[schema(example = 24)]
    pub hours: u64,
    /// Where and when it went live. Null until it has.
    pub deployed: Option<AfterDeployed>,
    /// When the last look is due, while it is being watched.
    #[schema(example = "2026-01-06T11:00:00Z")]
    pub answer_due_at: Option<String>,
    /// `fixed`, `not_fixed`, `got_worse` or `could_not_tell`. Null until
    /// there is an answer.
    #[schema(example = "fixed")]
    pub verdict: Option<String>,
    /// Did the problem the change was for stop?
    pub fixed: Option<AfterDeployAnswer>,
    /// Did anything get worse?
    pub worse: Option<AfterDeployAnswer>,
    /// The error lines or alerts that show it, with secrets removed.
    #[schema(example = json!(["/ecs/shop-api: ERROR checkout: discount must be a number (64 lines)"]))]
    pub evidence: Vec<String>,
    /// What couldn't be looked at, and what would let CoderHelm look.
    #[schema(example = json!(["No AWS account is connected, so CoderHelm can't read the service's logs."]))]
    pub missing: Vec<String>,
    /// What else merged or was deployed close to it.
    pub also_changed: Vec<AlsoChanged>,
    /// What people already asked CoderHelm to do about it.
    pub asked: Vec<AfterDeployAsk>,
    /// Whether a fix run or a revert can be asked for now.
    #[schema(example = false)]
    pub can_ask: bool,
}

/// The record of one pull request, or null when it isn't watched.
#[derive(Debug, Serialize, ToSchema)]
pub struct AfterDeployResponse {
    /// The record, or null.
    pub watch: Option<AfterDeploy>,
}

fn iso(t: i64) -> String {
    common::pr_view::rfc3339(t).unwrap_or_default()
}

fn word<T: Serialize>(v: &T) -> String {
    serde_json::to_value(v)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

/// Pure: the record as the page and the API show it.
pub fn view_of(w: &Watch, claims: Vec<sig::ActClaim>) -> AfterDeploy {
    let a = w.answer.as_ref();
    let key = ad::key(&w.repo, w.pr);
    let asked: Vec<AfterDeployAsk> = claims
        .into_iter()
        .filter(|c| c.key == key)
        .map(|c| AfterDeployAsk {
            op: c.op,
            by: c.by,
            what: c.what,
            url: c.href,
        })
        .collect();
    AfterDeploy {
        repo: w.repo.clone(),
        pr: w.pr,
        stage: word(&w.stage),
        expected: w.expect.what.clone(),
        hours: w.hours,
        deployed: w.deployed.as_ref().map(|d| AfterDeployed {
            at: iso(d.at),
            environment: d.env.clone(),
            url: d.url.clone(),
        }),
        answer_due_at: w
            .deployed
            .as_ref()
            .filter(|_| w.stage == Stage::Watching)
            .map(|d| iso(ad::last_look_at(d.at, w.hours))),
        verdict: a.map(|a| a.verdict().as_str().to_string()),
        fixed: a.map(|a| AfterDeployAnswer {
            is: word(&a.fixed.is),
            why: a.fixed.why.clone(),
        }),
        worse: a.map(|a| AfterDeployAnswer {
            is: word(&a.worse.is),
            why: a.worse.why.clone(),
        }),
        evidence: a.map(|a| a.evidence.clone()).unwrap_or_default(),
        missing: a.map(|a| a.missing.clone()).unwrap_or_default(),
        also_changed: w
            .others
            .iter()
            .map(|o| AlsoChanged {
                what: o.what.clone(),
                url: o.url.clone(),
            })
            .collect(),
        can_ask: a.is_some_and(|a| a.worse.is == Worse::Yes) && asked.is_empty(),
        asked,
    }
}

async fn load(
    state: &AppState,
    team: &str,
    repo: &str,
    pr: u64,
) -> Result<Option<Watch>, StatusCode> {
    ad::load(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        &ad::sk(repo, pr),
    )
    .await
    .map_err(|e| {
        warn!(error = %e, "After a deploy: record not read");
        StatusCode::BAD_GATEWAY
    })
}

/// What became of a merged pull request after its deploy
///
/// Did the problem the change was for stop, and did anything get worse? The
/// answer compares the hours after the deploy with the same hours of earlier
/// days, and says so when it can't tell.
#[utoipa::path(
    get,
    path = "/api/after-deploy",
    operation_id = "get_after_deploy",
    tag = "Pull requests",
    params(WhichPr),
    responses(
        (status = 200, description = "The record, or null when the pull request isn't watched", body = AfterDeployResponse),
        (status = 401, description = "Missing or invalid API key"),
    ),
    security(("api_key" = ["view"]))
)]
pub async fn get(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<WhichPr>,
) -> Result<Json<AfterDeployResponse>, StatusCode> {
    if !common::log_findings::valid_repo(&q.repo) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let Some(w) = load(&state, &claims.team_id, &q.repo, q.pr).await? else {
        return Ok(Json(AfterDeployResponse { watch: None }));
    };
    let asked = if w.answer.is_some() {
        super::foryou_signals::claims_of(&state, &claims.team_id, chrono::Utc::now().timestamp())
            .await
    } else {
        Vec::new()
    };
    Ok(Json(AfterDeployResponse {
        watch: Some(view_of(&w, asked)),
    }))
}

#[derive(Debug, Deserialize)]
pub struct AskBody {
    pub repo: String,
    pub pr: u64,
    /// `fix` or `revert`.
    pub op: String,
}

/// POST /api/after-deploy/ask, from the run page.
pub async fn post(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<AskBody>,
) -> Result<Json<Value>, Refusal> {
    claims.require_role(1).map_err(|c| {
        refuse(
            c,
            "Your role can't start runs. Ask an admin for member access.",
        )
    })?;
    super::foryou_signals::may_start(&state, &claims).await?;
    ask(&state, &claims, &body.repo, body.pr, &body.op, None).await
}

/// Starts what a person asked for about a change after which something got
/// worse. The caller has checked the person may start runs
/// (`foryou_signals::may_start`).
pub async fn ask(
    state: &AppState,
    claims: &Claims,
    repo: &str,
    pr: u64,
    op: &str,
    route: Option<String>,
) -> Result<Json<Value>, Refusal> {
    let team = claims.team_id.as_str();
    if !matches!(op, "fix" | "revert") || !common::log_findings::valid_repo(repo) {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "That action isn't one CoderHelm offers.",
        ));
    }
    let w = load(state, team, repo, pr)
        .await
        .map_err(|c| refuse(c, "That couldn't be read. Try again."))?
        .filter(|w| w.answer.as_ref().is_some_and(|a| a.worse.is == Worse::Yes))
        .ok_or_else(|| {
            refuse(
                StatusCode::GONE,
                "Nothing is marked worse after this pull request's deploy.",
            )
        })?;
    let (owner, name) = w
        .repo
        .split_once('/')
        .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "No such repository."))?;
    let installation = super::api::get_team_installation_id(state, team)
        .await
        .map_err(|c| refuse(c, "The GitHub app isn't installed."))?;
    if op == "fix"
        && super::github_webhook::check_run_budget(state, team)
            .await
            .is_some()
    {
        return Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            "The monthly token limit is reached, so no new work can start.",
        ));
    }
    let key = ad::key(&w.repo, w.pr);
    let by = claims
        .github_login
        .as_deref()
        .filter(|l| !l.is_empty())
        .map(|l| format!("@{l}"))
        .unwrap_or_else(|| claims.email.clone());
    let t = chrono::Utc::now().timestamp();
    claim(state, team, &key, op, &by, sig::claim_words(op), t)
        .await
        .map_err(|e| refuse(StatusCode::CONFLICT, &e))?;
    let msg = if op == "revert" {
        WorkerMessage::ForYouRevert(common::messages::ForYouRevertMessage {
            team_id: team.to_string(),
            installation_id: installation,
            repo_owner: owner.to_string(),
            repo_name: name.to_string(),
            pr_number: w.pr,
            merge_sha: w.merge_sha.clone(),
            base_branch: w.base_branch.clone(),
            cause: "got_worse".to_string(),
            evidence: w
                .answer
                .iter()
                .flat_map(|a| {
                    std::iter::once(a.worse.why.clone()).chain(
                        a.evidence
                            .iter()
                            .map(|e| format!("`{}`", e.replace('`', "'"))),
                    )
                })
                .collect(),
            key: key.clone(),
        })
    } else {
        let (ticket_id, title, body) = w.fix_ticket_of();
        let (content, reopened) = super::trigger_gate::alert_firing();
        let gate = super::trigger_gate::gate_ticket_trigger(
            state, team, &ticket_id, content, true, reopened, None, false,
        )
        .await;
        if !matches!(gate, super::trigger_gate::TicketGate::Enqueue) {
            release_claim(state, team, &key, op).await;
            return Err(refuse(
                StatusCode::CONFLICT,
                "A run is already working on this.",
            ));
        }
        WorkerMessage::Ticket(TicketMessage {
            team_id: team.to_string(),
            installation_id: installation,
            source: TicketSource::Alert,
            ticket_id,
            title,
            body,
            repo_owner: owner.to_string(),
            repo_name: name.to_string(),
            issue_number: 0,
            sender: claims
                .github_login
                .clone()
                .unwrap_or_else(|| claims.email.clone()),
            requester: common::requester::Requester::member(
                claims.github_login.as_deref(),
                &claims.email,
            ),
            base_branch: w.base_branch.clone(),
            image_attachments: vec![],
            route_override: route,
            ..Default::default()
        })
    };
    if let Err(e) =
        super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &msg).await
    {
        warn!(error = ?e, "After a deploy: the ask was not queued");
        release_claim(state, team, &key, op).await;
        return Err(refuse(
            StatusCode::BAD_GATEWAY,
            "CoderHelm couldn't be reached. Try again.",
        ));
    }
    let entry = super::roles::AuditEntry {
        action: "after_deploy_ask",
        role_id: "",
        role_name: "",
        detail: format!(
            "Asked CoderHelm for a {} after #{} of {} was deployed",
            if op == "fix" {
                "fix run"
            } else {
                "revert pull request"
            },
            w.pr,
            w.repo
        ),
    };
    if let Err(e) = super::roles::record(state, claims, entry).await {
        warn!(error = ?e, "After a deploy: audit line not written");
    }
    info!(team, repo = %w.repo, pr = w.pr, op, "After a deploy: asked for");
    if op == "revert" {
        return Ok(Json(json!({
            "effect": "CoderHelm is opening a revert pull request. It is not merged without your team's approval.",
        })));
    }
    finish_claim(state, team, &key, op, sig::claim_words("fix"), "/runs").await;
    Ok(Json(json!({
        "effect": "CoderHelm is working on a fix. It opens a pull request for the team to review.",
        "href": "/runs",
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(action: &str, merged: bool, base: &str) -> Option<AfterDeployMessage> {
        message_of(
            action,
            &json!({
                "repository": {"full_name": "fernway/shop", "default_branch": "main"},
                "pull_request": {"number": 41, "merged": merged, "base": {"ref": base}},
            }),
            7,
            "T",
        )
    }

    #[test]
    fn anyones_pull_request_into_the_default_branch_is_handed_on() {
        assert_eq!(
            event("opened", false, "main").unwrap().step,
            AfterDeployStep::Open
        );
        assert_eq!(
            event("closed", true, "main").unwrap().step,
            AfterDeployStep::Merged
        );
        assert_eq!(event("closed", false, "main"), None, "closed, not merged");
        assert_eq!(event("closed", true, "release"), None);
        assert_eq!(event("synchronize", false, "main"), None);
    }

    fn worse() -> Watch {
        let deployed_at = 1_796_180_645;
        let alert = ad::AlertSeen {
            title: "Checkout 5xx".into(),
            after: 3,
            ..Default::default()
        };
        Watch {
            repo: "fernway/shop".into(),
            pr: 41,
            stage: Stage::Watching,
            hours: 24,
            deployed: Some(ad::Deployed {
                at: deployed_at,
                env: "production".into(),
                url: String::new(),
            }),
            answer: Some(ad::answer(
                &Default::default(),
                deployed_at,
                deployed_at + 5_000,
                &ad::Looked {
                    alerts: vec![alert],
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    #[test]
    fn worse_can_be_acted_on_once() {
        let v = view_of(&worse(), vec![]);
        assert_eq!(v.verdict.as_deref(), Some("got_worse"));
        assert_eq!(v.stage, "watching");
        assert_eq!(v.fixed.as_ref().unwrap().is, "could_not_tell");
        assert!(v.can_ask && v.answer_due_at.is_some());
        let asked = sig::ActClaim {
            key: ad::key("fernway/shop", 41),
            op: "fix".into(),
            by: "@dana".into(),
            at: 1,
            href: "/runs".into(),
            what: "a fix run is working on it".into(),
        };
        let v = view_of(&worse(), vec![asked]);
        assert!(!v.can_ask);
        assert_eq!(v.asked[0].by, "@dana");
        let v = view_of(&Watch::default(), vec![]);
        assert!(!v.can_ask && v.verdict.is_none());
        assert_eq!(v.stage, "written");
    }
}
