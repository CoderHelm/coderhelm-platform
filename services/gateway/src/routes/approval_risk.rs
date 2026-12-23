//! Approval by risk (`common::approval_risk`): the rating of a pull request,
//! the page that shows it beside what people did, the setting per
//! repository, and the events that ask the worker for a new look.
//!
//! Only an admin changes the setting. An event only says that something
//! happened: the worker reads GitHub for what, and nothing in a payload's
//! words reaches the rating.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::approval_risk::{self as risk, Beside, Mode, People, Rating};
use common::pr_history::{self, History};
use common::pr_record::{self, PrRecord};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::warn;

use super::pr_care::{check, CareQuery};
use crate::models::{Claims, PrCareMessage, WorkerMessage};
use crate::AppState;

type DbErr = Box<dyn std::error::Error + Send + Sync>;

fn db(e: DbErr) -> StatusCode {
    warn!(error = %e, "Approval by risk: record not read or written");
    StatusCode::INTERNAL_SERVER_ERROR
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// How far back the page looks.
const PAGE_DAYS: i64 = 90;
/// Most pull requests the page lists, newest first.
const PAGE_ROWS: usize = 200;

// ── Events ─────────────────────────────────────────────────────────────────

/// Pure: whether an event can change a rating or what stands in its way,
/// and how long the look waits: a new commit or base at once, since an
/// approval may have to be taken back.
fn asks(event: &str, p: &Value) -> Option<i32> {
    let settle = risk::SETTLE_SECS as i32;
    let own = |v: &Value| pr_record::is_coderhelm(v["login"].as_str().unwrap_or(""));
    match (event, p["action"].as_str().unwrap_or("")) {
        ("pull_request", "synchronize") => Some(0),
        ("pull_request", "edited") if p["changes"]["base"].is_object() => Some(0),
        ("pull_request", "opened" | "reopened" | "ready_for_review" | "converted_to_draft") => {
            Some(settle)
        }
        ("pull_request_review", "submitted") if !own(&p["review"]["user"]) => Some(settle),
        ("pull_request_review", "dismissed") => Some(settle),
        // A whole suite, not each of its checks.
        ("check_suite", "completed") => Some(settle),
        _ => None,
    }
}

/// An event about pull request `number`: the worker looks at it again,
/// unless the repository is off or a look is on its way already.
pub async fn on_pr(state: &AppState, team: &str, event: &str, p: &Value, repo: &str, number: u64) {
    let (Some(delay), Some(installation_id)) = (asks(event, p), p["installation"]["id"].as_u64())
    else {
        return;
    };
    let table = &state.config.settings_table_name;
    match risk::mode(&state.dynamo, table, team, repo).await {
        Ok(Mode::Off) => return,
        Ok(_) => {}
        Err(e) => {
            warn!(repo, number, error = %e, "Risk rating: setting not read for an event");
            return;
        }
    }
    match risk::claim_look(&state.dynamo, table, team, repo, number, now()).await {
        Ok(true) => look(state, team, installation_id, repo, number, delay).await,
        // A new commit is never folded into a look that may have read the
        // one before it.
        Ok(false) if delay == 0 => {
            look(
                state,
                team,
                installation_id,
                repo,
                number,
                risk::SETTLE_SECS as i32,
            )
            .await
        }
        Ok(false) => {}
        Err(e) => warn!(repo, number, error = %e, "Risk rating: look not asked for"),
    }
}

async fn look(
    state: &AppState,
    team: &str,
    installation_id: u64,
    repo: &str,
    number: u64,
    delay: i32,
) {
    let msg = WorkerMessage::ApprovalRisk(PrCareMessage {
        team_id: team.to_string(),
        installation_id,
        repo: repo.to_string(),
        number,
    });
    let _ = super::github_webhook::send_to_queue_after(
        state,
        &state.config.feedback_queue_url,
        &msg,
        delay,
    )
    .await;
}

// ── One pull request ───────────────────────────────────────────────────────

/// A pull request's risk at its newest rated commit.
#[derive(Serialize, utoipa::ToSchema)]
pub struct RiskAnswer {
    /// `rated`, or `none` when CoderHelm hasn't rated it (its repository is
    /// off, or it was closed before this existed).
    #[schema(example = "rated")]
    pub state: String,
    /// `off`, `watch` or `approve`: what CoderHelm does with ratings on this
    /// repository.
    #[schema(example = "watch")]
    pub mode: String,
    /// The rating: the exact commit (`head_sha`), the risk (`low`, `medium`,
    /// `high`) with every reason, whether the policy would let it be approved
    /// without a person, and what stands in the way (`blocked_by`). `people`
    /// says what people decided, and `beside` how that compares.
    #[schema(value_type = Option<std::collections::HashMap<String, serde_json::Value>>, example = json!({
        "repo": "acme/web",
        "number": 318,
        "head_sha": "4f1c2ab90d5e6f7081920a3b4c5d6e7f80910a1b",
        "base": "main",
        "risk": "low",
        "reasons": [{ "about": "size", "level": "low", "text": "35 changed lines in 2 files" }],
        "would_approve": true,
        "blocked_by": [],
        "approved_by_coderhelm": false,
        "beside": "open"
    }))]
    pub rating: Option<Value>,
}

fn of_record(r: &PrRecord) -> People {
    People {
        merged: r.status == "merged",
        closed: r.status != "open" && !r.status.is_empty(),
        ..People::of_log(&r.review_log)
    }
}

fn of_history(h: &History) -> People {
    People {
        merged: h.merged,
        closed: true,
        reverted_by: h.reverted_by.as_ref().map(|(_, n, _)| *n),
        ..People::of_log(&h.review_log)
    }
}

/// A rating as the page and the API show it.
fn shown(r: &Rating, title: &str, author: &str, p: &People) -> (Value, Beside) {
    let beside = risk::beside(r, p);
    let mut v = r.json();
    v["title"] = json!(title);
    v["author"] = json!(author);
    v["people"] = json!(p);
    v["beside"] = json!(beside);
    (v, beside)
}

/// GET /api/prs/risk — one pull request's rating.
#[utoipa::path(
    get,
    path = "/api/prs/risk",
    tag = "Pull requests",
    operation_id = "getPullRequestRisk",
    summary = "Read a pull request's risk",
    description = "How risky a pull request is at its exact commit, why, and whether the \
        repository's policy would let it be approved without a person. Nothing written in the \
        pull request counts, and the policy is the base branch's. A new commit is rated afresh.",
    params(CareQuery),
    responses(
        (status = 200, description = "The rating, or `none`.", body = RiskAnswer),
        (status = 400, description = "The repository or number isn't one.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["view"])),
)]
pub async fn get_risk(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<CareQuery>,
) -> Result<Json<RiskAnswer>, StatusCode> {
    check(&q.repo, q.number)?;
    let table = &state.config.settings_table_name;
    let team = &claims.team_id;
    let mode = risk::mode(&state.dynamo, table, team, &q.repo)
        .await
        .map_err(db)?;
    let found = risk::load(&state.dynamo, table, team, &q.repo, q.number)
        .await
        .map_err(db)?
        .map(|(r, _)| r)
        .filter(|r| !r.head.is_empty());
    let Some(r) = found else {
        return Ok(Json(RiskAnswer {
            state: "none".into(),
            mode: mode.as_str().into(),
            rating: None,
        }));
    };
    let rec = pr_record::load(&state.dynamo, table, team, &r.repo, q.number)
        .await
        .map_err(db)?
        .map(|(r, _)| r);
    let (title, author, people) = match rec {
        Some(rec) => (rec.title.clone(), rec.author.clone(), of_record(&rec)),
        None => pr_history::load(&state.dynamo, table, team, &r.repo, q.number)
            .await
            .map_err(db)?
            .map(|h| (h.title.clone(), h.author.clone(), of_history(&h)))
            .unwrap_or_default(),
    };
    Ok(Json(RiskAnswer {
        state: "rated".into(),
        mode: mode.as_str().into(),
        rating: Some(shown(&r, &title, &author, &people).0),
    }))
}

// ── The page ───────────────────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct PageQuery {
    /// `owner/name`; every repository without it.
    pub repo: Option<String>,
}

/// What the rows add up to, for the lines above them.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
struct Counts {
    rated: usize,
    would_approve: usize,
    same: usize,
    people_disagreed: usize,
    open: usize,
    low: usize,
    medium: usize,
    high: usize,
}

impl Counts {
    fn add(&mut self, r: &Rating, b: Beside) {
        self.rated += 1;
        *match r.level {
            risk::Level::Low => &mut self.low,
            risk::Level::Medium => &mut self.medium,
            risk::Level::High => &mut self.high,
        } += 1;
        match b {
            Beside::LeftToPeople => return,
            Beside::Same => self.same += 1,
            Beside::PeopleDisagreed => self.people_disagreed += 1,
            Beside::Open => self.open += 1,
        }
        self.would_approve += 1;
    }
}

/// Everyone on the team reads the list; whether the page shows the person the
/// setting too. [`put_mode`] checks again.
fn may_change(claims: &Claims) -> bool {
    claims.require_role(3).is_ok()
}

/// GET /api/prs/risk/list — the ratings of the last [`PAGE_DAYS`] days beside
/// what people did, and each repository's setting.
pub async fn list(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<PageQuery>,
) -> Result<Json<Value>, StatusCode> {
    let table = &state.config.settings_table_name;
    let team = &claims.team_id;
    let prefix = match q.repo.as_deref().filter(|r| !r.is_empty()) {
        Some(repo) => {
            check(repo, 1)?;
            risk::repo_prefix(repo)
        }
        None => risk::SK_PREFIX.to_string(),
    };
    let since = now() - PAGE_DAYS * 86_400;
    let (rated, modes, records, history) = tokio::join!(
        risk::list_ratings(&state.dynamo, table, team, &prefix),
        risk::modes(&state.dynamo, table, team),
        pr_record::all(&state.dynamo, table, team),
        pr_history::all_since(&state.dynamo, table, team, since),
    );
    let mut rated = rated.map_err(db)?;
    let (records, history) = (records.map_err(db)?, history.map_err(db)?);
    let key = |repo: &str, n: u64| (repo.to_ascii_lowercase(), n);
    let records: HashMap<_, _> = records
        .iter()
        .map(|r| (key(&r.repo, r.number), r))
        .collect();
    let history: HashMap<_, _> = history
        .iter()
        .map(|h| (key(&h.repo, h.number), h))
        .collect();
    rated.retain(|r| r.rated_at >= since);
    rated.sort_by_key(|r| std::cmp::Reverse(r.rated_at));
    let mut counts = Counts::default();
    let mut rows = Vec::new();
    for r in &rated {
        let k = key(&r.repo, r.number);
        // The history knows about a later revert; an open one has none yet.
        let (title, author, people) = match (history.get(&k), records.get(&k)) {
            (Some(h), _) => (h.title.as_str(), h.author.as_str(), of_history(h)),
            (None, Some(p)) => (p.title.as_str(), p.author.as_str(), of_record(p)),
            (None, None) => ("", "", People::default()),
        };
        let (v, b) = shown(r, title, author, &people);
        counts.add(r, b);
        if rows.len() < PAGE_ROWS {
            rows.push(v);
        }
    }
    Ok(Json(json!({
        "days": PAGE_DAYS,
        "counts": counts,
        "pull_requests": rows,
        "modes": modes.map_err(db)?,
        "default_mode": Mode::default(),
        "policy_path": risk::POLICY_PATH,
        "default_policy": risk::Policy::default(),
        "may_change": may_change(&claims),
    })))
}

#[derive(Deserialize)]
pub struct ModeBody {
    pub repo: String,
    pub mode: String,
}

/// PUT /api/prs/risk/mode — off, watch or approve on a repository (admins).
pub async fn put_mode(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<ModeBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    check(&body.repo, 1)?;
    let mode = Mode::parse(&body.mode).ok_or(StatusCode::BAD_REQUEST)?;
    let table = &state.config.settings_table_name;
    let team = &claims.team_id;
    // Written first: approving is never turned on without a line that says
    // who did.
    super::roles::record(
        &state,
        &claims,
        super::roles::AuditEntry {
            action: "risk_approval",
            role_id: "",
            role_name: "",
            detail: format!("Set approval by risk on {} to {}", body.repo, mode.as_str()),
        },
    )
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    risk::save_mode(
        &state.dynamo,
        table,
        team,
        &body.repo,
        mode,
        &claims.email,
        &chrono::Utc::now().to_rfc3339(),
    )
    .await
    .map_err(db)?;
    // Approvals that stand are taken back when it is no longer on; open
    // pull requests rated so far are looked at under the new setting.
    let installation_id = super::api::get_team_installation_id(&state, team).await?;
    let rated = risk::list_ratings(&state.dynamo, table, team, &risk::repo_prefix(&body.repo))
        .await
        .map_err(db)?;
    let recent = now() - PAGE_DAYS * 86_400;
    let mut delay = 0;
    for r in rated.iter().filter(|r| match mode {
        Mode::Approve => r.rated_at >= recent && r.level == risk::Level::Low,
        _ => r.approval.as_ref().is_some_and(risk::Approval::stands),
    }) {
        look(&state, team, installation_id, &r.repo, r.number, delay).await;
        delay = (delay + 1).min(600);
    }
    Ok(Json(json!({ "repo": body.repo, "mode": mode })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_commit_or_base_is_looked_at_at_once_and_words_never_are() {
        let ev = |action: &str| json!({ "action": action });
        assert_eq!(asks("pull_request", &ev("synchronize")), Some(0));
        let base =
            json!({ "action": "edited", "changes": { "base": { "ref": { "from": "main" } } } });
        assert_eq!(asks("pull_request", &base), Some(0));
        // A new title, description, label or comment is no reason to look.
        let title = json!({ "action": "edited", "changes": { "title": { "from": "a" } } });
        assert_eq!(asks("pull_request", &title), None);
        for (event, action) in [
            ("pull_request", "labeled"),
            ("issue_comment", "created"),
            ("pull_request_review_comment", "created"),
            ("check_run", "completed"),
        ] {
            assert_eq!(asks(event, &ev(action)), None, "{event} {action}");
        }
        assert!(asks("check_suite", &ev("completed")).is_some());
        let review =
            |who: &str| json!({ "action": "submitted", "review": { "user": { "login": who } } });
        assert!(asks("pull_request_review", &review("dana")).is_some());
        // Its own approval doesn't ask for another look.
        assert_eq!(asks("pull_request_review", &review("coderhelm[bot]")), None);
    }

    #[test]
    fn the_counts_add_up() {
        let low = Rating {
            head: "a".into(),
            level: risk::Level::Low,
            ..Default::default()
        };
        let high = Rating {
            head: "a".into(),
            blocked_by: vec!["Its risk is high.".into()],
            ..Default::default()
        };
        let mut c = Counts::default();
        c.add(&low, Beside::Same);
        c.add(&low, Beside::PeopleDisagreed);
        c.add(&low, Beside::Open);
        c.add(&high, Beside::LeftToPeople);
        assert_eq!((c.rated, c.would_approve, c.low, c.high), (4, 3, 3, 1));
        assert_eq!(c.would_approve, c.same + c.people_disagreed + c.open);
    }
}
