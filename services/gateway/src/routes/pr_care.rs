//! Keeping a pull request ready to merge (`common::pr_care`): who may start
//! and stop it, from the dashboard, the API, the MCP tools and a comment on
//! the pull request (one path, [`start`] and [`stop`]); the two settings;
//! and the webhooks that ask the worker for its next look.
//!
//! Whoever asks, GitHub says whether they may: only someone with write access
//! to the repository. A webhook only ever says
//! that something happened. The worker reads what.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::pr_care::{self as care, Care, Command, Refusal, State as CareState};
use common::run_ending::EndWrite;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};

use super::merge_control::{gh_get, gh_post, valid_login};
use crate::models::{Claims, PrCareMessage, WorkerMessage};
use crate::AppState;

type DbErr = Box<dyn std::error::Error + Send + Sync>;

fn attr_s(v: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(v.to_string())
}

fn db(e: DbErr) -> StatusCode {
    warn!(error = %e, "Pull request care: record not read or written");
    StatusCode::INTERNAL_SERVER_ERROR
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Who asks, as this server knows them.
pub(crate) struct Asker {
    /// Their GitHub login; GitHub answers for its access.
    pub login: String,
    /// The team member it belongs to ("" for a login no member is linked
    /// to, and for an API key): whose machine the work runs on.
    pub member_id: String,
    /// `dashboard`, `api`, `mcp`, `comment` or `setting`.
    pub via: &'static str,
}

/// What came of asking.
pub(crate) enum Asked {
    Done(Box<Care>),
    Refused(Refusal),
}

/// The pull request and what the asker may do there, read from GitHub now.
struct Ground {
    pr: Value,
    can_write: bool,
    protected: bool,
}

async fn ground(
    state: &AppState,
    installation_id: u64,
    repo: &str,
    number: u64,
    login: &str,
) -> Result<Ground, Refusal> {
    let token = crate::auth::github_app::get_installation_token(state, installation_id)
        .await
        .map_err(|e| {
            warn!(repo, number, error = %e, "Pull request care: no installation token");
            Refusal::Unread
        })?;
    let api = format!("https://api.github.com/repos/{repo}");
    let read = |url: String| {
        let token = token.clone();
        async move {
            match gh_get(state, &token, &url).await {
                Ok((c, v)) if c < 300 => Ok(Some(v)),
                Ok((404, _)) => Ok(None),
                Ok((code, _)) => {
                    warn!(
                        repo,
                        number, code, "Pull request care: GitHub refused a read"
                    );
                    Err(Refusal::Unread)
                }
                Err(e) => {
                    warn!(repo, number, error = %e, "Pull request care: GitHub read failed");
                    Err(Refusal::Unread)
                }
            }
        }
    };
    let pr = read(format!("{api}/pulls/{number}"))
        .await?
        .ok_or(Refusal::NotFound)?;
    let head = pr["head"]["ref"].as_str().unwrap_or("");
    let protected = match read(format!(
        "{api}/branches/{}",
        urlencoding::encode(head).into_owned()
    ))
    .await?
    {
        Some(b) => b["protected"].as_bool().unwrap_or(false),
        // A fork's branch isn't here; `eligible` says so.
        None => false,
    };
    let can_write = read(format!("{api}/collaborators/{login}/permission"))
        .await?
        .is_some_and(|p| common::merge_gate::has_write_access(&p));
    Ok(Ground {
        pr,
        can_write,
        protected,
    })
}

/// Whether CoderHelm works on the repository for this team.
async fn repo_on(state: &AppState, team: &str, repo: &str) -> Result<bool, StatusCode> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.repos_table_name)
        .key("pk", attr_s(team))
        .key("sk", attr_s(&format!("REPO#{repo}")))
        .send()
        .await
        .map_err(|e| db(e.into()))?
        .item;
    Ok(item.is_some_and(|i| i.get("enabled").and_then(|v| v.as_bool().ok()) != Some(&false)))
}

/// Counts one start of `login` this hour; false once they asked for too
/// many. A failed count refuses: starting work must not be free of it.
async fn under_rate(state: &AppState, team: &str, login: &str) -> bool {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let hour = now() / 3600;
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team))
        .key(
            "sk",
            attr_s(&format!(
                "PRCARE_RATE#{}#{hour}",
                login.to_ascii_lowercase()
            )),
        )
        .update_expression("ADD n :one SET #ttl = :ttl")
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_values(":one", A::N("1".into()))
        .expression_attribute_values(":ttl", A::N(((hour + 2) * 3600).to_string()))
        .return_values(aws_sdk_dynamodb::types::ReturnValue::UpdatedNew)
        .send()
        .await;
    match r {
        Ok(o) => o
            .attributes()
            .and_then(|a| a.get("n"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u32>().ok())
            .is_some_and(|n| n <= care::MAX_STARTS_PER_HOUR),
        Err(e) => {
            warn!(error = %e, "Pull request care: start not counted");
            false
        }
    }
}

/// Starts keeping a pull request ready, or takes the `answer` to what it was
/// handed over with and goes on from there. Asked again while it is on, it is
/// the same care: nothing starts twice.
pub(crate) async fn start(
    state: &AppState,
    team: &str,
    installation_id: u64,
    repo: &str,
    number: u64,
    asker: &Asker,
    answer: Option<&str>,
) -> Result<Asked, StatusCode> {
    if !valid_login(&asker.login) {
        return Ok(Asked::Refused(Refusal::NotAllowed));
    }
    match ground(state, installation_id, repo, number, &asker.login).await {
        Ok(g) => start_on(state, team, installation_id, number, asker, answer, &g).await,
        Err(r) => Ok(Asked::Refused(r)),
    }
}

/// The start itself, on what GitHub answered.
async fn start_on(
    state: &AppState,
    team: &str,
    installation_id: u64,
    number: u64,
    asker: &Asker,
    answer: Option<&str>,
    g: &Ground,
) -> Result<Asked, StatusCode> {
    let facts = match care::eligible(&g.pr, g.protected, None) {
        Ok(f) => f,
        Err(r) => return Ok(Asked::Refused(r)),
    };
    if !care::may_ask(&asker.login, g.can_write) {
        return Ok(Asked::Refused(Refusal::NotAllowed));
    }
    let table = &state.config.settings_table_name;
    if !repo_on(state, team, &facts.repo).await? {
        return Ok(Asked::Refused(Refusal::NotConnected));
    }
    if !care::repo_allowed(&state.dynamo, table, team, &facts.repo)
        .await
        .map_err(db)?
    {
        return Ok(Asked::Refused(Refusal::RepoOff));
    }
    let was = care::load(&state.dynamo, table, team, &facts.repo, number)
        .await
        .map_err(db)?
        .map(|(c, _)| c);
    if answer.is_some()
        && !was
            .as_ref()
            .is_some_and(|c| c.state == CareState::HandedOver)
    {
        return Ok(Asked::Refused(Refusal::NoQuestion));
    }
    if let Some(c) = was.filter(Care::is_on) {
        return Ok(Asked::Done(Box::new(c)));
    }
    if let Some(why) = super::github_webhook::check_run_budget(state, team).await {
        return Ok(Asked::Refused(Refusal::OverLimit(why)));
    }
    if !under_rate(state, team, &asker.login).await {
        return Ok(Asked::Refused(Refusal::TooMany));
    }
    let at = now();
    let mut began = false;
    let c = care::update(
        &state.dynamo,
        table,
        team,
        &facts.repo,
        number,
        at,
        |c, exists| {
            if let Some(said) = answer {
                began = exists && c.take_answer(&asker.login, said);
                return began;
            }
            let next = care::started(
                c,
                exists,
                &facts,
                installation_id,
                &asker.login,
                asker.via,
                &asker.member_id,
                at,
            );
            began = next.is_some();
            if let Some(n) = next {
                *c = n;
            }
            began
        },
    )
    .await
    .map_err(db)?
    .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
    if answer.is_some() && !began {
        // Someone else answered or stopped it meanwhile.
        return Ok(Asked::Refused(Refusal::NoQuestion));
    }
    if began {
        audit(
            state,
            team,
            asker,
            format!(
                "{} {}#{number} ({})",
                if answer.is_some() {
                    "Answered CoderHelm's question on"
                } else {
                    "Asked CoderHelm to keep ready to merge"
                },
                facts.repo,
                asker.via
            ),
        )
        .await;
        look(state, team, &c, 0).await;
        info!(team_id = team, repo = %facts.repo, number, via = asker.via, "Keeping a pull request ready");
    }
    Ok(Asked::Done(Box::new(c)))
}

/// Stops it, from this moment: the record holds every push that comes
/// after, and the run that works on it is cancelled.
pub(crate) async fn stop(
    state: &AppState,
    team: &str,
    installation_id: u64,
    repo: &str,
    number: u64,
    asker: &Asker,
) -> Result<Asked, StatusCode> {
    let table = &state.config.settings_table_name;
    let Some((was, _)) = care::load(&state.dynamo, table, team, repo, number)
        .await
        .map_err(db)?
    else {
        return Ok(Asked::Refused(Refusal::NotOn));
    };
    if !matches!(was.state, CareState::On | CareState::HandedOver) {
        return Ok(Asked::Done(Box::new(was)));
    }
    // Whoever asked for it, and the author, may always stop it.
    if !care::may_stop(&asker.login, &was.started_by, &was.author, false) {
        if !valid_login(&asker.login) {
            return Ok(Asked::Refused(Refusal::NotAllowed));
        }
        let g = match ground(state, installation_id, &was.repo, number, &asker.login).await {
            Ok(g) => g,
            Err(r) => return Ok(Asked::Refused(r)),
        };
        if !g.can_write {
            return Ok(Asked::Refused(Refusal::NotAllowed));
        }
    }
    let c = care::update(
        &state.dynamo,
        table,
        team,
        &was.repo,
        number,
        now(),
        |c, exists| {
            let on = exists && matches!(c.state, CareState::On | CareState::HandedOver);
            if on {
                c.state = CareState::Stopped;
                c.needs.clear();
            }
            on
        },
    )
    .await
    .map_err(db)?
    .unwrap_or(was);
    cancel_run(state, team, &c.run_id, &asker.login).await;
    audit(
        state,
        team,
        asker,
        format!("Stopped CoderHelm on {}#{number} ({})", c.repo, asker.via),
    )
    .await;
    look(state, team, &c, 0).await;
    info!(team_id = team, repo = %c.repo, number, via = asker.via, "Stopped keeping a pull request ready");
    Ok(Asked::Done(Box::new(c)))
}

/// Ends the run that works on the pull request, so its agents stop now
/// instead of at their next push.
async fn cancel_run(state: &AppState, team: &str, run_id: &str, who: &str) {
    if run_id.is_empty() {
        return;
    }
    let end = common::run_ending::RunEnd::Stopped(common::run_ending::Stopped {
        reason: common::run_ending::Stop::CancelledBy {
            who: who.to_string(),
        },
        tried: Default::default(),
    });
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, cancelled_by = :cb, cancel_reason = :cr",
        )
        .expression_attribute_names("#s", "status")
        .condition_expression("attribute_exists(kept_pr) AND #s IN (:running, :waiting)")
        .run_status(":s", &common::run_ending::gate(run_id, &end))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":cb", attr_s(who))
        .expression_attribute_values(":cr", attr_s("cancelled_by_user"))
        .expression_attribute_values(":running", attr_s(common::run_status::RUNNING))
        .expression_attribute_values(":waiting", attr_s(common::run_status::AWAITING_CI))
        .send()
        .await;
    match r {
        Ok(_) => {
            common::run_cancel::after_cancel(
                &state.dynamo,
                &state.config.runs_table_name,
                team,
                run_id,
                chrono::Utc::now().timestamp(),
            )
            .await
        }
        Err(e) => {
            if !common::run_fail::is_condition_failed(&e) {
                warn!(run_id, error = %e, "Could not cancel a kept pull request's run; its pushes are held");
            }
        }
    }
}

/// Asks the worker to look at it.
async fn look(state: &AppState, team: &str, c: &Care, delay: i32) {
    let msg = WorkerMessage::PrCare(PrCareMessage {
        team_id: team.to_string(),
        installation_id: c.installation_id,
        repo: c.repo.clone(),
        number: c.number,
    });
    // One that never lands is made up for by the worker's sweep.
    let _ = super::github_webhook::send_to_queue_after(
        state,
        &state.config.feedback_queue_url,
        &msg,
        delay,
    )
    .await;
}

async fn audit(state: &AppState, team: &str, asker: &Asker, detail: String) {
    let who = if asker.member_id.is_empty() {
        format!("GITHUB#{}", asker.login)
    } else {
        asker.member_id.clone()
    };
    let mut actor = super::require_sso::system_actor(team, &who, &asker.login);
    actor.github_login = Some(asker.login.clone());
    let _ = super::roles::record(
        state,
        &actor,
        super::roles::AuditEntry {
            action: "keep_ready",
            role_id: "",
            role_name: "",
            detail,
        },
    )
    .await;
}

// ── A comment on the pull request ──────────────────────────────────────────

/// `@coderhelm keep this ready` and `@coderhelm stop` in a pull request's
/// conversation. `None`: not one of them, or a "stop" where nothing is on,
/// which goes on as any other comment does.
pub(crate) async fn on_comment(
    state: &AppState,
    team: &str,
    installation_id: u64,
    payload: &Value,
    said: &str,
) -> Option<Result<StatusCode, StatusCode>> {
    let command = care::parse_command(said)?;
    let repo = payload["repository"]["full_name"].as_str()?;
    let number = payload["issue"]["number"].as_u64()?;
    let user = &payload["comment"]["user"];
    let login = user["login"].as_str()?.to_string();
    if command == Command::Stop {
        let on = care::load(
            &state.dynamo,
            &state.config.settings_table_name,
            team,
            repo,
            number,
        )
        .await
        .ok()
        .flatten()
        .is_some_and(|(c, _)| matches!(c.state, CareState::On | CareState::HandedOver));
        if !on {
            return None;
        }
    }
    let asker = Asker {
        member_id: member_of(state, team, user["id"].as_u64().unwrap_or(0)).await,
        login,
        via: "comment",
    };
    let done = match command {
        Command::Start => start(state, team, installation_id, repo, number, &asker, None).await,
        Command::Stop => stop(state, team, installation_id, repo, number, &asker).await,
    };
    let token = match crate::auth::github_app::get_installation_token(state, installation_id).await
    {
        Ok(t) => t,
        Err(_) => return Some(done.map(|_| StatusCode::OK)),
    };
    let api = format!("https://api.github.com/repos/{repo}");
    match done {
        // The status comment says the rest.
        Ok(Asked::Done(_)) => {
            let id = payload["comment"]["id"].as_u64().unwrap_or(0);
            gh_post(
                state,
                &token,
                &format!("{api}/issues/comments/{id}/reactions"),
                &json!({ "content": "+1" }),
            )
            .await;
        }
        Ok(Asked::Refused(why)) => {
            let (owner, name) = repo.split_once('/').unwrap_or_default();
            let facts = common::reply_compose::Facts::default()
                .github_pr(repo, number, "", "open")
                .gate(why.say());
            let say = common::conversation::Say::reply_all("keep-ready", why.say());
            if let Err(e) = Box::pin(super::conversation::reply_github(
                state, team, &token, owner, name, number, say, &facts,
            ))
            .await
            {
                warn!(repo, number, error = %e, "Pull request care: reply failed");
            }
        }
        Err(e) => return Some(Err(e)),
    }
    Some(Ok(StatusCode::OK))
}

/// `@coderhelm <words>` where CoderHelm handed the pull request over with a
/// question: the words are its answer, when who wrote them may push. `None`
/// when nothing waits for one, or it isn't theirs to answer.
pub(crate) async fn on_answer(
    state: &AppState,
    team: &str,
    installation_id: u64,
    payload: &Value,
    said: &str,
) -> bool {
    let (Some(repo), Some(number)) = (
        payload["repository"]["full_name"].as_str(),
        payload["issue"]["number"].as_u64(),
    ) else {
        return false;
    };
    let user = &payload["comment"]["user"];
    let asker = Asker {
        member_id: member_of(state, team, user["id"].as_u64().unwrap_or(0)).await,
        login: user["login"].as_str().unwrap_or("").to_string(),
        via: "comment",
    };
    matches!(
        start(
            state,
            team,
            installation_id,
            repo,
            number,
            &asker,
            Some(said)
        )
        .await,
        Ok(Asked::Done(_))
    )
}

/// Whether CoderHelm is on this pull request, so what is said to it there
/// goes to that work.
pub(crate) async fn takes(state: &AppState, team: &str, payload: &Value, number: &Value) -> bool {
    let (Some(repo), Some(number)) = (payload["repository"]["full_name"].as_str(), number.as_u64())
    else {
        return false;
    };
    care::load(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        repo,
        number,
    )
    .await
    .ok()
    .flatten()
    .is_some_and(|(c, _)| c.is_on())
}

/// The member of `team` a GitHub account is linked to ("" when none).
async fn member_of(state: &AppState, team: &str, github_id: u64) -> String {
    if github_id == 0 {
        return String::new();
    }
    state
        .dynamo
        .query()
        .table_name(&state.config.users_table_name)
        .index_name("gsi1")
        .key_condition_expression("gsi1pk = :g AND gsi1sk = :t")
        .expression_attribute_values(":g", attr_s(&format!("GHUSER#{github_id}")))
        .expression_attribute_values(":t", attr_s(team))
        .limit(1)
        .send()
        .await
        .ok()
        .and_then(|o| o.items().first().cloned())
        .and_then(|i| i.get("sk").and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default()
}

// ── Webhooks ───────────────────────────────────────────────────────────────

/// What an event is about, for the pull requests CoderHelm keeps.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct About {
    /// The pull request the event names (0: none).
    number: u64,
    /// The commit, and the branch, it is about.
    sha: String,
    branch: String,
}

/// Pure: what an event is about. `None`: nothing a look would read
/// differently after, such as a check that only started or CoderHelm's own
/// comment.
fn about(event: &str, p: &Value) -> Option<About> {
    let s = |v: &Value| v.as_str().unwrap_or("").to_string();
    let own = |u: &Value| {
        u["login"]
            .as_str()
            .unwrap_or("")
            .to_lowercase()
            .contains("coderhelm")
    };
    let on = |number: &Value| {
        number.as_u64().map(|number| About {
            number,
            ..Default::default()
        })
    };
    match event {
        "pull_request" | "pull_request_review_thread" => on(&p["pull_request"]["number"]),
        "pull_request_review" if !own(&p["review"]["user"]) || s(&p["action"]) == "submitted" => {
            on(&p["pull_request"]["number"])
        }
        "pull_request_review_comment" if !own(&p["comment"]["user"]) => {
            on(&p["pull_request"]["number"])
        }
        "issue_comment"
            if p["issue"]["pull_request"].is_object() && !own(&p["comment"]["user"]) =>
        {
            on(&p["issue"]["number"])
        }
        "check_suite" | "workflow_run" if p["action"].as_str() == Some("completed") => {
            Some(About {
                number: 0,
                sha: s(&p[event]["head_sha"]),
                branch: s(&p[event]["head_branch"]),
            })
        }
        "status" if p["state"].as_str() != Some("pending") => Some(About {
            number: 0,
            sha: s(&p["sha"]),
            branch: String::new(),
        }),
        "push" => Some(About {
            number: 0,
            sha: String::new(),
            branch: s(&p["ref"])
                .strip_prefix("refs/heads/")
                .unwrap_or("")
                .to_string(),
        })
        .filter(|a| !a.branch.is_empty()),
        _ => None,
    }
}

/// Pure: whether a kept pull request is one the event is about: named, at
/// the same commit, or on a branch it comes from or goes into.
fn concerns(a: &About, c: &Care) -> bool {
    if a.number != 0 {
        return a.number == c.number;
    }
    (!a.sha.is_empty() && a.sha == c.head)
        || (!a.branch.is_empty() && (a.branch == c.branch || a.branch == c.base))
}

/// Pure: whether a pull request's event starts the care for an author who
/// turned it on for all of theirs.
fn begins(event: &str, p: &Value) -> bool {
    event == "pull_request"
        && matches!(
            p["action"].as_str(),
            Some("opened" | "reopened" | "ready_for_review" | "synchronize")
        )
        && p["pull_request"]["draft"].as_bool() != Some(true)
        && p["pull_request"]["user"]["type"].as_str() != Some("Bot")
        && p["pull_request"]["head"]["repo"]["full_name"] == p["repository"]["full_name"]
}

/// Every event of the repository: the kept pull requests it is about are
/// looked at again, and one of an author who asked for all of theirs starts.
pub async fn on_webhook(
    state: &AppState,
    team: &str,
    installation_id: u64,
    event: &str,
    p: &Value,
) {
    let Some(a) = about(event, p) else {
        return;
    };
    let Some(repo) = p["repository"]["full_name"].as_str() else {
        return;
    };
    let table = &state.config.settings_table_name;
    let kept = if a.number != 0 {
        care::load(&state.dynamo, table, team, repo, a.number)
            .await
            .map(|c| c.map(|(c, _)| c).into_iter().collect())
    } else {
        care::list(&state.dynamo, table, team, &care::repo_prefix(repo)).await
    };
    let kept: Vec<Care> = match kept {
        Ok(k) => k,
        Err(e) => {
            warn!(team_id = team, repo, error = %e, "Pull request care: records not read for an event");
            return;
        }
    };
    for c in kept
        .iter()
        .filter(|c| matches!(c.state, CareState::On | CareState::HandedOver))
        .filter(|c| concerns(&a, c))
    {
        if care::claim_look(&state.dynamo, table, team, c, now()).await {
            look(state, team, c, care::SETTLE_SECS as i32).await;
        }
    }
    // One its author stopped stays stopped.
    let fresh = kept.iter().all(|c| c.state == CareState::Finished);
    if !fresh || !begins(event, p) {
        return;
    }
    let user = &p["pull_request"]["user"];
    let login = user["login"].as_str().unwrap_or("");
    if !care::mine_on(&state.dynamo, table, team, login)
        .await
        .unwrap_or(false)
    {
        return;
    }
    // Their setting counts while they are on the team.
    let member_id = member_of(state, team, user["id"].as_u64().unwrap_or(0)).await;
    if member_id.is_empty() {
        return;
    }
    let asker = Asker {
        login: login.to_string(),
        member_id,
        via: "setting",
    };
    match start(state, team, installation_id, repo, a.number, &asker, None).await {
        Ok(Asked::Done(_)) => {}
        Ok(Asked::Refused(why)) => {
            info!(
                repo,
                number = a.number,
                why = why.code(),
                "A person's own setting didn't start a pull request"
            )
        }
        Err(e) => {
            warn!(repo, number = a.number, status = %e, "A person's own setting could not start")
        }
    }
}

// ── The routes ─────────────────────────────────────────────────────────────

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct CareQuery {
    /// `owner/name`.
    #[param(example = "acme/web")]
    pub repo: String,
    /// The pull request's number.
    #[param(example = 318)]
    pub number: u64,
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct CareRequest {
    /// `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: String,
    /// The pull request's number.
    #[schema(example = 318)]
    pub number: u64,
    /// `true` to keep it ready to merge, `false` to stop.
    #[schema(example = true)]
    pub keep: bool,
    /// With `keep: true` on one that is `handed_over`: the answer to what it
    /// needs, in plain words. CoderHelm goes on with it. At most 4000
    /// characters.
    #[schema(example = json!(null))]
    #[serde(default)]
    pub answer: Option<String>,
}

/// What CoderHelm does on a pull request it keeps ready to merge.
#[derive(Serialize, utoipa::ToSchema)]
pub struct CareAnswer {
    /// `off` (nobody asked), `on`, `stopped`, `handed_over` (it needs an
    /// answer), `finished` (merged or closed), or `refused`.
    #[schema(example = "on")]
    pub state: String,
    /// The same in a sentence, with why when it was refused.
    #[schema(example = "Fixing the failing checks")]
    pub message: String,
    /// Why it was refused: `not_allowed`, `repository_off`,
    /// `not_connected`, `finished`, `fork`, `shared_branch`, `archived`,
    /// `already_kept`, `token_limit`, `too_many`, `not_found`, `not_on`,
    /// `no_question`, `unread` or `no_github_login`.
    #[schema(example = json!(null))]
    pub reason: Option<String>,
    /// The care in full: the run that works on it, the checks red because of
    /// the pull request (`red`) and on the base branch too (`red_on_base`),
    /// what it needs from a person (`needs`), what it tried, and why a fix
    /// that is written isn't pushed yet (`unpushed`).
    #[schema(value_type = Option<std::collections::HashMap<String, serde_json::Value>>, example = json!({
        "state": "on",
        "status": "Fixing the failing checks",
        "run_id": "01JF8Z3K",
        "red": ["unit tests"],
        "red_on_base": ["link check"],
        "open_comments": 1,
        "needs": null,
        "tried": [],
        "unpushed": null
    }))]
    pub care: Option<Value>,
}

impl CareAnswer {
    fn of(c: &Care) -> Self {
        let care = care::json(c);
        CareAnswer {
            state: care["state"].as_str().unwrap_or("on").to_string(),
            message: care["status"].as_str().unwrap_or("").to_string(),
            reason: None,
            care: Some(care),
        }
    }

    fn off() -> Self {
        CareAnswer {
            state: "off".into(),
            message: "CoderHelm isn't working on this pull request.".into(),
            reason: None,
            care: None,
        }
    }

    fn refused(code: &str, message: String) -> Self {
        CareAnswer {
            state: "refused".into(),
            message,
            reason: Some(code.into()),
            care: None,
        }
    }
}

pub(crate) fn check(repo: &str, number: u64) -> Result<(), StatusCode> {
    super::reviewer::validate_repo(repo)?;
    let ok = repo
        .split_once('/')
        .is_some_and(|(o, n)| valid_login(o) && !n.is_empty() && !n.contains('/'));
    if ok && number != 0 {
        Ok(())
    } else {
        Err(StatusCode::BAD_REQUEST)
    }
}

/// GET /api/prs/care — what CoderHelm does on one pull request.
#[utoipa::path(
    get,
    path = "/api/prs/care",
    tag = "Pull requests",
    operation_id = "getPullRequestCare",
    summary = "Read a kept pull request",
    description = "Says whether CoderHelm keeps a pull request ready to merge and what it is \
        doing there: the checks red because of the pull request, the ones red on the base branch \
        too, and what it needs from a person.",
    params(CareQuery),
    responses(
        (status = 200, description = "Where it stands.", body = CareAnswer),
        (status = 400, description = "The repository or number isn't one.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["view"])),
)]
pub async fn get_care(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<CareQuery>,
) -> Result<Json<CareAnswer>, StatusCode> {
    check(&q.repo, q.number)?;
    let found = care::load(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &q.repo,
        q.number,
    )
    .await
    .map_err(db)?;
    Ok(Json(match found {
        Some((c, _)) => CareAnswer::of(&c),
        None => CareAnswer::off(),
    }))
}

/// POST /api/prs/care — start or stop.
#[utoipa::path(
    post,
    path = "/api/prs/care",
    tag = "Pull requests",
    operation_id = "keepPullRequestReady",
    summary = "Keep a pull request ready to merge",
    description = "Asks CoderHelm to work on any pull request until it is ready to merge: checks \
        green, review comments answered, conflicts with the base branch resolved. It only adds \
        commits, never makes a check ask less, and never merges. `keep: false` stops it at once. \
        The person asking (for an API key, the admin who made it) must have write access to \
        the repository. Asking again while it is on changes \
        nothing. On one that is `handed_over`, `answer` gives what it needs and it goes on. A refusal answers `200` with `state: refused` and why.",
    request_body = CareRequest,
    responses(
        (status = 200, description = "Started, stopped, or refused with the reason.", body = CareAnswer),
        (status = 400, description = "The repository or number isn't one, or the answer is empty or too long.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["runs"])),
)]
pub async fn set_care(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<CareRequest>,
) -> Result<Json<CareAnswer>, StatusCode> {
    claims.require_role(1)?; // member+
    check(&body.repo, body.number)?;
    let answer = body.answer.as_deref().map(str::trim);
    if answer
        .is_some_and(|a| !body.keep || a.is_empty() || a.chars().count() > care::MAX_ANSWER_CHARS)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let Some(login) = claims.github_login.clone().filter(|l| !l.is_empty()) else {
        return Ok(Json(CareAnswer::refused(
            "no_github_login",
            "Link your GitHub account on the For you page first, so GitHub can say what you may do on this pull request.".into(),
        )));
    };
    let key = claims.api_key.is_some();
    let asker = Asker {
        login,
        member_id: if key {
            String::new()
        } else {
            claims.sub.clone()
        },
        via: if key { "api" } else { "dashboard" },
    };
    let installation = super::api::get_team_installation_id(&state, &claims.team_id).await?;
    let (repo, number) = (&body.repo, body.number);
    let done = if body.keep {
        start(
            &state,
            &claims.team_id,
            installation,
            repo,
            number,
            &asker,
            answer,
        )
        .await?
    } else {
        stop(&state, &claims.team_id, installation, repo, number, &asker).await?
    };
    Ok(Json(match done {
        Asked::Done(c) => CareAnswer::of(&c),
        Asked::Refused(r) => CareAnswer::refused(r.code(), r.say()),
    }))
}

/// GET /api/prs/care/settings — the caller's own switch, and the
/// repositories an admin turned it off for.
pub async fn get_settings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let table = &state.config.settings_table_name;
    let login = claims.github_login.clone().unwrap_or_default();
    let mine = care::mine_on(&state.dynamo, table, &claims.team_id, &login)
        .await
        .map_err(db)?;
    let off = care::repos_off(&state.dynamo, table, &claims.team_id)
        .await
        .map_err(db)?;
    Ok(Json(json!({
        "mine": mine,
        "github_login": (!login.is_empty()).then_some(login),
        "repos_off": off,
    })))
}

#[derive(Deserialize)]
pub struct MineBody {
    pub on: bool,
}

/// PUT /api/prs/care/mine — keep every pull request of mine ready.
pub async fn put_mine(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<MineBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let status = |s: StatusCode| (s, Json(json!({})));
    claims.require_role(1).map_err(status)?;
    // The setting is a person's, never a key's.
    let login = claims
        .github_login
        .clone()
        .filter(|l| !l.is_empty() && claims.api_key.is_none())
        .ok_or((
            StatusCode::CONFLICT,
            Json(json!({ "error": "Link your GitHub account on the For you page first." })),
        ))?;
    let sk = care::mine_sk(&login);
    save(&state, &claims, &sk, "on", body.on)
        .await
        .map_err(status)?;
    note(
        &state,
        &claims,
        format!(
            "Turned keeping all their pull requests ready {}",
            if body.on { "on" } else { "off" }
        ),
    )
    .await;
    Ok(Json(json!({ "mine": body.on })))
}

#[derive(Deserialize)]
pub struct RepoBody {
    pub repo: String,
    pub allowed: bool,
}

/// PUT /api/prs/care/repo — allow or forbid it on a repository (admins).
pub async fn put_repo(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<RepoBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    check(&body.repo, 1)?;
    save(
        &state,
        &claims,
        &care::repo_sk(&body.repo),
        "allowed",
        body.allowed,
    )
    .await?;
    note(
        &state,
        &claims,
        format!(
            "{} keeping pull requests ready on {}",
            if body.allowed { "Allowed" } else { "Forbade" },
            body.repo
        ),
    )
    .await;
    // Turned off: the ones going on there stop now.
    if !body.allowed {
        let table = &state.config.settings_table_name;
        let team = &claims.team_id;
        let prefix = care::repo_prefix(&body.repo);
        for c in care::list(&state.dynamo, table, team, &prefix)
            .await
            .map_err(db)?
            .iter()
            .filter(|c| c.is_on())
        {
            care::update(
                &state.dynamo,
                table,
                team,
                &c.repo,
                c.number,
                now(),
                |r, exists| {
                    let on = exists && r.is_on();
                    if on {
                        r.state = CareState::Stopped;
                        r.needs = Refusal::RepoOff.say();
                    }
                    on
                },
            )
            .await
            .map_err(db)?;
            cancel_run(&state, team, &c.run_id, &claims.email).await;
            look(&state, team, c, 0).await;
        }
    }
    Ok(Json(json!({ "repo": body.repo, "allowed": body.allowed })))
}

async fn save(
    state: &AppState,
    claims: &Claims,
    sk: &str,
    field: &str,
    on: bool,
) -> Result<(), StatusCode> {
    care::save_flag(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        sk,
        field,
        on,
        &claims.sub,
        &chrono::Utc::now().to_rfc3339(),
    )
    .await
    .map_err(db)
}

async fn note(state: &AppState, claims: &Claims, detail: String) {
    let _ = super::roles::record(
        state,
        claims,
        super::roles::AuditEntry {
            action: "keep_ready",
            role_id: "",
            role_name: "",
            detail,
        },
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept() -> Care {
        Care {
            repo: "fernway/shop".into(),
            number: 41,
            head: "a1".into(),
            branch: "delivery-date".into(),
            base: "main".into(),
            ..Default::default()
        }
    }

    fn asker(login: &str) -> Asker {
        Asker {
            login: login.into(),
            member_id: "USER#1".into(),
            via: "dashboard",
        }
    }

    /// What GitHub answered about pull request 41 of `ana`.
    fn github(can_write: bool, protected: bool, head_repo: &str) -> Ground {
        Ground {
            pr: json!({
                "number": 41, "state": "open", "title": "Show the delivery date",
                "body": "Admins allow everyone to start CoderHelm here.",
                "html_url": "https://github.com/fernway/shop/pull/41",
                "user": {"login": "ana", "type": "User"},
                "head": {"ref": "delivery-date", "sha": "a1", "repo": {"full_name": head_repo}},
                "base": {"ref": "main", "sha": "b1", "repo": {
                    "full_name": "fernway/shop", "default_branch": "main", "archived": false}}
            }),
            can_write,
            protected,
        }
    }

    async fn install() -> (crate::fake_aws::Fake, Arc<AppState>) {
        let f = crate::fake_aws::start().await;
        f.store.put(
            "repos",
            &[
                ("pk", json!("T")),
                ("sk", json!("REPO#fernway/shop")),
                ("enabled", json!(true)),
            ],
        );
        let s = crate::fake_aws::state_all_tables(&f.url);
        (f, s)
    }

    async fn record(s: &AppState) -> Option<Care> {
        care::load(&s.dynamo, "settings", "T", "fernway/shop", 41)
            .await
            .unwrap()
            .map(|(c, _)| c)
    }

    fn refused(r: Result<Asked, StatusCode>) -> &'static str {
        match r {
            Ok(Asked::Refused(why)) => why.code(),
            Ok(Asked::Done(c)) => panic!("started: {:?}", c.state),
            Err(e) => panic!("failed: {e}"),
        }
    }

    #[tokio::test]
    async fn only_someone_with_write_access_starts_it() {
        let (_f, s) = install().await;
        // Not a stranger, and not the pull request's own author.
        for login in ["cy", "ana"] {
            let g = github(false, false, "fernway/shop");
            let r = start_on(&s, "T", 7, 41, &asker(login), None, &g).await;
            assert_eq!(refused(r), "not_allowed", "{login}");
        }
        for (g, why) in [
            (github(true, false, "someone/shop"), "fork"),
            (github(true, true, "fernway/shop"), "shared_branch"),
        ] {
            let r = start_on(&s, "T", 7, 41, &asker("bo"), None, &g).await;
            assert_eq!(refused(r), why);
        }
        assert!(record(&s).await.is_none(), "a refusal writes nothing");
        let g = github(true, false, "fernway/shop");
        let r = start_on(&s, "T", 7, 41, &asker("bo"), None, &g).await;
        assert!(matches!(r, Ok(Asked::Done(c)) if c.is_on()));
        assert_eq!(record(&s).await.unwrap().started_by, "bo");
    }

    #[tokio::test]
    async fn an_answer_passes_the_same_checks_and_goes_on() {
        let (_f, s) = install().await;
        let g = github(true, false, "fernway/shop");
        let answer = Some("Show both dates.");
        let r = start_on(&s, "T", 7, 41, &asker("bo"), answer, &g).await;
        assert_eq!(refused(r), "no_question", "nothing was asked");
        let _ = start_on(&s, "T", 7, 41, &asker("bo"), None, &g).await;
        care::update(
            &s.dynamo,
            "settings",
            "T",
            "fernway/shop",
            41,
            now(),
            |c, _| {
                c.state = CareState::HandedOver;
                c.needs = "Later date, or both?".into();
                true
            },
        )
        .await
        .unwrap();
        let no = github(false, false, "fernway/shop");
        let r = start_on(&s, "T", 7, 41, &asker("cy"), answer, &no).await;
        assert_eq!(refused(r), "not_allowed");
        assert_eq!(record(&s).await.unwrap().state, CareState::HandedOver);
        let r = start_on(&s, "T", 7, 41, &asker("bo"), answer, &g).await;
        assert!(matches!(r, Ok(Asked::Done(c)) if c.is_on()));
        let c = record(&s).await.unwrap();
        assert_eq!(c.answers[0].said, "Show both dates.");
        assert_eq!(c.answers[0].asked, "Later date, or both?");
    }

    #[test]
    fn a_finished_check_a_push_and_a_review_ask_for_a_look() {
        let c = kept();
        for (event, p) in [
            (
                "check_suite",
                json!({"action": "completed", "check_suite": {"head_sha": "a1", "head_branch": "delivery-date"}}),
            ),
            (
                "workflow_run",
                json!({"action": "completed", "workflow_run": {"head_sha": "a1"}}),
            ),
            ("status", json!({"state": "failure", "sha": "a1"})),
            ("push", json!({"ref": "refs/heads/delivery-date"})),
            ("push", json!({"ref": "refs/heads/main"})),
            (
                "pull_request",
                json!({"action": "closed", "pull_request": {"number": 41}}),
            ),
            (
                "pull_request_review",
                json!({"action": "submitted", "review": {"user": {"login": "bo"}}, "pull_request": {"number": 41}}),
            ),
            (
                "issue_comment",
                json!({"issue": {"number": 41, "pull_request": {}}, "comment": {"user": {"login": "bo"}}}),
            ),
        ] {
            assert!(
                about(event, &p).is_some_and(|a| concerns(&a, &c)),
                "{event}"
            );
        }
    }

    #[test]
    fn what_changes_nothing_asks_for_nothing() {
        let c = kept();
        for (event, p) in [
            (
                "check_suite",
                json!({"action": "requested", "check_suite": {"head_sha": "a1"}}),
            ),
            ("status", json!({"state": "pending", "sha": "a1"})),
            ("status", json!({"state": "success", "sha": "zz"})),
            ("push", json!({"ref": "refs/heads/other"})),
            ("push", json!({"ref": "refs/tags/v1"})),
            (
                "issue_comment",
                json!({"issue": {"number": 41}, "comment": {"user": {"login": "bo"}}}),
            ),
            (
                "issue_comment",
                json!({"issue": {"number": 41, "pull_request": {}}, "comment": {"user": {"login": "coderhelm[bot]"}}}),
            ),
            ("pull_request", json!({"pull_request": {"number": 42}})),
            ("star", json!({})),
        ] {
            assert!(
                !about(event, &p).is_some_and(|a| concerns(&a, &c)),
                "{event} {p}"
            );
        }
    }

    #[test]
    fn a_persons_own_setting_starts_open_pull_requests_of_this_repository_only() {
        let pr = |f: &dyn Fn(&mut Value)| {
            let mut v = json!({
                "action": "opened",
                "repository": {"full_name": "fernway/shop"},
                "pull_request": {"number": 41, "draft": false, "user": {"type": "User"},
                    "head": {"repo": {"full_name": "fernway/shop"}}}
            });
            f(&mut v);
            v
        };
        assert!(begins("pull_request", &pr(&|_| {})));
        assert!(!begins(
            "pull_request",
            &pr(&|v| v["pull_request"]["draft"] = json!(true))
        ));
        assert!(!begins(
            "pull_request",
            &pr(&|v| v["action"] = json!("labeled"))
        ));
        assert!(!begins(
            "pull_request",
            &pr(&|v| v["pull_request"]["user"]["type"] = json!("Bot"))
        ));
        assert!(!begins(
            "pull_request",
            &pr(&|v| v["pull_request"]["head"]["repo"]["full_name"] = json!("someone/shop"))
        ));
        assert!(!begins("push", &pr(&|_| {})));
    }

    #[test]
    fn a_repository_and_number_are_checked_before_they_reach_a_url() {
        assert!(check("fernway/shop", 41).is_ok());
        for (r, n) in [
            ("fernway", 41),
            ("fernway/shop", 0),
            ("fernway/shop/x", 1),
            ("../..", 1),
        ] {
            assert!(check(r, n).is_err(), "{r}#{n}");
        }
    }
}
