//! What a linked person does from a chat, as a request of their own to the
//! API router: the auth middleware checks it like a session of theirs (still
//! on the team, no session ended since they linked, the team's sign-in
//! rules, their role), so a chat can never do what the person couldn't.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, Method, StatusCode};
use axum::{Extension, Json};
use common::start_work::{self, Ask, Outcome};
use serde_json::{json, Value};

use super::super::run_messages::Refusal;
use crate::auth::jwt::SignInProof;
use crate::mcp_server::{CallError, McpApi};
use crate::models::Claims;
use crate::permissions::{self, Access, Capability, Holder};
use crate::AppState;
use common::chat_apps::store::{self, Person};
use common::chat_apps::Platform;
use common::steer::Source;

/// The routes a chat may reach, and no other.
pub const HANDLERS: &[&str] = &[
    "chat_apps::caller::start",
    "run_answer::answer_run",
    "run_messages::post_message",
    "api::cancel_run",
    "run_close::close_run",
];

/// Set by [`call`] on the requests it makes, and only there: a request from
/// outside never carries it.
#[derive(Clone, Debug)]
pub struct ChatCaller {
    pub claims: Claims,
    pub proof: SignInProof,
    pub source: Source,
    /// The work to start, for [`start`].
    pub ask: Option<Arc<Ask>>,
    /// What a message to a run is known by there, so that one sent again is
    /// the one it has. Empty for anything else.
    pub key: String,
}

impl ChatCaller {
    /// What the person's role allows of the route, for the middleware.
    pub fn decide(
        &self,
        holder: &Holder,
        handler: Option<&str>,
    ) -> Result<&'static str, (StatusCode, Option<&'static Capability>)> {
        let h = handler
            .filter(|h| HANDLERS.contains(h))
            .ok_or((StatusCode::NOT_FOUND, None))?;
        match permissions::resolve_access(holder, Some(h)) {
            Access::Allow { effective_role } => Ok(effective_role),
            Access::Deny { capability } => Err((StatusCode::FORBIDDEN, Some(capability))),
        }
    }
}

/// How the person was signed in when they linked their account.
pub fn proof_of(p: &Person) -> SignInProof {
    SignInProof {
        mfa: p.mfa,
        via: p.via.clone(),
        okta_sub: p.okta_sub.clone(),
        entra: p.entra.clone(),
        auth_time: p.auth_time,
    }
}

/// The member a chat account is linked to, ready for [`call`]. `None` when
/// it isn't linked, or the member left or was signed out since (the link is
/// removed then). `workspace` and `user` are what the chat itself signed,
/// never a name or an email, and whether the person may ask there (a guest,
/// someone from another company) is the caller's to check first.
pub async fn linked(
    state: &AppState,
    team: &str,
    platform: Platform,
    workspace: &str,
    user: &str,
) -> Result<Option<ChatCaller>, String> {
    let kv = super::kv(state);
    let Some(link) = store::person(&kv, team, platform, workspace, user).await? else {
        return Ok(None);
    };
    let (who, mail, at) = (&link.member, &link.email, link.linked_at);
    let mut claims = crate::mcp_server::member_claims(state, team, who, mail, at).await?;
    // That read can be a moment old: a link goes only on one that isn't.
    if claims.is_none() {
        claims = crate::mcp_server::member_claims_now(state, team, who, mail, at).await?;
    }
    let Some(claims) = claims else {
        store::unlink(&kv, team, platform, &link.member).await?;
        return Ok(None);
    };
    Ok(Some(ChatCaller {
        claims,
        proof: proof_of(&link),
        source: match platform {
            Platform::Slack => Source::Slack,
            Platform::Teams => Source::Teams,
        },
        ask: None,
        key: String::new(),
    }))
}

pub async fn call(
    api: &McpApi,
    caller: &ChatCaller,
    uri: &str,
    body: Value,
) -> Result<Value, CallError> {
    let mut req = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .map_err(|e| CallError {
            status: 500,
            message: e.to_string(),
        })?;
    req.extensions_mut().insert(caller.clone());
    crate::mcp_server::answer_of(api, req).await
}

/// POST /api/chat/start: starts the work a chat asked for, as the person who
/// asked. Reached only through [`call`]; there is nothing here for anyone
/// else.
pub async fn start(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    caller: Option<Extension<ChatCaller>>,
) -> Result<Json<Value>, Refusal> {
    // Members and up, as every other way to start work.
    claims.require_role(1).map_err(|code| {
        let words = "Only members can start work. Ask an admin for member access.";
        (code, Json(json!({ "error": words })))
    })?;
    let Some(ask) = caller.and_then(|Extension(c)| c.ask) else {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Not found." })),
        ));
    };
    let ask = Ask {
        team: claims.team_id.clone(),
        member: claims.sub.clone(),
        ..(*ask).clone()
    };
    let kit = super::super::start_work::kit(&state, &ask.team).await;
    let w = kit.world();
    let done = start_work::start(&w, ask.clone(), chrono::Utc::now())
        .await
        .map_err(super::super::start_work::refused)?;
    Ok(Json(match done {
        Outcome::ChooseRepo(c) => json!({
            "choose": c.candidates.iter().map(|c| &c.repo).collect::<Vec<_>>(),
            "why": c.why,
        }),
        Outcome::Started(s) => {
            // What else it could run in, for changing it from the chat.
            let others = match start_work::member_who_may(&w, &ask.team, &ask.member).await {
                Ok(m) => start_work::repos_for(&w, &ask.team, &m)
                    .await
                    .unwrap_or_default(),
                Err(_) => Vec::new(),
            };
            json!({
                "run_id": s.run_id,
                "ticket_id": s.ticket_id,
                "repo": s.repo,
                "why": s.repo_why,
                "repos": others.iter().map(|r| &r.name).collect::<Vec<_>>(),
            })
        }
    }))
}
