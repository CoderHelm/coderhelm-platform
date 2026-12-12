//! The hosted Free plan where the gateway starts work (spec 13.1):
//!
//! - a review job ([`review_skipped`]), decided **before** the queued
//!   "CoderHelm review" check is put on the commit: over the limit, no
//!   review runs and the head commit gets a finished neutral check (it
//!   satisfies a required check, so a merge is never blocked); where the
//!   installation can't write checks, one comment per pull request per
//!   month says the same; the skip is kept so the pull request is reviewed
//!   when the plan allows it again;
//! - turning a repository on ([`repo_refusal`]);
//! - linking a GitHub installation ([`installation_refusal`]), and which
//!   GitHub accounts a team uses ([`note_account`]).
//!
//! Every answer is "go" on a self-hosted install and while billing isn't
//! enforced (`common::billing::gate`), so the gateway behaves exactly as it
//! did before billing.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use common::billing::gate::{self, SkippedReview};
use common::billing::{Gate, LimitKind};
use serde_json::json;
use tracing::{info, warn};

use crate::models::ReviewMessage;
use crate::AppState;

/// Whether the review job `m` is skipped by the Free plan; when it is, the
/// commit and the pull request already say so. `head`: the commit the event
/// names (empty: the pull request's head is read).
pub async fn review_skipped(state: &AppState, m: &ReviewMessage, head: &str) -> bool {
    if !gate::hosted() {
        return false;
    }
    let repo = format!("{}/{}", m.repo_owner, m.repo_name);
    let resets_at = match gate::review_gate(&m.team_id, &repo, m.pr_number).await {
        Gate::Go => return false,
        Gate::Wait { resets_at, .. } => resets_at,
    };
    let e = common::billing::entitlements(&m.team_id).await;
    let calls = super::github_webhook::review_check_calls(state, m.installation_id).await;
    let head = match (&calls, head.is_empty()) {
        (Some(c), true) => super::github_webhook::pr_head(state, &c.token, m).await,
        _ => head.to_string(),
    };
    let app = common::public_urls::app_url_from_env();
    let billing_url = format!("{app}/settings/billing");
    let month_name =
        chrono::DateTime::parse_from_rfc3339(&format!("{}-01T00:00:00Z", e.usage.month))
            .map(|t| t.format("%B").to_string())
            .unwrap_or_else(|_| "this month".to_string());
    let (title, summary) = gate::review_skip_text(&e, &month_name, &billing_url);
    let mut skip = SkippedReview {
        repo_owner: m.repo_owner.clone(),
        repo_name: m.repo_name.clone(),
        pr: m.pr_number,
        installation_id: m.installation_id,
        head_sha: head.clone(),
        pushed_at: chrono::Utc::now().to_rfc3339(),
        label: m.label.clone(),
        commented: false,
    };
    let rt = common::billing::runtime();
    let already_commented = match &rt {
        Some(rt) => gate::skipped_reviews(rt.table.as_ref(), &m.team_id, &e.usage.month)
            .await
            .iter()
            .any(|s| {
                s.pr == m.pr_number
                    && s.repo_owner.eq_ignore_ascii_case(&m.repo_owner)
                    && s.repo_name.eq_ignore_ascii_case(&m.repo_name)
                    && s.commented
            }),
        None => false,
    };
    if let Some(calls) = &calls {
        let shown = if head.is_empty() {
            Err(String::from("no head"))
        } else {
            let t = common::review_check::Target {
                installation: m.installation_id,
                owner: &m.repo_owner,
                repo: &m.repo_name,
                pr: m.pr_number,
                head: &head,
            };
            let details =
                common::review_check::pr_page(app, &m.repo_owner, &m.repo_name, m.pr_number);
            common::review_check::neutral(calls, &t, &title, &summary, &details).await
        };
        if let Err(e) = shown {
            // No checks:write: one comment per pull request per month.
            if common::review_check::is_refusal(&e) && !already_commented {
                skip.commented = comment(state, &calls.token, m, &title, &summary).await;
            } else if !common::review_check::is_refusal(&e) {
                warn!(pr = m.pr_number, error = %e, "Free plan skip check not shown");
            }
        }
    }
    if let Some(rt) = &rt {
        if let Err(e) =
            gate::remember_skip(rt.table.as_ref(), &m.team_id, &e.usage.month, &skip).await
        {
            warn!(team_id = %m.team_id, error = %e, "Skipped review not kept");
        }
    }
    let _ = resets_at;
    info!(team_id = %m.team_id, repo = %repo, pr = m.pr_number, "Review skipped: Free plan limit");
    true
}

async fn comment(
    state: &AppState,
    token: &str,
    m: &ReviewMessage,
    title: &str,
    summary: &str,
) -> bool {
    let Some(url) = comments_url(&m.repo_owner, &m.repo_name, m.pr_number) else {
        warn!(
            pr = m.pr_number,
            "Free plan skip comment not posted: not a repository name"
        );
        return false;
    };
    let body = json!({"body": format!("**{title}**\n\n{summary}")});
    match state
        .http
        .post(url)
        .header("Authorization", format!("Bearer {token}"))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "Coderhelm-bot")
        .json(&common::outbound_text::scrub_payload(&body))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => true,
        Ok(r) => {
            warn!(pr = m.pr_number, status = %r.status(), "Free plan skip comment not posted");
            false
        }
        Err(e) => {
            warn!(pr = m.pr_number, error = %e, "Free plan skip comment not posted");
            false
        }
    }
}

/// Whether `part` can be a GitHub owner or repository name (letters,
/// digits, `-`, `_` and `.`, never `.` or `..` alone).
fn repo_part(part: &str) -> bool {
    !part.is_empty()
        && part.len() <= 100
        && part != "."
        && part != ".."
        && part
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// The pull request's comments on GitHub's API: the host is fixed and each
/// part is checked and set as one path segment. `None` for anything that
/// isn't a repository name.
fn comments_url(owner: &str, repo: &str, pr: u64) -> Option<url::Url> {
    if !repo_part(owner) || !repo_part(repo) || pr == 0 {
        return None;
    }
    let mut url = url::Url::parse("https://api.github.com").ok()?;
    url.path_segments_mut().ok()?.extend([
        "repos",
        owner,
        repo,
        "issues",
        &pr.to_string(),
        "comments",
    ]);
    Some(url)
}

/// The 13.3 refusal for a gate's wait, as the API answers it.
pub fn refusal(kind: LimitKind, limits: &common::billing::Limits, resets_at: &str) -> Response {
    let status = match kind {
        LimitKind::Repos => StatusCode::FORBIDDEN,
        _ => StatusCode::PAYMENT_REQUIRED,
    };
    (
        status,
        Json(json!({
            "code": kind.code(),
            "error": gate::message(kind, limits, resets_at),
        })),
    )
        .into_response()
}

/// Turning one more repository on, with `active` on now: the refusal, or
/// `None` to go on.
pub async fn repo_refusal(team: &str, active: u64) -> Option<Response> {
    match gate::repo_gate(team, active).await {
        Gate::Go => None,
        Gate::Wait { kind, resets_at } => {
            let e = common::billing::entitlements(team).await;
            Some(refusal(kind, &e.limits, &resets_at))
        }
    }
}

/// How many of the team's repositories are on.
pub async fn active_repos(state: &AppState, team: &str) -> u64 {
    use aws_sdk_dynamodb::types::AttributeValue;
    let mut n = 0u64;
    let mut start = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.repos_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .filter_expression("enabled = :on")
            .expression_attribute_values(":pk", AttributeValue::S(team.to_string()))
            .expression_attribute_values(":p", AttributeValue::S("REPO#".into()))
            .expression_attribute_values(":on", AttributeValue::Bool(true))
            .select(aws_sdk_dynamodb::types::Select::Count)
            .set_exclusive_start_key(start)
            .send()
            .await;
        match page {
            Ok(p) => {
                n += p.count().max(0) as u64;
                start = p.last_evaluated_key().cloned();
                if start.is_none() {
                    return n;
                }
            }
            // A failed count lets the switch go on.
            Err(_) => return 0,
        }
    }
}

/// Linking a GitHub installation of `account` to `team`: the 409
/// `free_installation_taken` refusal, or `None` to go on.
pub async fn installation_refusal(team: &str, account: u64) -> Option<Response> {
    if !gate::free_installation_taken(team, account).await {
        return None;
    }
    Some(
        (
            StatusCode::CONFLICT,
            Json(json!({
                "code": "free_installation_taken",
                "error": gate::FREE_INSTALLATION_TAKEN,
            })),
        )
            .into_response(),
    )
}

/// The GitHub account of installation `id` (GitHub's answer for the app);
/// 0 when it can't be read.
pub async fn installation_account(state: &AppState, id: u64) -> u64 {
    let Ok(jwt) = crate::auth::github_app::app_jwt(state) else {
        return 0;
    };
    let r = state
        .http
        .get(format!("https://api.github.com/app/installations/{id}"))
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "Coderhelm-bot")
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await;
    match r {
        Ok(resp) if resp.status().is_success() => resp
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|v| v["account"]["id"].as_u64())
            .unwrap_or(0),
        _ => 0,
    }
}

/// Whether linking installation `id` to `team` is refused by "one Free
/// team per GitHub account". Reads GitHub only while billing is enforced on
/// the team; records the link when it goes on.
pub async fn link_refused(state: &AppState, team: &str, id: u64) -> bool {
    if gate::enforcing(team).await.is_none() {
        return false;
    }
    let account = installation_account(state, id).await;
    if gate::free_installation_taken(team, account).await {
        return true;
    }
    gate::note_account(team, account).await;
    false
}

/// The GitHub account an event's repository belongs to (its owner's id,
/// which is the installation's account and survives a reinstall).
pub fn account_of_event(payload: &serde_json::Value) -> u64 {
    payload["installation"]["account"]["id"]
        .as_u64()
        .or_else(|| payload["repository"]["owner"]["id"].as_u64())
        .unwrap_or(0)
}

/// Records that `team` uses the event's GitHub account (hosted only).
pub async fn note_account(team: &str, payload: &serde_json::Value) {
    gate::note_account(team, account_of_event(payload)).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_account_is_the_installation_s_or_the_repository_owner_s() {
        assert_eq!(
            account_of_event(&json!({"installation": {"id": 5, "account": {"id": 42}}})),
            42
        );
        assert_eq!(
            account_of_event(
                &json!({"installation": {"id": 5}, "repository": {"owner": {"id": 77}}})
            ),
            77
        );
        assert_eq!(account_of_event(&json!({})), 0);
    }

    #[test]
    fn comment_urls_take_only_repository_names() {
        assert_eq!(
            comments_url("acme", "web.app", 12).unwrap().as_str(),
            "https://api.github.com/repos/acme/web.app/issues/12/comments"
        );
        for (o, r) in [
            ("acme", ".."),
            ("ac/me", "web"),
            ("acme", "web?x=1"),
            ("", "web"),
            ("acme", "a@b"),
        ] {
            assert!(comments_url(o, r, 1).is_none(), "{o}/{r}");
        }
        assert!(comments_url("acme", "web", 0).is_none());
    }

    #[test]
    fn refusals_carry_the_spec_codes() {
        let l = common::billing::Limits {
            runs: Some(25),
            reviews: Some(100),
            repos: Some(2),
            build_minutes: Some(1000),
        };
        let r = refusal(LimitKind::Repos, &l, "2027-01-01T00:00:00Z");
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
        let r = refusal(LimitKind::Runs, &l, "2027-01-01T00:00:00Z");
        assert_eq!(r.status(), StatusCode::PAYMENT_REQUIRED);
    }

    #[tokio::test]
    async fn nothing_is_refused_without_hosted_billing() {
        // Tests run with no billing runtime: as on a self-hosted install.
        assert!(repo_refusal("TEAM#acme", 50).await.is_none());
        assert!(installation_refusal("TEAM#acme", 42).await.is_none());
    }
}
