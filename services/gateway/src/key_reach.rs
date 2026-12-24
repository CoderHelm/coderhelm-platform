//! An API key held to chosen repositories is held for everything it can do
//! that starts or changes work: starting a run, trying one again, answering
//! or cancelling it, keeping a pull request
//! ready, plans and voyages. The middleware asks here before any
//! route that isn't a read, so a public route added later is held too: one
//! this module doesn't know is refused.
//!
//! What a request names in its body is held as well (a new plan's
//! repository, an item moved to another one). A run, plan or voyage that
//! doesn't say which repository it is for is not the key's to change.

use std::collections::HashMap;

use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::Value;

use crate::AppState;

/// What a changing request works on, from its route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// `POST /api/runs/start` holds the key itself (`start_work::Reach`):
    /// the repository may still have to be chosen.
    Start,
    Run,
    /// A plan, or the voyage it became.
    Plan,
    NewPlan,
    NewVoyage,
    /// A pull request, by the repository its body names.
    Pull,
    /// Work of the whole team at once.
    Team,
    /// No work: a webhook endpoint's own settings.
    NotWork,
}

/// `None`: a route nobody placed here.
pub fn target(path: &str) -> Option<Target> {
    Some(match path {
        "/api/runs/start" => Target::Start,
        "/api/plans" => Target::NewPlan,
        "/api/voyages" => Target::NewVoyage,
        "/api/prs/care" => Target::Pull,
        "/api/voyages/priority" => Target::Team,
        p if p.starts_with("/api/runs/:run_id/") => Target::Run,
        p if p.starts_with("/api/plans/:plan_id/") || p.starts_with("/api/voyages/:voyage_id/") => {
            Target::Plan
        }
        p if p.starts_with("/api/webhooks/endpoints") => Target::NotWork,
        _ => return None,
    })
}

/// Whether a public route starts or changes work.
pub fn works(method: &str, path: &str) -> bool {
    method != "GET" && target(path) != Some(Target::NotWork)
}

/// Why a held key may not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum No {
    /// Work in a repository that isn't one of the key's.
    Outside(String),
    /// Nothing says which repository the work is for.
    Unsaid(&'static str),
    /// It changes the whole team's work.
    Team,
    /// No such run, plan or voyage in the team.
    Missing(&'static str),
    Unavailable(String),
}

impl No {
    pub fn status(&self) -> u16 {
        match self {
            Self::Outside(_) | Self::Unsaid(_) | Self::Team => 403,
            Self::Missing(_) => 404,
            Self::Unavailable(_) => 503,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Outside(_) | Self::Unsaid(_) | Self::Team => "repo_not_allowed",
            Self::Missing(_) => "not_found",
            Self::Unavailable(_) => "unavailable",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::Outside(r) => common::start_work::Refusal::NotForKey(r.clone()).message(),
            Self::Unsaid(what) => format!(
                "This API key is for chosen repositories, and this {what} doesn't say which repository it is for."
            ),
            Self::Team => "This API key is for chosen repositories, and this changes the whole team's work.".into(),
            Self::Missing(what) => format!("No such {what} for this team."),
            Self::Unavailable(_) => {
                "CoderHelm couldn't check this API key's repositories just now. Try again shortly."
                    .into()
            }
        }
    }
}

/// The repositories some work is in, and whether part of it says none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Found {
    repos: Vec<String>,
    unsaid: bool,
}

impl Found {
    /// The repository of each part, those that name none taking `usual`.
    fn of_parts(usual: &[String], parts: &[String]) -> Self {
        let named = |r: &&String| !r.trim().is_empty();
        let usual: Vec<String> = usual.iter().filter(named).cloned().collect();
        let mut repos = usual.clone();
        repos.extend(parts.iter().filter(named).cloned());
        let bare = parts.is_empty() || parts.iter().any(|r| r.trim().is_empty());
        Found {
            repos,
            unsaid: usual.is_empty() && bare,
        }
    }
}

/// Every one of `repos` is the key's.
fn within(only: &[String], repos: &[String]) -> Result<(), No> {
    match repos
        .iter()
        .find(|r| !only.iter().any(|o| o.eq_ignore_ascii_case(r.trim())))
    {
        Some(r) => Err(No::Outside(common::truncate_str(r.trim(), 140).to_string())),
        None => Ok(()),
    }
}

fn hold(only: &[String], found: &Found, what: &'static str) -> Result<(), No> {
    within(only, &found.repos)?;
    if found.unsaid {
        return Err(No::Unsaid(what));
    }
    Ok(())
}

/// Every repository a body names, however deep.
fn named_in(v: &Value, out: &mut Vec<String>) {
    let mut keep = |v: &Value| {
        if let Some(r) = v.as_str().map(str::trim).filter(|r| !r.is_empty()) {
            out.push(r.trim_matches('/').to_string());
        }
    };
    match v {
        Value::Object(m) => {
            for (k, v) in m {
                match k.as_str() {
                    "repo" | "github_repo" | "repository" if v.is_string() => keep(v),
                    "repos" if v.is_array() => {
                        v.as_array().into_iter().flatten().for_each(&mut keep)
                    }
                    _ => {}
                }
            }
            m.values().for_each(|v| named_in(v, out));
        }
        Value::Array(a) => a.iter().for_each(|v| named_in(v, out)),
        _ => {}
    }
}

fn text(v: &Value) -> String {
    v.as_str().unwrap_or("").trim().to_string()
}

/// Whether a key held to `only` may make this request. `route` is the
/// matched path, `path` the request's own, `body` what it sent (`Null` when
/// that isn't JSON: the route refuses it by itself).
pub async fn check(
    state: &AppState,
    team: &str,
    only: &[String],
    route: &str,
    path: &str,
    body: &Value,
) -> Result<(), No> {
    let target = target(route).ok_or(No::Team)?;
    if !matches!(target, Target::Start | Target::NotWork) {
        let mut named = Vec::new();
        named_in(body, &mut named);
        within(only, &named)?;
    }
    // The id as the route's own extractor reads it.
    let id = path.split('/').nth(3).unwrap_or("");
    let id = urlencoding::decode(id).unwrap_or_default().into_owned();
    match target {
        Target::Start | Target::NotWork => Ok(()),
        Target::Team => Err(No::Team),
        Target::NewPlan => {
            let tasks: Vec<String> = body["tasks"]
                .as_array()
                .map(|t| t.iter().map(|t| text(&t["repo"])).collect())
                .unwrap_or_default();
            hold(
                only,
                &Found::of_parts(&[text(&body["repo"])], &tasks),
                "plan",
            )
        }
        Target::NewVoyage => {
            let repos: Vec<String> = body["repos"]
                .as_array()
                .map(|r| r.iter().map(text).collect())
                .unwrap_or_default();
            hold(only, &Found::of_parts(&repos, &[]), "voyage")
        }
        // Its repository was held with the body above.
        Target::Pull if text(&body["repo"]).is_empty() => Err(No::Unsaid("pull request")),
        Target::Pull => Ok(()),
        Target::Run => hold(only, &run(state, team, &id).await?, "run"),
        Target::Plan => hold(only, &plan(state, team, &id).await?, "plan"),
    }
}

fn down(what: &str, e: impl std::fmt::Display) -> No {
    tracing::error!(error = %e, "A held API key's {what} wasn't read");
    No::Unavailable(what.to_string())
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn repo_of(item: &HashMap<String, AttributeValue>) -> String {
    item.get("repo")
        .and_then(|v| v.as_s().ok())
        .map(|r| r.trim().to_string())
        .unwrap_or_default()
}

/// The run's repository, and those it opened pull requests in.
async fn run(state: &AppState, team: &str, id: &str) -> Result<Found, No> {
    if id.is_empty() {
        return Err(No::Missing("run"));
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(id))
        .send()
        .await
        .map_err(|e| down("run", DisplayErrorContext(&e)))?
        .item
        .ok_or(No::Missing("run"))?;
    let mut found = Found::of_parts(&[repo_of(&item)], &[]);
    found.repos.extend(
        common::run_prs::from_item(&item)
            .into_iter()
            .map(|p| p.repo)
            .filter(|r| !r.is_empty()),
    );
    Ok(found)
}

/// The repositories of a plan and its tasks, or of the voyage it became.
async fn plan(state: &AppState, team: &str, id: &str) -> Result<Found, No> {
    if id.is_empty() {
        return Err(No::Missing("plan"));
    }
    let voyages = crate::voyage_api::voyages(state);
    if let Some(v) = common::voyage_store::load(&voyages, team, id)
        .await
        .map_err(|e| down("voyage", e))?
    {
        let items: Vec<String> = v.items.iter().map(|i| i.repo.clone()).collect();
        return Ok(Found::of_parts(&v.repos, &items));
    }
    let sk = format!("PLAN#{id}");
    let task = format!("{sk}#TASK#");
    let (mut own, mut tasks) = (None, Vec::new());
    let mut from = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.plans_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(":p", s(&sk))
            .set_exclusive_start_key(from.take())
            .send()
            .await
            .map_err(|e| down("plan", DisplayErrorContext(&e)))?;
        for i in page.items() {
            let at = i.get("sk").and_then(|v| v.as_s().ok());
            match at.map(String::as_str) {
                Some(x) if x == sk => own = Some(repo_of(i)),
                Some(x) if x.starts_with(&task) => tasks.push(repo_of(i)),
                _ => {}
            }
        }
        match page.last_evaluated_key() {
            Some(k) => from = Some(k.clone()),
            None => break,
        }
    }
    let own = own.ok_or(No::Missing("plan"))?;
    Ok(Found::of_parts(&[own], &tasks))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake_aws;
    use serde_json::json;

    const TEAM: &str = "TEAM#fernway";

    fn only() -> Vec<String> {
        vec!["fernway/storefront".into()]
    }

    #[test]
    fn every_changing_route_a_key_can_call_is_placed() {
        for r in crate::openapi::PUBLIC_ROUTES {
            if r.key_handler().is_some() && r.method != "GET" {
                assert!(target(r.path).is_some(), "{} {}", r.method, r.path);
            }
        }
        // One nobody placed is refused, not let through.
        assert_eq!(target("/api/something/new"), None);
        // What isn't a key's to call today would be held if it became so.
        for p in ["re-review", "close", "reopen", "reset"] {
            let route = format!("/api/runs/:run_id/{p}");
            assert_eq!(target(&route), Some(Target::Run));
        }
    }

    #[tokio::test]
    async fn a_run_is_changed_only_by_a_key_for_its_repository() {
        let f = fake_aws::start().await;
        let st = fake_aws::state_all_tables(&f.url);
        for (id, repo) in [
            ("r-mine", "Fernway/Storefront"),
            ("r-other", "fernway/orders-api"),
            ("r-unpicked", ""),
        ] {
            f.store.put(
                "runs",
                &[
                    ("team_id", json!(TEAM)),
                    ("run_id", json!(id)),
                    ("repo", json!(repo)),
                ],
            );
        }
        let only = only();
        for act in ["retry", "cancel", "answer", "messages"] {
            let go = |id: &'static str| {
                let (st, only) = (&st, &only);
                async move {
                    let (route, path) = (
                        format!("/api/runs/:run_id/{act}"),
                        format!("/api/runs/{id}/{act}"),
                    );
                    check(st, TEAM, only, &route, &path, &Value::Null).await
                }
            };
            assert_eq!(go("r-mine").await, Ok(()), "{act}");
            assert_eq!(
                go("r-other").await,
                Err(No::Outside("fernway/orders-api".into())),
                "{act}"
            );
            // Its id written another way is still that run.
            assert_eq!(
                go("r%2Dother").await,
                Err(No::Outside("fernway/orders-api".into()))
            );
            assert_eq!(go("r-unpicked").await, Err(No::Unsaid("run")));
            assert_eq!(go("r-gone").await, Err(No::Missing("run")));
        }
    }

    #[tokio::test]
    async fn a_plan_is_the_keys_only_when_every_task_is() {
        let f = fake_aws::start().await;
        let st = fake_aws::state_all_tables(&f.url);
        let put = |sk: &str, repo: &str| {
            f.store.put(
                "plans",
                &[
                    ("pk", json!(TEAM)),
                    ("sk", json!(sk)),
                    ("title", json!("Gift notes")),
                    ("repo", json!(repo)),
                ],
            )
        };
        put("PLAN#p1", "fernway/storefront");
        put("PLAN#p1#TASK#t1", "");
        put("PLAN#p2", "fernway/storefront");
        put("PLAN#p2#TASK#t1", "");
        put("PLAN#p2#TASK#t2", "fernway/orders-api");
        put("PLAN#p3", "");
        put("PLAN#p3#TASK#t1", "");
        let only = only();
        for (id, want) in [
            ("p1", Ok(())),
            ("p2", Err(No::Outside("fernway/orders-api".into()))),
            ("p3", Err(No::Unsaid("plan"))),
            ("p4", Err(No::Missing("plan"))),
        ] {
            for (route, act) in [
                (
                    "/api/plans/:plan_id/approve-and-execute",
                    "approve-and-execute",
                ),
                ("/api/plans/:plan_id/voyage", "voyage"),
            ] {
                let path = format!("/api/plans/{id}/{act}");
                assert_eq!(
                    check(&st, TEAM, &only, route, &path, &Value::Null).await,
                    want,
                    "{id} {act}"
                );
            }
        }
    }

    #[tokio::test]
    async fn new_plans_and_voyages_name_only_the_keys_repositories() {
        let f = fake_aws::start().await;
        let st = fake_aws::state_all_tables(&f.url);
        let only = only();
        let go = |path: &'static str, body: Value| {
            let (st, only) = (&st, &only);
            async move { check(st, TEAM, only, path, path, &body).await }
        };
        let outside = Err(No::Outside("fernway/orders-api".into()));
        let mine = "fernway/storefront";
        assert_eq!(go("/api/plans", json!({"repo": mine})).await, Ok(()));
        assert_eq!(
            go("/api/plans", json!({"tasks": [{"repo": mine}]})).await,
            Ok(())
        );
        assert_eq!(
            go(
                "/api/plans",
                json!({"repo": mine, "tasks": [{"repo": "fernway/orders-api"}]})
            )
            .await,
            outside
        );
        for unsaid in [
            json!({"title": "x"}),
            json!({"tasks": [{"repo": mine}, {"title": "y"}]}),
        ] {
            assert_eq!(go("/api/plans", unsaid).await, Err(No::Unsaid("plan")));
        }
        assert_eq!(go("/api/voyages", json!({"repos": [mine]})).await, Ok(()));
        assert_eq!(
            go("/api/voyages", json!({"text": "An idea"})).await,
            Err(No::Unsaid("voyage"))
        );
        assert_eq!(
            go(
                "/api/voyages",
                json!({"repos": [mine], "from": {"github_repo": "fernway/orders-api"}})
            )
            .await,
            outside
        );
        assert_eq!(
            go("/api/voyages/priority", json!({"ids": ["v1"]})).await,
            Err(No::Team)
        );
        let care = |repo: &str| json!({"repo": repo, "number": 7, "keep": true});
        assert_eq!(go("/api/prs/care", care(mine)).await, Ok(()));
        assert_eq!(
            go("/api/prs/care", care("fernway/orders-api")).await,
            outside
        );
        assert_eq!(
            go("/api/prs/care", care(" ")).await,
            Err(No::Unsaid("pull request"))
        );
        assert_eq!(go("/api/webhooks/endpoints", json!({})).await, Ok(()));
        assert_eq!(go("/api/something/new", json!({})).await, Err(No::Team));
    }

    #[test]
    fn an_edit_that_moves_work_to_another_repository_is_seen() {
        let mut out = Vec::new();
        named_in(
            &json!({"edits": [{"op": "edit", "item": "i1", "patch": {"repo": "fernway/orders-api/"}}]}),
            &mut out,
        );
        assert_eq!(out, ["fernway/orders-api"]);
    }
}
