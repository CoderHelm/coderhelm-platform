//! The AWS access section of the AWS data source (`common::aws_access`):
//! which read-only AWS scopes, named buckets and added statements CoderHelm
//! may use in one account, the exact policy diff, and the one-click update
//! an AWS admin of the account runs. CoderHelm holds no IAM write: saving
//! here only records the choice; the account's admin applies it.
//!
//! - `GET  /aws-connections/:id/access`: the choice, what the account's
//!   access stack holds, the diff and the update.
//! - `PUT  /aws-connections/:id/access`: saves the choice (admins).
//! - `POST /aws-connections/:id/access/check`: reads the access stack as
//!   the team's role, keeps what it holds, and starts the runs that waited
//!   for what it now grants (admins).
//! - `POST /aws-access/validate`: checks a picked or pasted statement.
//! - `GET  /aws-access/catalog`: searches AWS's read actions.

use std::sync::Arc;

use axum::{
    extract::{rejection::JsonRejection, Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::aws_access::page::{catalog_view, custom_view, view};
use common::aws_access::{self as access, Access, Custom};
use common::live::aws_account::{self, AwsAccount};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::models::Claims;
use crate::AppState;

type Reply = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn fail(status: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "error": message })))
}

fn refused(errors: Vec<String>) -> (StatusCode, Json<Value>) {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": errors.first().cloned().unwrap_or_default(), "errors": errors })),
    )
}

/// The team's data sources' AWS targets, with their names.
async fn source_targets(
    state: &AppState,
    team_id: &str,
) -> Vec<(String, common::live::aws::AwsTarget)> {
    super::integrations::team_data_sources(state, team_id)
        .await
        .into_iter()
        .filter_map(|s| s.aws.clone().map(|t| (s.name.clone(), t)))
        .collect()
}

fn template_url() -> String {
    access::template_url(&common::public_urls::log_reader_template_url()).unwrap_or_default()
}

async fn reply(state: &AppState, team_id: &str, a: &AwsAccount) -> Reply {
    let sources = source_targets(state, team_id).await;
    Ok(Json(view(a, &sources, &template_url())))
}

/// GET /api/aws-connections/:id/access
pub async fn get_access(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Reply {
    if let Err(code) = claims.require_role(1) {
        return Err(fail(code, "Ask a member of the team to open this page."));
    }
    let account = super::integrations::account_of(&id)?;
    let a = super::integrations::load_account(&state, &claims.team_id, account).await?;
    reply(&state, &claims.team_id, &a).await
}

/// PUT /api/aws-connections/:id/access — saves what the team chose. Every
/// statement is checked; nothing is sent to AWS.
pub async fn put_access(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    body: Result<Json<Access>, JsonRejection>,
) -> Reply {
    if let Err(code) = claims.require_role(3) {
        return Err(fail(
            code,
            "Only admins can change what CoderHelm may read in AWS.",
        ));
    }
    let account = super::integrations::account_of(&id)?;
    let Json(wanted) = body.map_err(|e| {
        fail(
            StatusCode::BAD_REQUEST,
            &format!("That isn't an access choice: {}", e.body_text()),
        )
    })?;
    let mut a = super::integrations::load_account(&state, &claims.team_id, account).await?;
    let checked = access::check(&wanted).map_err(refused)?;
    // An adopted role must be one the team's data sources reach here.
    if !checked.role.is_empty() && checked.role != a.role_arn.rsplit('/').next().unwrap_or_default()
    {
        let sources = source_targets(&state, &claims.team_id).await;
        let reaches = sources.iter().any(|(_, t)| {
            t.account() == a.account && t.role_arn.rsplit('/').next() == Some(checked.role.as_str())
        });
        if !reaches {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                &format!(
                    "None of the team's data sources reads through {} in account {}, so CoderHelm can't use it.",
                    checked.role, a.account
                ),
            ));
        }
    }
    aws_account::save_access(
        &state.dynamo,
        &state.config.aws_insights_table_name,
        &claims.team_id,
        &a.account,
        &checked,
    )
    .await
    .map_err(|e| {
        warn!(error = %e, "Could not save the AWS access choice");
        fail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not save. Nothing was changed.",
        )
    })?;
    info!(team_id = %claims.team_id, account = %a.account, scopes = ?checked.scopes, added = checked.custom.len(), buckets = checked.buckets.len(), "AWS access chosen");
    a.access = checked;
    reply(&state, &claims.team_id, &a).await
}

/// POST /api/aws-connections/:id/access/check — reads the account's access
/// stack as the team's role, keeps what it holds, and starts the runs
/// waiting for access it now grants.
pub async fn check_access(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Reply {
    if let Err(code) = claims.require_role(3) {
        return Err(fail(code, "Only admins can check the AWS access."));
    }
    if claims.support_view.is_some() {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "A support view doesn't check into the team's AWS account.",
        ));
    }
    let account = super::integrations::account_of(&id)?;
    let mut a = super::integrations::load_account(&state, &claims.team_id, account).await?;
    let sources = source_targets(&state, &claims.team_id).await;
    let targets: Vec<common::live::aws::AwsTarget> =
        sources.iter().map(|(_, t)| t.clone()).collect();
    let target = access::target_for(&a, &targets);
    let session = common::live::aws::assume(&state.sts, &target, &claims.email)
        .await
        .map_err(|e| fail(StatusCode::BAD_GATEWAY, &e.message))?;
    let role = a.access_role();
    let found = access::reader::stack(&session, &a.region, &role)
        .await
        .map_err(|e| {
            fail(
                StatusCode::BAD_GATEWAY,
                &format!(
                    "CoderHelm couldn't read the access stack {}: {e}",
                    access::stack_name(&role)
                ),
            )
        })?;
    let now = chrono::Utc::now().to_rfc3339();
    let (held, status) = match &found {
        Some((h, st)) => (Some(h.clone()), st.clone()),
        None => (None, String::new()),
    };
    aws_account::save_access_applied(
        &state.dynamo,
        &state.config.aws_insights_table_name,
        &claims.team_id,
        &a.account,
        held.as_ref(),
        &status,
        &now,
    )
    .await
    .map_err(|e| {
        warn!(error = %e, "Could not keep what the access stack holds");
        fail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not save the check.",
        )
    })?;
    a.access_applied = held.clone();
    a.access_stack_status = status.clone();
    a.access_checked_at = now;
    let complete = matches!(
        status.as_str(),
        "CREATE_COMPLETE" | "UPDATE_COMPLETE" | "UPDATE_ROLLBACK_COMPLETE"
    );
    let woken = match held.filter(|_| complete) {
        Some(h) => super::run_wake::wake_aws_access(&state, &claims.team_id, &a.account, &h).await,
        None => 0,
    };
    let mut out = view(&a, &sources, &template_url());
    out["woken"] = json!(woken);
    Ok(Json(out))
}

/// A statement picked from the catalog, or a pasted policy.
#[derive(Debug, Deserialize)]
pub struct Validate {
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub actions: Option<Vec<String>>,
    #[serde(default)]
    pub resources: Option<Vec<String>>,
}

/// POST /api/aws-access/validate — checks a picked statement (`actions`,
/// `resources`) or a pasted policy (`text`): the statements to add, or
/// every reason it is refused, in plain words.
pub async fn validate(Extension(claims): Extension<Claims>, Json(body): Json<Validate>) -> Reply {
    if let Err(code) = claims.require_role(1) {
        return Err(fail(code, "Ask a member of the team to open this page."));
    }
    let statements = match (&body.text, &body.actions) {
        (Some(t), _) if !t.trim().is_empty() => access::parse_pasted(t).map_err(refused)?,
        (_, Some(actions)) => vec![access::check_custom(&Custom {
            actions: actions.clone(),
            resources: body.resources.clone().unwrap_or_default(),
            note: String::new(),
        })
        .map_err(refused)?],
        _ => {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                "Pick actions or paste a policy.",
            ))
        }
    };
    Ok(Json(json!({
        "statements": statements.iter().map(|c| custom_view(c, None)).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct CatalogQuery {
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub service: String,
}

/// GET /api/aws-access/catalog?q=&service= — AWS's read actions, from the
/// service authorization reference.
pub async fn catalog(Extension(claims): Extension<Claims>, Query(q): Query<CatalogQuery>) -> Reply {
    if let Err(code) = claims.require_role(1) {
        return Err(fail(code, "Ask a member of the team to open this page."));
    }
    Ok(Json(catalog_view(&q.q, &q.service)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account() -> AwsAccount {
        AwsAccount {
            account: "123456789012".into(),
            role_arn: "arn:aws:iam::123456789012:role/CoderHelmLogReader".into(),
            external_id: "x".into(),
            region: "us-east-1".into(),
            status: "active".into(),
            ..Default::default()
        }
    }

    const URL: &str = "https://b.s3.amazonaws.com/launch/v1.2.3/coderhelm-aws-access.yaml";

    #[test]
    fn a_new_choice_is_a_create_link_and_a_change_is_an_update_command() {
        let mut a = account();
        a.access = Access {
            scopes: vec!["apigateway".into()],
            ..Default::default()
        };
        let v = view(&a, &[], URL);
        assert_eq!(v["pending"], true);
        assert_eq!(v["stack"]["exists"], false);
        assert!(v["update"]["quick_create_url"]
            .as_str()
            .unwrap()
            .contains("param_ApiGateway=on"));
        assert!(v["update"]["command"]
            .as_str()
            .unwrap()
            .starts_with("aws cloudformation create-stack"));
        assert_eq!(v["changes"][0], "Adds API Gateway (APIs and routes)");
        // The stack holds it: nothing pending, and a later change is an
        // update of the stack, never a second create (AWS refuses one).
        a.access_applied = Some(a.access.clone());
        let v = view(&a, &[], URL);
        assert_eq!(v["pending"], false);
        assert!(v["update"]["quick_create_url"].is_null());
        a.access.scopes.push("securityhub".into());
        let v = view(&a, &[], URL);
        assert_eq!(v["pending"], true);
        assert!(v["update"]["command"]
            .as_str()
            .unwrap()
            .starts_with("aws cloudformation update-stack"));
        assert!(v["diff"].as_array().unwrap().iter().any(|l| l["op"] == "+"
            && l["text"]
                .as_str()
                .unwrap()
                .contains("securityhub:GetFindings")));
        let sh = v["scopes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["key"] == "securityhub")
            .unwrap();
        assert_eq!(
            (sh["on"].as_bool(), sh["applied"].as_bool()),
            (Some(true), Some(false))
        );
    }

    #[test]
    fn a_hand_made_role_is_offered_for_adoption_with_its_sources() {
        let a = account();
        let t = |role: &str| common::live::aws::AwsTarget {
            role_arn: format!("arn:aws:iam::123456789012:role/{role}"),
            external_id: "y".into(),
            region: "us-east-1".into(),
            cluster_arn: "arn:aws:rds:us-east-1:123456789012:cluster:app-db".into(),
            ..Default::default()
        };
        let sources = vec![("Orders database".to_string(), t("CoderhelmReadOnly"))];
        let v = view(&a, &sources, URL);
        assert_eq!(v["adopt"][0]["role"], "CoderhelmReadOnly");
        assert_eq!(v["adopt"][0]["sources"][0], "Orders database");
        assert_eq!(v["databases"][0]["name"], "Orders database");
        // Adopted: the stack goes on that role and reads go through it.
        let mut adopted = a.clone();
        adopted.access.role = "CoderhelmReadOnly".into();
        let v = view(&adopted, &sources, URL);
        assert_eq!(v["role"], "CoderhelmReadOnly");
        assert_eq!(
            v["stack"]["name"],
            "CoderHelmLogReaderUpdate-AwsAccess-CoderhelmReadOnly"
        );
        assert!(v["adopt"].as_array().unwrap().is_empty());
        let targets: Vec<_> = sources.iter().map(|(_, t)| t.clone()).collect();
        let target = access::target_for(&adopted, &targets);
        assert!(target.role_arn.ends_with("/CoderhelmReadOnly"));
        assert_eq!(
            target.external_id, "y",
            "the role's own External ID carries over"
        );
    }

    #[test]
    fn the_catalog_finds_reads_and_says_why_others_are_refused() {
        let v = catalog_view("sqs", "");
        let sqs = v["services"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["prefix"] == "sqs")
            .unwrap();
        let acts = sqs["actions"].as_array().unwrap();
        let list = acts
            .iter()
            .find(|a| a["action"] == "sqs:ListQueues")
            .unwrap();
        assert_eq!(list["allowed"], true);
        let recv = acts
            .iter()
            .find(|a| a["action"] == "sqs:ReceiveMessage")
            .unwrap();
        assert_eq!(recv["allowed"], false);
        assert!(recv["why"].as_str().unwrap().contains("takes messages"));
        let v = catalog_view("", "secretsmanager");
        let acts = v["services"][0]["actions"].as_array().unwrap();
        assert!(acts
            .iter()
            .any(|a| a["action"] == "secretsmanager:ListSecrets" && a["allowed"] == true));
        assert!(acts
            .iter()
            .any(|a| a["action"] == "secretsmanager:GetSecretValue" && a["allowed"] == false));
        assert!(catalog_view("", "nosuchservice")["services"]
            .as_array()
            .unwrap()
            .is_empty());
    }
}
