use axum::{
    extract::State,
    http::header,
    middleware as axum_middleware,
    routing::{delete, get, post, put},
    Router,
};
use lambda_http::{run, Error};
use std::sync::Arc;
use tower_http::set_header::SetResponseHeaderLayer;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

mod api_keys;
mod auth;
mod authorizer;
mod bases;
mod bedrock_setup;
mod behind;
mod clients;
#[cfg(test)]
mod doc_diff;
#[cfg(test)]
mod fake_aws;
#[cfg(test)]
mod fake_aws_state;
mod identity;
mod key_reach;
mod knowledge_keys;
mod lookups;
mod mcp_data;
mod mcp_knowledge;
mod mcp_lookups;
mod mcp_oauth;
/// The MCP reference the docs render (`docs/api/mcp-tools.json`).
#[cfg(test)]
mod mcp_reference;
mod mcp_server;
mod member_access;
mod middleware;
mod model_call;
mod models;
mod openapi;
mod permissions;
mod routes;
mod voyage_api;

pub struct AppState {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub sqs: aws_sdk_sqs::Client,
    pub ses: aws_sdk_sesv2::Client,
    pub s3: aws_sdk_s3::Client,
    pub cognito: aws_sdk_cognitoidentityprovider::Client,
    pub lambda: aws_sdk_lambda::Client,
    pub kms: aws_sdk_kms::Client,
    pub sts: aws_sdk_sts::Client,
    pub bedrock: aws_sdk_bedrockruntime::Client,
    /// Plugin schedules (publish at a time, recurring triggers).
    pub scheduler: common::plugins::schedule::aws_sdk_scheduler::Client,
    pub http: reqwest::Client,
    pub secrets: models::Secrets,
    pub config: models::Config,
    pub cognito_client_secret: String,
}

/// The largest Jira link request taken (`routes::foryou_link::MAX_LINK_BODY`).
const JIRA_LINK_BODY_LIMIT: usize = routes::foryou_link::MAX_LINK_BODY;
/// A runner's upload: the commits' files, base64 (the Lambda's own
/// payload limit is the real cap).
const RUNNER_UPLOAD_LIMIT: usize = 6 * 1024 * 1024;
/// A runner's problem report (256 KB of text, JSON-escaped).
const RUNNER_REPORT_LIMIT: usize = 1024 * 1024;

#[tokio::main]
async fn main() -> Result<(), Error> {
    // Structured JSON logging for CloudWatch
    tracing_subscriber::registry()
        .with(EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer().json().flatten_event(true))
        .init();

    // API Gateway's authorizer (authorizer.rs): the same binary, which then
    // reads only the signing secret and the key records.
    if std::env::var(authorizer::MODE_ENV).is_ok() {
        return authorizer::run().await;
    }

    // Initialize AWS SDK
    let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    // Every client times its calls into the request they serve
    // (middleware::deadline): a request that runs out of time names them.
    macro_rules! timed {
        ($($sdk:ident)::+) => {
            $($sdk)::+::Client::from_conf(
                $($sdk)::+::config::Builder::from(&aws_config)
                    .interceptor(common::call_clock::CallClock)
                    .build(),
            )
        };
    }
    let dynamo = timed!(aws_sdk_dynamodb);
    let sqs = timed!(aws_sdk_sqs);
    let ses = timed!(aws_sdk_sesv2);
    let s3 = timed!(aws_sdk_s3);
    let cognito = timed!(aws_sdk_cognitoidentityprovider);
    let lambda_client = timed!(aws_sdk_lambda);
    let kms = timed!(aws_sdk_kms);
    // The hosted side of hybrid: CoderHelm's signing key in KMS (none on a
    // self-hosted install).
    common::hybrid::hosted_sig::init_signer(&kms);
    let sts = timed!(aws_sdk_sts);
    let bedrock = timed!(aws_sdk_bedrockruntime);
    // Claude through Bedrock: set on every install, so a switch to Bedrock
    // in Settings needs no restart.
    common::model_provider::set_bedrock_client(bedrock.clone());
    let scheduler = timed!(common::plugins::schedule::aws_sdk_scheduler);
    let sm = timed!(aws_sdk_secretsmanager);
    // Where this deployment's dashboard and API are (config, or SSM).
    common::public_urls::init(timed!(common::public_urls::ssm)).await;

    // The key CloudFront adds to what it forwards (middleware::origin).
    middleware::origin::init(timed!(common::public_urls::ssm), lambda_client.clone());

    // Load secrets from Secrets Manager
    let secrets_name =
        std::env::var("SECRETS_NAME").unwrap_or_else(|_| "coderhelm/prod/secrets".to_string());
    let secrets = models::Secrets::load(&sm, &secrets_name).await?;

    // A hybrid install's registration with CoderHelm (none on other installs).
    common::hybrid::client::set_credentials(common::hybrid::client::Credentials::from_parts(
        secrets.hybrid_install_id.as_deref(),
        secrets.hybrid_install_secret.as_deref(),
        secrets.hybrid_relay_key.as_deref(),
    ));

    let config = models::Config::from_env();
    // Billing on the hosted deployment: its table, usage reads, the queue
    // its webhook events go to, and the Stripe fields of the secret (a
    // self-hosted install reads none of them).
    common::billing::init(
        dynamo.clone(),
        sqs.clone(),
        &sm,
        &secrets_name,
        &config.analytics_table_name,
        &config.ticket_queue_url,
        reqwest::Client::new(),
    )
    .await;
    // The Free plan's counters and the plan's side of billing transitions
    // (hosted only; a self-hosted install installs neither).
    common::billing::counter::install(dynamo.clone(), &config.analytics_table_name);
    if !common::billing::self_hosted() {
        common::billing::set_effects(Arc::new(common::billing::compose::ComposedEffects::new(
            Arc::new(common::billing::plan_effects::DynamoPlanSide {
                dynamo: dynamo.clone(),
                sqs: sqs.clone(),
                queue_url: config.ticket_queue_url.clone(),
                repos_table: config.repos_table_name.clone(),
                settings_table: config.settings_table_name.clone(),
            }),
        )));
        // The billing emails (rendered on the hosted deployment only).
        common::billing::compose::set_mail(Arc::new(common::billing::mail::BillingMail {
            dynamo: dynamo.clone(),
            ses: ses.clone(),
            main_table: config.table_name.clone(),
            users_table: config.users_table_name.clone(),
            settings_table: config.settings_table_name.clone(),
            from: config.ses_from_address.clone(),
            install_admins: None,
        }));
        // The relay's side: a team's installs move with it (task 3).
        if let Some(rt) = common::billing::runtime() {
            common::billing::compose::set_relay(Arc::new(common::billing::relay::RelayBilling {
                table: rt.table.clone(),
            }));
            // Held relay events go on once an install's relay is back.
            common::billing::relay::set_replay(Arc::new(common::billing::relay::QueueReplay {
                sqs: sqs.clone(),
                queue_url: config.ticket_queue_url.clone(),
            }));
        }
    }
    // A hosted team's model key is sealed with the secrets key.
    common::model_key_seal::set_kms(kms.clone(), &config.secrets_key_id);
    // A model call whose usage can't be written waits on the tickets queue.
    common::usage::set_fallback(Arc::new(common::usage::SqsFallback {
        sqs: sqs.clone(),
        queue_url: config.ticket_queue_url.clone(),
    }));
    // Every model call asks the team's monthly token limits first.
    common::usage::set_limit_check(Arc::new(common::token_limits::DynamoLimitCheck::new(
        dynamo.clone(),
        &config.settings_table_name,
        &config.analytics_table_name,
    )));

    // Only needed for the main gateway, not the streaming Lambda
    let cognito_client_secret = if std::env::var("STREAMING_MODE").is_ok() {
        String::new()
    } else {
        cognito
            .describe_user_pool_client()
            .user_pool_id(&config.cognito_user_pool_id)
            .client_id(&config.cognito_client_id)
            .send()
            .await
            .ok()
            .and_then(|r| r.user_pool_client)
            .and_then(|c| c.client_secret)
            .unwrap_or_default()
    };

    let state = Arc::new(AppState {
        dynamo,
        sqs,
        ses,
        s3,
        cognito,
        lambda: lambda_client,
        kms,
        sts,
        bedrock,
        scheduler,
        http: reqwest::Client::new(),
        secrets,
        config,
        cognito_client_secret,
    });

    // Sync MCP server catalog to S3 on cold start (skip for streaming Lambda)
    if std::env::var("STREAMING_MODE").is_err() {
        routes::plugins::sync_catalog_to_s3(&state).await;
    }

    let app = build_app(state);

    // In streaming mode the Lambda Web Adapter proxies requests to port 8080,
    // so we run a plain TCP server instead of the Lambda Runtime API handler.
    if std::env::var("STREAMING_MODE").is_ok() {
        let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
        tracing::info!("Streaming mode: listening on 0.0.0.0:8080");
        axum::serve(listener, app).await?;
        Ok(())
    } else {
        run(app).await
    }
}

/// Every route the gateway serves, on `state`. Built from main() and from
/// the tests (with a fake state), so a route registered twice fails `cargo
/// test` instead of the Lambda's cold start: axum panics on an overlapping
/// route while the router is built.
fn build_app(state: Arc<AppState>) -> Router {
    // Protected API routes — require valid JWT with team scoping
    let api_routes = Router::new()
        .route("/me", get(routes::api::me))
        .route("/health", get(routes::api::health))
        .route("/dlq", get(routes::dlq::list_dlq_messages))
        .route("/dlq/redrive", post(routes::dlq::redrive_dlq_message))
        .route("/dlq/delete", post(routes::dlq::delete_dlq_message))
        .route("/dlq/purge", post(routes::dlq::purge_dlq))
        .route("/teams", get(routes::api::list_teams))
        .route("/teams/switch", post(routes::api::switch_team))
        .route("/teams/rename", put(routes::api::rename_team))
        .route(
            "/allowlist",
            get(routes::api::list_allowlist)
                .post(routes::api::add_to_allowlist)
                .delete(routes::api::remove_from_allowlist),
        )
        .route("/admin/teams", get(routes::admin::admin_teams))
        // CoderHelm support turns a team's Require single sign-on off after
        // verifying an owner out of band (routes::require_sso::recover).
        .route(
            "/admin/teams/:team_id/sso-recovery",
            post(routes::require_sso::recover),
        )
        // The install's version and updates (self-hosted installs).
        .route("/system/version", get(routes::system::version))
        .route("/system/auto-update", put(routes::system::set_auto_update))
        .route(
            "/system/uninstall-mode",
            put(routes::system::set_uninstall_mode),
        )
        // DELETE: stop an Update press that waits (its release check, or
        // starting again by itself after AWS was busy).
        .route(
            "/system/update",
            post(routes::system::update_now).delete(routes::system::cancel_update),
        )
        // Apply the prepared update waiting for an admin (a native install).
        .route("/system/update/apply", post(routes::system::apply_update))
        // What the install reads in its own account (Inspector, Health,
        // infrastructure): a parameter-only change set, reviewed like an update.
        .route("/system/options", post(routes::system::set_options))
        .route("/system/rollback", post(routes::system::rollback))
        .route("/system/test-email", post(routes::system::test_email))
        // The model check before an update, run again now ("Check again").
        .route("/system/update-check", post(routes::system::check_update))
        // Check for updates: GitHub's release list, read now.
        .route(
            "/system/releases/check",
            post(routes::system::check_releases),
        )
        // How the install calls Claude: Bedrock or Anthropic API keys,
        // switched at any time once every model answers.
        .route(
            "/system/models",
            get(routes::system_models::get_models).put(routes::system_models::set_models),
        )
        .route(
            "/system/models/check",
            post(routes::system_models::check_models),
        )
        // Settings, Emails: optional emails and how the install sends
        // (install admins on self-hosted installs).
        .route(
            "/system/emails",
            get(routes::email_settings::get).put(routes::email_settings::put),
        )
        .route(
            "/system/emails/sender",
            get(routes::email_settings::get_sender).put(routes::email_settings::put_sender),
        )
        // Your own domain: status and records, set, back to the AWS address.
        .route(
            "/system/domain",
            get(routes::system::domain)
                .put(routes::system::set_domain)
                .delete(routes::system::remove_domain),
        )
        // Hybrid: CoderHelm's address, GitHub App relay, integrations and
        // delivery sharing (install admins; routes::hybrid_install).
        .route(
            "/system/hybrid",
            get(routes::hybrid_install::get_status).delete(routes::hybrid_install::unregister),
        )
        .route(
            "/system/hybrid/register",
            post(routes::hybrid_install::register),
        )
        .route(
            "/system/hybrid/names/:name",
            get(routes::hybrid_install::name_available),
        )
        .route(
            "/system/hybrid/name",
            put(routes::hybrid_install::claim_name).delete(routes::hybrid_install::release_name),
        )
        .route(
            "/system/hybrid/github/link",
            post(routes::hybrid_install::github_link),
        )
        .route(
            "/system/hybrid/github/:installation_id",
            put(routes::hybrid_install::github_repositories)
                .delete(routes::hybrid_install::github_unlink),
        )
        .route(
            "/system/hybrid/jira/link",
            post(routes::hybrid_install::jira_link).delete(routes::hybrid_install::jira_unlink),
        )
        // The hosted side of the Jira link: a team admin confirms linking
        // the team's Jira site to a self-hosted install (routes::hybrid_jira).
        .route(
            "/hybrid/jira-link",
            get(routes::hybrid_jira::team_link).delete(routes::hybrid_jira::team_unlink),
        )
        .route(
            "/hybrid/jira-link/:state",
            get(routes::hybrid_jira::link_view).post(routes::hybrid_jira::link_confirm),
        )
        .route(
            "/system/hybrid/settings",
            put(routes::hybrid_install::put_settings),
        )
        // Relay billing on the install (routes::hybrid_billing): the hosted
        // status kept here, and the link to app.coderhelm.com.
        .route(
            "/system/hybrid/billing",
            get(routes::hybrid_install::relay_billing),
        )
        .route(
            "/system/hybrid/billing/link",
            post(routes::hybrid_install::relay_billing_link),
        )
        // Relay billing on the hosted side: the link page and paying for an
        // install (people who manage billing on the paying team).
        .route(
            "/relay/link/:token",
            get(routes::hybrid_billing::link_view).post(routes::hybrid_billing::link_confirm),
        )
        .route(
            "/relay/preview",
            post(routes::hybrid_billing::relay_preview),
        )
        .route(
            "/relay/subscribe",
            post(routes::hybrid_billing::relay_subscribe),
        )
        .route(
            "/relay/subscribe/confirm",
            post(routes::hybrid_billing::relay_confirm),
        )
        .route(
            "/relay/installs/:install",
            delete(routes::hybrid_billing::relay_remove),
        )
        // Outbound webhooks: the team's endpoints and their deliveries (admins
        // and API keys with the webhooks scope).
        .route("/webhooks/event-types", get(routes::webhooks::event_types))
        .route(
            "/webhooks/endpoints",
            get(routes::webhooks::list_endpoints).post(routes::webhooks::create_endpoint),
        )
        .route(
            "/webhooks/endpoints/:endpoint_id",
            get(routes::webhooks::get_endpoint)
                .put(routes::webhooks::update_endpoint)
                .delete(routes::webhooks::delete_endpoint),
        )
        .route(
            "/webhooks/endpoints/:endpoint_id/secret",
            get(routes::webhooks::reveal_secret),
        )
        .route(
            "/webhooks/endpoints/:endpoint_id/secret/rotate",
            post(routes::webhooks::rotate_secret),
        )
        .route(
            "/webhooks/endpoints/:endpoint_id/test",
            post(routes::webhooks::send_test),
        )
        .route(
            "/webhooks/endpoints/:endpoint_id/deliveries",
            get(routes::webhooks::list_endpoint_deliveries),
        )
        .route(
            "/webhooks/endpoints/:endpoint_id/deliveries/:delivery_id/resend",
            post(routes::webhooks::resend_delivery),
        )
        .route(
            "/webhooks/endpoints/:endpoint_id/replay",
            post(routes::webhooks::replay),
        )
        // Deliveries: every event in and out, with what happened (admins).
        .route("/deliveries", get(routes::deliveries::list))
        .route(
            "/deliveries/analytics",
            get(routes::deliveries_analytics::analytics),
        )
        .route("/deliveries/:id", get(routes::deliveries::get))
        .route(
            "/deliveries/:id/redeliver",
            post(routes::deliveries::redeliver),
        )
        // Hybrid installs, for CoderHelm's operators (hosted side).
        .route("/admin/hybrid", get(routes::hybrid::admin_list))
        // Self-hosted installs at a glance: hybrid parts, relay and email
        // numbers, audit log (platform admins; routes::hybrid_admin).
        .route("/admin/hybrid/summary", get(routes::hybrid_admin::summary))
        .route(
            "/admin/hybrid/:install_id",
            get(routes::hybrid_admin::detail),
        )
        .route(
            "/admin/hybrid/:install_id/email/pause",
            post(routes::hybrid_email::admin_pause),
        )
        .route(
            "/admin/hybrid/:install_id/revoke",
            post(routes::hybrid::admin_revoke),
        )
        // Setup checks and update readiness, each with its fix (install admins).
        .route("/system/checks", get(routes::setup_checks::checks))
        .route(
            "/system/preflight",
            get(routes::setup_checks::preflight_route),
        )
        .route(
            "/admin/teams/:team_id/flags",
            put(routes::admin::set_team_flags),
        )
        // The shared DLQ: every team's failed messages and the global jobs'
        .route("/admin/dlq", get(routes::admin::admin_dlq))
        // The daily check of recorded usage against Anthropic's report
        .route("/admin/usage-check", get(routes::admin::admin_usage_check))
        // Which sign-in apps (Notion, Atlassian, Google Drive) the install has
        .route(
            "/admin/sign-in-apps",
            get(routes::knowledge_tokens::sign_in_apps),
        )
        .route("/admin/dlq/delete", post(routes::admin::admin_dlq_delete))
        // A GitHub installation several teams carry: release the stale links
        .route(
            "/admin/installations/:installation_id/release-stale",
            post(routes::admin::release_stale_installation_links),
        )
        .route("/admin/beta-signups", get(routes::admin::beta_signups))
        // Support tickets: the team's own, and the platform admin's queue
        .route(
            "/support/tickets",
            get(routes::support::list).post(routes::support::create_handler),
        )
        .route("/support/move", post(routes::support::move_handler))
        .route("/support/tickets/:id", get(routes::support::get))
        .route("/support/tickets/:id/reply", post(routes::support::reply))
        .route(
            "/support/tickets/:id/resolve",
            post(routes::support::resolve),
        )
        .route(
            "/support/tickets/:id/participants",
            post(routes::support::add_people),
        )
        .route(
            "/support/tickets/:id/participants/remove",
            post(routes::support::remove_people),
        )
        .route("/support/badge", get(routes::support::badge))
        .route(
            "/admin/support/tickets",
            get(routes::support::admin_list_handler),
        )
        .route(
            "/admin/support/tickets/:id",
            get(routes::support::admin_get),
        )
        .route(
            "/admin/support/tickets/:id/reply",
            post(routes::support::admin_reply_handler),
        )
        .route(
            "/admin/support/tickets/:id/status",
            post(routes::support::admin_status),
        )
        .route(
            "/admin/support/tickets/:id/participants",
            post(routes::support::admin_add_people),
        )
        .route(
            "/admin/support/tickets/:id/participants/remove",
            post(routes::support::admin_remove_people),
        )
        // Support access: the team lets support in for a window, and a
        // platform admin opens a read-only support view while it is on.
        .route(
            "/support/access",
            get(routes::support_access::get_access)
                .post(routes::support_access::grant_access)
                .delete(routes::support_access::revoke_access),
        )
        .route(
            "/support/view",
            get(routes::support_access::view_status).delete(routes::support_access::exit_view),
        )
        .route(
            "/admin/support/view",
            post(routes::support_access::start_view),
        )
        .route("/search", get(routes::search::search))
        .route("/runs", get(routes::api::list_runs))
        .route("/runs/waits", get(routes::run_waits::list_open_waits))
        // A person, a script or a connected app starts a run on a task in
        // words or a ticket.
        .route("/runs/start", post(routes::run_start::start_run))
        .route("/runs/start/options", get(routes::start_work::options))
        .route("/runs/start/where", get(routes::start_work::run_where))
        // Close a source's duplicate follow-ups (`followup_dedupe`).
        .route("/followups/dedupe", post(routes::followup_dedupe::dedupe))
        .route("/runs/:run_id", get(routes::api::get_run))
        .route("/runs/:run_id/traces", get(routes::api::get_run_traces))
        .route(
            "/runs/:run_id/activity",
            get(routes::run_activity::activity),
        )
        .route("/runs/:run_id/agent-log", get(routes::api::get_agent_log))
        // A cloud run's terminal (streamed from /api/runs/terminal/stream).
        .route(
            "/runs/:run_id/terminal",
            get(routes::run_terminal::terminal),
        )
        .route(
            "/runs/terminal/token",
            post(routes::run_terminal::stream_token),
        )
        .route("/runs/:run_id/openspec", get(routes::api::get_run_openspec))
        .route(
            "/runs/:run_id/outputs",
            get(routes::run_outputs::list_outputs),
        )
        .route(
            "/runs/:run_id/outputs/file",
            get(routes::run_outputs::get_output),
        )
        .route(
            "/runs/:run_id/ui-proof/media",
            get(routes::run_ui_proof::media),
        )
        .route(
            "/runs/:run_id/ui-proof/video",
            post(routes::run_ui_proof::ask_video),
        )
        .route("/runs/:run_id/retry", post(routes::api::retry_run))
        .route("/runs/:run_id/answer", post(routes::run_answer::answer_run))
        .route(
            "/runs/:run_id/messages",
            get(routes::run_messages::get_messages).post(routes::run_messages::post_message),
        )
        .route("/runs/:run_id/reset", post(routes::api::reset_and_rerun))
        .route("/runs/:run_id/re-review", post(routes::api::re_review_run))
        .route("/runs/:run_id/cancel", post(routes::api::cancel_run))
        .route("/runs/:run_id/close", post(routes::run_close::close_run))
        .route("/runs/:run_id/reopen", post(routes::run_close::reopen_run))
        .route(
            "/runs/:run_id/close-superseded",
            post(routes::run_close::close_superseded),
        )
        .route("/runs/close", post(routes::run_close::close_runs))
        .route("/repos", get(routes::api::list_repos))
        .route(
            "/repos/:owner/:name/preview-access",
            get(routes::preview_access::get)
                .put(routes::preview_access::put)
                .delete(routes::preview_access::delete),
        )
        .route(
            "/repos/:owner/:name/expo-proof",
            get(routes::expo_proof::get)
                .put(routes::expo_proof::put)
                .delete(routes::expo_proof::delete),
        )
        .route(
            "/repos/:owner/:name/staging-cms",
            get(routes::staging_cms::get)
                .put(routes::staging_cms::put)
                .delete(routes::staging_cms::delete),
        )
        .route("/repos/sync", post(routes::api::sync_repos))
        .route(
            "/repos/:owner/:name",
            post(routes::api::update_repo).delete(routes::api::delete_repo),
        )
        .route(
            "/repos/:owner/:name/regenerate",
            post(routes::api::regenerate_repo),
        )
        .route("/repos/:owner/:name/role", post(routes::api::set_repo_role))
        .route(
            "/repos/:owner/:name/codegen-env",
            get(routes::api::get_codegen_env).put(routes::api::put_codegen_env),
        )
        .route(
            "/integrations/jira/check",
            get(routes::api::get_jira_integration_check)
                .post(routes::api::validate_jira_integration_payload)
                .delete(routes::api::delete_jira_integration),
        )
        .route(
            "/integrations/jira/secret",
            post(routes::api::generate_jira_secret).delete(routes::api::delete_jira_secret),
        )
        .route(
            "/integrations/jira/config",
            get(routes::api::get_jira_config).put(routes::api::update_jira_config),
        )
        .route(
            "/integrations/jira/projects",
            put(routes::api::update_jira_projects),
        )
        .route(
            "/integrations/jira/projects/fetch",
            get(routes::api::fetch_jira_projects),
        )
        .route(
            "/integrations/jira/events",
            get(routes::api::get_jira_events),
        )
        .route(
            "/integrations/jira/app",
            get(routes::jira_app_status::get_status),
        )
        .route("/stats", get(routes::api::get_stats))
        .route("/stats/history", get(routes::api::get_stats_history))
        .route("/analytics", get(routes::analytics::get_analytics))
        .route("/analytics/merged-prs", get(routes::analytics::merged_prs))
        .route(
            "/analytics/merged-prs.csv",
            get(routes::analytics::merged_prs_csv),
        )
        .route(
            "/analytics/decisions",
            get(routes::decisions::get_decisions),
        )
        .route(
            "/analytics/decisions/export",
            get(routes::decisions::export_decisions),
        )
        // Setup: recommended settings for many repos, applied at once
        .route("/setup", get(routes::repo_setup::home))
        .route("/setup/registry", get(routes::repo_setup::get_registry))
        .route(
            "/setup/runs",
            get(routes::repo_setup::list_runs).post(routes::repo_setup::create_run),
        )
        .route("/setup/runs/:id", get(routes::repo_setup::get_run))
        .route(
            "/setup/runs/:id/decisions",
            put(routes::repo_setup::put_decisions),
        )
        .route("/setup/runs/:id/apply", post(routes::repo_setup::apply_run))
        .route("/setup/runs/:id/undo", post(routes::repo_setup::undo_run))
        .route("/setup/settings", put(routes::repo_setup::put_settings))
        .route("/setup/seen", post(routes::repo_setup::mark_seen))
        .route("/setup/estimate", post(routes::repo_setup::estimate))
        .route(
            "/setup/runs/:id/switch-on",
            post(routes::repo_setup::switch_on),
        )
        .route(
            "/setup/runs/:id/use-recommended",
            post(routes::repo_setup::use_recommended),
        )
        .route(
            "/setup/repos/:owner/:name",
            get(routes::repo_setup::repo_view),
        )
        // Reviewer agent — per-repo config, reviews list/detail, ratings
        .route(
            "/reviewer/org-config",
            get(routes::reviewer::get_org_config).put(routes::reviewer::update_org_config),
        )
        .route(
            "/reviewer/config/:owner/:name",
            get(routes::reviewer::get_config).put(routes::reviewer::update_config),
        )
        // Stale pull request cleanup: settings, the plan and the log
        .route(
            "/reviewer/stale/config",
            get(routes::stale_prs::get_config).put(routes::stale_prs::put_config),
        )
        .route("/reviewer/stale", get(routes::stale_prs::get_activity))
        .route("/reviewer/stale/preview", post(routes::stale_prs::preview))
        .route(
            "/reviewer/stale/keep-open",
            put(routes::stale_prs::put_keep_open),
        )
        // Security fixes: findings, the settings, a check now, the preview
        .route("/security/overview", get(routes::security::overview))
        .route("/security/findings", get(routes::security::list_findings))
        .route("/security/groups", get(routes::security::list_groups))
        .route("/security/insights", get(routes::security::insights))
        .route("/security/findings/:id", get(routes::security::get_finding))
        .route(
            "/security/findings/:id/dismiss",
            post(routes::security::dismiss),
        )
        .route(
            "/security/findings/:id/reopen",
            post(routes::security::reopen),
        )
        .route("/security/scan", post(routes::security::scan))
        .route("/security/fix", post(routes::security::fix))
        .route("/security/fix/plan", post(routes::security::fix_plan))
        .route(
            "/security/config",
            get(routes::security::get_config).put(routes::security::put_config),
        )
        .route("/security/preview", get(routes::security::preview))
        // Infrastructure vulnerabilities: the public AWS feeds
        .route(
            "/security/infrastructure/sources",
            get(routes::infra_security::sources),
        )
        .route(
            "/security/infrastructure/resources",
            get(routes::infra_security::resources),
        )
        .route(
            "/security/infrastructure",
            get(routes::infra_security::findings),
        )
        .route(
            "/security/infrastructure/insights",
            get(routes::infra_security::insights),
        )
        .route(
            "/security/infrastructure/check",
            post(routes::infra_security::check),
        )
        .route(
            "/security/infrastructure/config",
            get(routes::infra_security::get_config).put(routes::infra_security::put_config),
        )
        .route(
            "/security/infrastructure/health-template",
            get(routes::infra_security::health_template),
        )
        .route(
            "/security/infrastructure/findings/:id/fix",
            post(routes::infra_security::fix),
        )
        .route(
            "/security/infrastructure/findings/:id/apply",
            post(routes::infra_security::apply),
        )
        .route(
            "/alert-routes",
            get(routes::alerts::list_routes)
                .put(routes::alerts::put_route)
                .delete(routes::alerts::delete_route),
        )
        .route(
            "/alert-routes/alarms",
            get(routes::alerts::list_topic_alarms),
        )
        .route(
            "/alert-routes/resolve-repo",
            post(routes::alerts::resolve_repo),
        )
        .route(
            "/alert-budget",
            get(routes::alerts::get_budget).put(routes::alerts::put_budget),
        )
        .route(
            "/alert-notify",
            get(routes::alerts::get_notify).put(routes::alerts::put_notify),
        )
        .route("/alert-notify/test", post(routes::alerts::test_notify))
        .route(
            "/updates-notify",
            get(routes::alerts::get_updates_notify).put(routes::alerts::put_updates_notify),
        )
        .route("/notify/test", post(routes::alerts::test_notify))
        .route("/alerts", get(routes::alerts::list_events))
        .route("/alerts/event", get(routes::alerts::get_event))
        .route("/reviewer/reviews", get(routes::reviewer::list_reviews))
        .route("/reviewer/review", get(routes::reviewer::get_review))
        .route("/reviewer/session", get(routes::reviewer::get_session))
        .route("/reviewer/live", get(routes::reviewer::live_prs))
        .route("/prs", get(routes::prs::list_prs))
        .route("/prs/detail", get(routes::prs::get_pr))
        // Keeping a pull request ready to merge, whoever opened it
        .route(
            "/prs/care",
            get(routes::pr_care::get_care).post(routes::pr_care::set_care),
        )
        .route("/prs/risk", get(routes::approval_risk::get_risk))
        .route("/prs/risk/list", get(routes::approval_risk::list))
        .route("/prs/risk/mode", put(routes::approval_risk::put_mode))
        .route("/prs/care/settings", get(routes::pr_care::get_settings))
        .route("/prs/care/mine", put(routes::pr_care::put_mine))
        .route("/prs/care/repo", put(routes::pr_care::put_repo))
        // For you: the session user's own page and settings. No route takes
        // a user; every read and write is the session's.
        .route("/foryou", get(routes::foryou::get_for_you))
        .route("/foryou/stuck", get(routes::foryou::get_stuck))
        .route("/foryou/prefs", put(routes::foryou::put_prefs))
        .route("/foryou/items", post(routes::foryou::mark_item))
        .route("/foryou/suggestions", post(routes::foryou::suggestion_act))
        .route(
            "/foryou/give",
            get(routes::foryou_give::preview).post(routes::foryou_give::give),
        )
        .route("/foryou/give/start", post(routes::give_start::change_start))
        .route("/foryou/plan", get(routes::foryou_plan::plan))
        .route("/foryou/act", post(routes::foryou_signals::act))
        .route("/after-deploy", get(routes::after_deploy::get))
        .route("/after-deploy/ask", post(routes::after_deploy::post))
        .route(
            "/foryou/nudge",
            post(routes::foryou_nudge::nudge).delete(routes::foryou_nudge::undo),
        )
        .route(
            "/foryou/link/jira",
            post(routes::foryou_link::make_code).delete(routes::foryou_link::unlink),
        )
        .route(
            "/foryou/link/jira/not-me",
            post(routes::foryou_link::not_me),
        )
        .route("/foryou/link/jira/search", get(routes::foryou_link::search))
        .route("/foryou/link/jira/pick", post(routes::foryou_link::pick))
        // Navigator: the team's sprint, its order rules, what is stuck. Read and
        // written for the session's team only. The /course paths answer as an
        // alias for one release.
        .route("/navigator", get(routes::course::overview))
        .route("/navigator/item", get(routes::course::item))
        .route("/navigator/boards", get(routes::course::boards))
        // One ticket in full (read only, never a model), and how CoderHelm
        // would do it: made only on a POST, saved and read back after.
        .route("/tickets/:key", get(routes::ticket_details::details))
        .route(
            "/tickets/:key/approach",
            get(routes::ticket_details::approach).post(routes::ticket_details::make_approach),
        )
        // Whether each ticket is ready for work (never a model), the team's
        // ready rules, and the plan a person attached to a ticket.
        .route("/navigator/readiness", get(routes::readiness::sprint))
        .route(
            "/navigator/ready-rules",
            get(routes::readiness::rules).put(routes::readiness::put_rules),
        )
        .route("/tickets/:key/readiness", get(routes::readiness::ticket))
        .route(
            "/tickets/:key/plan",
            get(routes::readiness::plan)
                .post(routes::readiness::attach_plan)
                .delete(routes::readiness::detach_plan)
                // A plan file is read up to 5 MB, sent as base64.
                .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024)),
        )
        .route(
            "/tickets/:key/plan/keep",
            post(routes::readiness::keep_plan),
        )
        .route(
            "/navigator/items/:key/give-back",
            post(routes::give_start::give_back),
        )
        // Give the sprint to CoderHelm: one queue per sprint, its tickets
        // one after the other in Navigator's order.
        .route(
            "/navigator/give-all",
            get(routes::give_queue::status).post(routes::give_queue::start),
        )
        .route(
            "/navigator/give-all/preview",
            get(routes::give_queue::preview),
        )
        .route("/navigator/give-all/pause", post(routes::give_queue::pause))
        .route(
            "/navigator/give-all/resume",
            post(routes::give_queue::resume),
        )
        .route("/navigator/give-all/stop", post(routes::give_queue::stop))
        .route("/navigator/rules", post(routes::course::add_rule))
        .route("/navigator/rules/:id", delete(routes::course::remove_rule))
        .route(
            "/navigator/suggestions/:id/accept",
            post(routes::course::accept),
        )
        .route(
            "/navigator/suggestions/:id/dismiss",
            post(routes::course::dismiss),
        )
        // Planning the sprint (Navigator, and Claude through the MCP tools
        // sprint_get, sprint_propose, sprint_apply and sprint_undo): a
        // preview saves nothing; a change set is saved, shown and undone.
        .route("/navigator/plan", get(routes::sprint_plan_live::plan))
        .route(
            "/navigator/changes",
            post(routes::sprint_plan_live::propose),
        )
        .route(
            "/navigator/changes/:id/apply",
            post(routes::sprint_plan_live::apply),
        )
        .route(
            "/navigator/change-sets/latest",
            get(routes::sprint_plan_live::latest),
        )
        .route(
            "/navigator/change-sets/:id/undo",
            post(routes::sprint_plan_live::undo),
        )
        .route(
            "/navigator/change-sets/:id/send",
            post(routes::sprint_plan_live::send),
        )
        .route(
            "/navigator/change-sets/:id/dismiss",
            post(routes::sprint_plan_live::dismiss),
        )
        .route("/course", get(routes::course::overview))
        .route("/course/item", get(routes::course::item))
        .route("/course/boards", get(routes::course::boards))
        .route("/course/rules", post(routes::course::add_rule))
        .route("/course/rules/:id", delete(routes::course::remove_rule))
        .route(
            "/course/suggestions/:id/accept",
            post(routes::course::accept),
        )
        .route(
            "/course/suggestions/:id/dismiss",
            post(routes::course::dismiss),
        )
        .route("/prs/overview", get(routes::prs_overview::get_overview))
        .route(
            "/prs/settings",
            get(routes::prs_overview::get_settings).put(routes::prs_overview::put_settings),
        )
        .route("/reviewer/open-prs", get(routes::reviewer::open_prs))
        .route(
            "/reviewer/gate",
            get(routes::reviewer::get_gate).post(routes::reviewer::control_gate),
        )
        .route("/reviewer/review/rate", post(routes::reviewer::rate_review))
        .route("/reviewer/re-review", post(routes::reviewer::re_review))
        // What the reviewer learned from the team's pushback
        .route(
            "/reviewer/lessons",
            get(routes::review_lessons::list_lessons).delete(routes::review_lessons::delete_lesson),
        )
        // What CoderHelm learned from outcomes, and the admin controls
        .route("/learning", get(routes::learning::get_learning))
        .route("/learning/health", get(routes::learning::get_health))
        .route("/learning/pin", post(routes::learning::pin_variant))
        .route(
            "/learning/strategies",
            get(routes::learning::get_strategies),
        )
        .route(
            "/learning/strategies/retire",
            post(routes::learning::retire_strategy),
        )
        .route(
            "/learning/strategies/restore",
            post(routes::learning::restore_strategy),
        )
        .route(
            "/learning/strategies/unfreeze",
            post(routes::learning::unfreeze),
        )
        .route("/learning/revert", post(routes::learning::revert_change))
        .route("/learning/restore", post(routes::learning::restore_change))
        .route("/learning/weights", put(routes::learning::put_weights))
        // What became of CoderHelm's pull requests, the coder's lessons
        // with their evidence, and what each reviewer asks for
        .route("/learning/scorecard", get(routes::learning::get_scorecard))
        .route(
            "/learning/lessons",
            get(routes::learning::get_outcome_lessons),
        )
        .route(
            "/learning/reviewers",
            get(routes::learning::get_reviewer_asks),
        )
        .route(
            "/learning/reviewers/forget",
            post(routes::learning::forget_reviewer),
        )
        // Whether CoderHelm may open guide pull requests, per team and repo
        .route(
            "/settings/guide-prs",
            get(routes::learning::get_guide_setting).put(routes::learning::put_guide_setting),
        )
        // The independent judge's setting and the two attempts switch
        .route(
            "/settings/judge",
            get(routes::learning::get_judge_setting).put(routes::learning::put_judge_setting),
        )
        .route(
            "/settings/two-attempts",
            get(routes::learning::get_attempts_setting).put(routes::learning::put_attempts_setting),
        )
        .route(
            "/settings/second-reading",
            get(routes::learning::get_second_reading).put(routes::learning::put_second_reading),
        )
        .route("/releases", get(routes::reviewer::list_releases))
        .route("/releases/send", post(routes::reviewer::send_release))
        .route("/releases/pending", get(routes::reviewer::pending_releases))
        .route("/releases/now", post(routes::reviewer::release_now))
        // Code graph — its own feature (serves the planner, the coder, CI
        // fixes, review replies and the reviewer)
        .route("/graph/repos", get(routes::graph::list_repos))
        .route("/graph/status", get(routes::graph::status))
        .route("/graph/symbol", get(routes::graph::symbol))
        .route("/graph/neighborhood", get(routes::graph::neighborhood))
        .route(
            "/graph/config/:owner/:name",
            put(routes::graph::update_config),
        )
        .route("/graph/rebuild/:owner/:name", post(routes::graph::rebuild))
        // App map: the team's app across its repositories, made with Floorplan
        // (vendor/floorplan) and read through common::app_map.
        .route("/app-map", get(routes::app_map::get_map))
        .route("/app-map/graph", get(routes::app_map::graph))
        .route("/app-map/part", get(routes::app_map::part))
        .route("/app-map/file", get(routes::app_map::file))
        .route("/app-map/screen", get(routes::app_map::screen))
        .route("/app-map/search", get(routes::app_map::search))
        .route("/app-map/usage", get(routes::app_map::usage))
        .route("/app-map/rebuild", post(routes::app_map::rebuild))
        .route(
            "/app-map/settings",
            get(routes::app_map::get_settings).put(routes::app_map::put_settings),
        )
        // GitHub App installation
        .route(
            "/github/link-installation",
            post(routes::github::link_installation),
        )
        .route(
            "/github/installation-status",
            get(routes::github::installation_status),
        )
        .route(
            "/github/release-stale-link",
            post(routes::github::release_stale_link),
        )
        .route(
            "/github/team-choice",
            get(routes::second_team::show).post(routes::second_team::create),
        )
        .route(
            "/notifications",
            get(routes::api::get_notification_prefs).put(routes::api::update_notification_prefs),
        )
        .route(
            "/instructions/global",
            get(routes::api::get_global_instructions).put(routes::api::update_global_instructions),
        )
        .route(
            "/instructions/repo/:owner/:name",
            get(routes::api::get_repo_instructions).put(routes::api::update_repo_instructions),
        )
        // Rules people stated (Chat, apps, reviews): common::team_rules
        .route(
            "/team-rules",
            get(routes::team_rules::list).post(routes::team_rules::add),
        )
        .route(
            "/team-rules/:id",
            axum::routing::patch(routes::team_rules::update).delete(routes::team_rules::remove),
        )
        // Must-rules endpoints
        .route(
            "/rules/global",
            get(routes::api::get_global_rules).put(routes::api::update_global_rules),
        )
        .route(
            "/rules/repo/:owner/:name",
            get(routes::api::get_repo_rules).put(routes::api::update_repo_rules),
        )
        // Voice settings (global + per-repo)
        .route(
            "/voice/global",
            get(routes::api::get_global_voice).put(routes::api::update_global_voice),
        )
        .route(
            "/voice/repo/:owner/:name",
            get(routes::api::get_repo_voice).put(routes::api::update_repo_voice),
        )
        // Agents context (global + per-repo)
        .route(
            "/agents/global",
            get(routes::api::get_global_agents).put(routes::api::update_global_agents),
        )
        .route(
            "/agents/repo/:owner/:name",
            get(routes::api::get_repo_agents).put(routes::api::update_repo_agents),
        )
        // Budget settings
        .route(
            "/settings/budget",
            get(routes::api::get_budget).put(routes::api::update_budget),
        )
        // Workflow settings
        .route(
            "/settings/workflow",
            get(routes::api::get_workflow_settings).put(routes::api::update_workflow_settings),
        )
        // Branch, commit and PR title templates
        .route(
            "/settings/git-conventions",
            get(routes::api::get_git_conventions).put(routes::api::update_git_conventions),
        )
        // Model provider settings
        .route(
            "/settings/model-provider",
            get(routes::api::get_model_provider)
                .put(routes::api::update_model_provider)
                .delete(routes::api::delete_model_provider),
        )
        // Usage
        .route("/usage", get(routes::api::get_usage))
        // Where tokens went, and each feature's daily limit
        .route("/usage/spend", get(routes::usage_where::get_spend))
        .route(
            "/usage/watch",
            axum::routing::put(routes::usage_where::put_watch),
        )
        // The Token limits page's daily limits: the team's, each feature's,
        // features turned off
        .route(
            "/usage/daily-limits",
            get(routes::usage_where::get_daily_limits).put(routes::usage_where::put_daily_limits),
        )
        // Banners
        .route("/banners", get(routes::banners::list_banners))
        // The dashboard's render crashes and unhandled rejections, logged
        // as "Dashboard error" (no personal data, rate limited)
        .route("/client-errors", post(routes::client_errors::report))
        // Account management
        .route("/account/reset", post(routes::api::reset_account))
        // User management
        .route("/users", get(routes::users::list_users))
        .route("/users/permissions", get(routes::users::get_permissions))
        // Custom roles: anyone sees them; built-in admins and owners manage them
        .route(
            "/roles",
            get(routes::roles::list_roles).post(routes::roles::create_role),
        )
        .route("/roles/audit", get(routes::roles::list_audit))
        // Team API keys: admins make, list and revoke them (dashboard only)
        .route(
            "/api-keys",
            get(routes::api_keys::list).post(routes::api_keys::create),
        )
        .route("/api-keys/:key_id", delete(routes::api_keys::revoke))
        // Connecting apps to CoderHelm's MCP server: the consent page, and
        // the apps people connected (routes::mcp_oauth).
        .route(
            "/mcp/authorize/describe",
            post(routes::mcp_oauth::describe_request),
        )
        .route("/mcp/authorize", post(routes::mcp_oauth::decide_request))
        .route("/mcp/connections", get(routes::mcp_oauth::list_connections))
        .route(
            "/mcp/connections/:grant_id",
            delete(routes::mcp_oauth::revoke_connection),
        )
        .route(
            "/roles/:role_id",
            put(routes::roles::update_role).delete(routes::roles::delete_role),
        )
        .route("/users/invite", post(routes::users::invite_user))
        .route(
            "/users/setup-emails",
            post(routes::users::send_setup_emails_all),
        )
        .route("/users/:user_id/role", put(routes::users::update_role))
        .route("/users/:user_id/resend", post(routes::users::resend_invite))
        .route(
            "/users/:user_id/setup-email",
            post(routes::users::send_setup_email),
        )
        .route(
            "/users/:user_id/link-github",
            post(routes::users::link_github),
        )
        .route("/users/:user_id", delete(routes::users::remove_user))
        .route("/users/password", put(routes::users::change_password))
        .route("/users/mfa/setup", post(routes::users::mfa_setup))
        .route("/users/mfa/verify", post(routes::users::mfa_verify_setup))
        .route("/users/mfa", delete(routes::users::mfa_disable))
        .route("/users/2fa", get(routes::sign_in::my_status))
        .route("/users/2fa/app/setup", post(routes::sign_in::app_setup))
        .route("/users/2fa/app/verify", post(routes::sign_in::app_verify))
        .route("/users/2fa/app", delete(routes::sign_in::app_disable))
        .route(
            "/users/2fa/replace/start",
            post(routes::sign_in::replace_start),
        )
        .route(
            "/users/2fa/replace/verify",
            post(routes::sign_in::replace_verify),
        )
        .route(
            "/users/:user_id/2fa/reset",
            post(routes::sign_in::reset_two_factor),
        )
        .route(
            "/sign-in/okta",
            get(routes::oidc_signin::okta_get)
                .put(routes::oidc_signin::okta_toggle)
                .delete(routes::oidc_signin::okta_delete),
        )
        .route("/sign-in/okta/test", post(routes::oidc_signin::okta_test))
        .route("/sign-in/okta/save", post(routes::oidc_signin::okta_save))
        .route(
            "/sign-in/okta/domains/verify",
            post(routes::oidc_signin::okta_verify_domains),
        )
        .route(
            "/sign-in/okta/domains/:domain",
            delete(routes::oidc_signin::okta_release_domain),
        )
        .route(
            "/users/okta/link",
            get(routes::oidc_signin::link_status)
                .post(routes::oidc_signin::link_start)
                .delete(routes::oidc_signin::link_remove),
        )
        .route(
            "/sign-in/okta/draft",
            delete(routes::oidc_signin::okta_discard_draft),
        )
        // The team's own Microsoft Entra tenant (routes::entra_sso).
        .route(
            "/sign-in/microsoft",
            get(routes::entra_sso::get_setup)
                .put(routes::entra_sso::save_setup)
                .delete(routes::entra_sso::delete_setup),
        )
        .route(
            "/sign-in/microsoft/test",
            post(routes::entra_sso::test_link),
        )
        .route(
            "/sign-in/microsoft/enabled",
            put(routes::entra_sso::set_enabled),
        )
        // The team's own Microsoft Entra app (routes::entra_app).
        .route(
            "/sign-in/microsoft/app",
            get(routes::entra_app::app_get).delete(routes::entra_app::app_delete),
        )
        .route(
            "/sign-in/microsoft/app/test",
            post(routes::entra_app::app_test),
        )
        .route(
            "/sign-in/microsoft/app/save",
            post(routes::entra_app::app_save),
        )
        .route(
            "/sign-in/microsoft/app/draft",
            delete(routes::entra_app::app_discard_draft),
        )
        .route(
            "/users/microsoft/link",
            get(routes::entra_sso::link_status)
                .post(routes::entra_sso::link_start)
                .delete(routes::entra_sso::link_remove),
        )
        // One-time claim links for members not linked to the required
        // provider (routes::sso_claim).
        .route("/sign-in/claims", post(routes::sso_claim::issue))
        .route(
            "/sign-in/claims/:user_id",
            delete(routes::sso_claim::revoke),
        )
        .route(
            "/sign-in",
            get(routes::sign_in::get_settings).put(routes::sign_in::update_settings),
        )
        // Voyages: a plan grown up (routes::voyages)
        .route(
            "/voyages",
            get(routes::voyages::list_voyages).post(routes::voyages::create_voyage),
        )
        .route("/voyages/templates", get(routes::voyages::list_templates))
        .route("/voyages/capacity", get(routes::voyages::capacity))
        .route("/voyages/people", get(routes::voyages::list_people))
        .route(
            "/voyages/:voyage_id/assignment",
            post(routes::voyages::answer_assignment),
        )
        .route("/voyages/priority", put(routes::voyages::set_priority))
        .route("/voyages/:voyage_id", get(routes::voyages::get_voyage))
        .route(
            "/voyages/:voyage_id/items",
            get(routes::voyages::list_items),
        )
        .route("/voyages/:voyage_id/say", post(routes::voyages::say))
        .route("/voyages/:voyage_id/answer", post(routes::voyages::answer))
        .route(
            "/voyages/:voyage_id/sources",
            get(routes::voyages::list_sources).post(routes::voyages::add_source),
        )
        .route(
            "/voyages/:voyage_id/sources/upload",
            post(routes::voyages::upload_source),
        )
        .route(
            "/voyages/:voyage_id/sources/:source_id",
            delete(routes::voyages::remove_source),
        )
        .route(
            "/voyages/:voyage_id/sources/:source_id/uploaded",
            post(routes::voyages::source_uploaded),
        )
        .route("/voyages/:voyage_id/read", post(routes::voyages::read))
        .route(
            "/voyages/:voyage_id/problems",
            post(routes::voyages::resolve_problem),
        )
        .route(
            "/voyages/:voyage_id/breakdown",
            post(routes::voyages::edit_breakdown),
        )
        .route(
            "/voyages/:voyage_id/create",
            post(routes::voyages::create_tickets),
        )
        .route(
            "/voyages/:voyage_id/settings",
            put(routes::voyages::update_settings),
        )
        .route(
            "/voyages/:voyage_id/owner",
            put(routes::voyages::change_owner),
        )
        .route(
            "/voyages/:voyage_id/run-on",
            put(routes::voyages::set_run_on),
        )
        .route(
            "/voyages/:voyage_id/handover",
            post(routes::voyages::preview_handover),
        )
        .route(
            "/voyages/:voyage_id/tracker",
            post(routes::voyages::switch_tracker),
        )
        .route(
            "/voyages/:voyage_id/epic-sync",
            post(routes::voyages::epic_sync),
        )
        .route(
            "/voyages/:voyage_id/approval",
            get(routes::voyages::get_approval),
        )
        .route(
            "/voyages/:voyage_id/approve",
            post(routes::voyages::approve),
        )
        .route("/voyages/:voyage_id/pause", post(routes::voyages::pause))
        .route("/voyages/:voyage_id/resume", post(routes::voyages::resume))
        .route("/voyages/:voyage_id/start", post(routes::voyages::start))
        .route(
            "/voyages/:voyage_id/start-next",
            post(routes::voyages::start_next),
        )
        .route(
            "/voyages/:voyage_id/archive",
            post(routes::voyages::archive),
        )
        .route(
            "/voyages/:voyage_id/abandon",
            post(routes::voyages::abandon),
        )
        .route(
            "/voyages/:voyage_id/health",
            post(routes::voyages::set_health),
        )
        .route(
            "/voyages/:voyage_id/decisions",
            get(routes::voyages::list_decisions),
        )
        .route(
            "/voyages/:voyage_id/items/:item_id",
            get(routes::voyages::get_item),
        )
        .route(
            "/voyages/:voyage_id/items/:item_id/replan",
            get(routes::voyages::get_replan).post(routes::voyages::replan),
        )
        .route(
            "/voyages/:voyage_id/items/:item_id/act",
            post(routes::voyages::act),
        )
        // Plan endpoints
        .route(
            "/plans",
            get(routes::plans::list_plans).post(routes::plans::create_plan),
        )
        // Knowledge bases (admins manage; readers see what their role may read)
        .route(
            "/knowledge",
            get(routes::knowledge::list_bases).post(routes::knowledge::create_base),
        )
        .route("/knowledge/bedrock", get(routes::knowledge::bedrock_bases))
        // The six built-in bases and share links (routes::knowledge_builtin).
        .route("/knowledge/builtin", get(routes::knowledge_builtin::list))
        .route(
            "/knowledge/builtin/:key",
            put(routes::knowledge_builtin::update),
        )
        .route(
            "/knowledge/builtin/:key/search",
            get(routes::knowledge_builtin::search),
        )
        .route(
            "/knowledge/readers",
            put(routes::knowledge_builtin::set_readers),
        )
        .route("/share", post(routes::knowledge_builtin::create_share))
        .route(
            "/share/:id",
            get(routes::knowledge_builtin::get_share)
                .delete(routes::knowledge_builtin::delete_share),
        )
        // Using the team's knowledge from Amazon Bedrock (routes::knowledge_bedrock).
        .route(
            "/knowledge/keys",
            get(routes::knowledge_bedrock::list_keys).post(routes::knowledge_bedrock::create_key),
        )
        .route(
            "/knowledge/keys/:key_id",
            delete(routes::knowledge_bedrock::revoke_key),
        )
        .route(
            "/knowledge/bedrock-sync",
            get(routes::knowledge_bedrock::get_sync).put(routes::knowledge_bedrock::save_sync),
        )
        .route(
            "/knowledge/bedrock-sync/run",
            post(routes::knowledge_bedrock::run_sync),
        )
        .route(
            "/knowledge/bedrock-sync/template",
            get(routes::knowledge_bedrock::export_template),
        )
        .route(
            "/knowledge/bedrock-sync/setup",
            post(routes::knowledge_bedrock::start_setup)
                .delete(routes::knowledge_bedrock::cancel_setup),
        )
        .route(
            "/knowledge/bedrock/import",
            get(routes::knowledge::bedrock_import),
        )
        .route(
            "/knowledge/search-tools",
            get(routes::knowledge::search_tools),
        )
        .route(
            "/knowledge/:kb_id/archives",
            post(routes::knowledge::start_archive),
        )
        .route(
            "/knowledge/:kb_id/archives/:source_id/uploaded",
            post(routes::knowledge::finish_archive),
        )
        .route(
            "/knowledge/:kb_id",
            get(routes::knowledge::get_base)
                .put(routes::knowledge::update_base)
                .delete(routes::knowledge::delete_base),
        )
        .route(
            "/knowledge/:kb_id/check",
            post(routes::knowledge::check_connection),
        )
        .route(
            "/knowledge/:kb_id/items",
            get(routes::knowledge::list_items),
        )
        .route("/knowledge/:kb_id/runs", get(routes::knowledge::list_runs))
        .route(
            "/knowledge/:kb_id/search",
            post(routes::knowledge_ask::search_base),
        )
        .route(
            "/knowledge/:kb_id/suggestions",
            get(routes::knowledge_ask::suggestions),
        )
        .route("/knowledge/:kb_id/usage", get(routes::knowledge_ask::usage))
        .route(
            "/knowledge/:kb_id/files",
            post(routes::knowledge::start_upload),
        )
        .route(
            "/knowledge/:kb_id/files/:file_id/uploaded",
            post(routes::knowledge::finish_upload),
        )
        .route(
            "/knowledge/:kb_id/files/:file_id",
            delete(routes::knowledge::delete_file),
        )
        // Knowledge sources (connected apps that stay in sync).
        .route(
            "/knowledge/connectors",
            get(routes::knowledge_sources::connectors),
        )
        .route(
            "/knowledge/connectors/:kind",
            delete(routes::knowledge_sources::disconnect),
        )
        .route(
            "/knowledge/connectors/:kind/connect",
            post(routes::knowledge_sources::connect),
        )
        .route(
            "/knowledge/connectors/:kind/signin",
            post(routes::knowledge_sources::signin),
        )
        .route(
            "/knowledge/connectors/:kind/token",
            post(routes::knowledge_tokens::save_token),
        )
        .route(
            "/knowledge/connectors/:kind/browse",
            get(routes::knowledge_sources::browse),
        )
        .route(
            "/knowledge/:kb_id/sources",
            get(routes::knowledge::poll_sources).post(routes::knowledge_sources::create_source),
        )
        .route(
            "/knowledge/:kb_id/sources/:source_id",
            put(routes::knowledge_sources::update_source)
                .delete(routes::knowledge_sources::delete_source),
        )
        .route(
            "/knowledge/:kb_id/sources/:source_id/sync",
            post(routes::knowledge_sources::sync_source),
        )
        .route(
            "/knowledge/:kb_id/sources/:source_id/signin",
            post(routes::knowledge_sources::source_signin),
        )
        .route(
            "/knowledge/:kb_id/sources/:source_id/retry",
            post(routes::knowledge_sources::retry_items),
        )
        .route(
            "/knowledge/:kb_id/sources/:source_id/connection",
            get(routes::knowledge_sources::source_connection),
        )
        .route(
            "/knowledge/:kb_id/sources/:source_id/approve",
            post(routes::knowledge_sources::approve_source),
        )
        .route(
            "/knowledge/settings",
            get(routes::knowledge_sources::get_settings)
                .put(routes::knowledge_sources::put_settings),
        )
        .route(
            "/chat/web-hosts",
            get(routes::chat_web::get_hosts).put(routes::chat_web::put_hosts),
        )
        // The company brain chat (asking streams from /api/brain/stream)
        .route("/brain/threads", get(routes::brain::list_threads))
        .route("/brain/threads/delete", post(routes::brain::delete_threads))
        .route(
            "/brain/threads/:thread_id",
            get(routes::brain::get_thread)
                .put(routes::brain::update_thread)
                .delete(routes::brain::delete_thread),
        )
        .route(
            "/brain/threads/:thread_id/messages/:seq/feedback",
            put(routes::brain::rate_message),
        )
        .route("/brain/sources", get(routes::brain::sources))
        .route("/brain/starters", get(routes::brain::starters))
        .route("/brain/token", post(routes::brain::stream_token))
        .route("/brain/attachments", post(routes::brain::create_attachment))
        .route("/plans/chat", post(routes::plans::plan_chat))
        .route("/plans/chat/rating", post(routes::plans::rate_chat_answer))
        .route("/plans/chat/token", post(routes::plans::stream_token))
        // Template endpoints (must be before /plans/:plan_id to avoid wildcard capture)
        .route(
            "/plans/templates",
            get(routes::plans::list_templates).post(routes::plans::create_template),
        )
        .route(
            "/plans/templates/from-plan/:plan_id",
            post(routes::plans::create_template_from_plan),
        )
        .route(
            "/plans/templates/:template_id",
            get(routes::plans::get_template).delete(routes::plans::delete_template),
        )
        .route(
            "/plans/templates/:template_id/use",
            post(routes::plans::use_template),
        )
        .route(
            "/plans/:plan_id/voyage",
            post(routes::voyages::turn_plan_into_voyage),
        )
        .route(
            "/plans/:plan_id",
            get(routes::plans::get_plan)
                .put(routes::plans::update_plan)
                .delete(routes::plans::delete_plan),
        )
        .route("/plans/:plan_id/tasks", post(routes::plans::add_task))
        .route(
            "/plans/:plan_id/tasks/:task_id",
            put(routes::plans::update_task).delete(routes::plans::delete_task),
        )
        .route(
            "/plans/:plan_id/tasks/:task_id/approve",
            post(routes::plans::approve_task),
        )
        .route(
            "/plans/:plan_id/tasks/:task_id/reject",
            post(routes::plans::reject_task),
        )
        .route("/plans/:plan_id/execute", post(routes::plans::execute_plan))
        .route(
            "/plans/:plan_id/tasks/:task_id/force-run",
            post(routes::plans::force_run_task),
        )
        .route(
            "/plans/:plan_id/approve-and-execute",
            post(routes::plans::approve_all_and_execute),
        )
        .route(
            "/plans/:plan_id/openspec",
            get(routes::plans::get_plan_openspec),
        )
        .route(
            "/plans/:plan_id/openspec/generate",
            post(routes::plans::generate_plan_openspec),
        )
        .route(
            "/infrastructure",
            get(routes::infrastructure::get_infrastructure),
        )
        .route(
            "/infrastructure/refresh",
            post(routes::infrastructure::refresh_infrastructure),
        )
        .route(
            "/infrastructure/repo/:owner/:name",
            get(routes::infrastructure::get_repo_infrastructure),
        )
        .route(
            "/infrastructure/repo/:owner/:name/refresh",
            post(routes::infrastructure::refresh_repo_infrastructure),
        )
        // AWS Connections (Log Analyzer)
        .route(
            "/aws-connections",
            get(routes::log_analyzer::list_connections)
                .post(routes::log_analyzer::create_connection),
        )
        .route(
            "/aws-connections/cfn-url",
            get(routes::log_analyzer::get_cfn_url),
        )
        .route(
            "/aws-connections/template",
            get(routes::log_analyzer::download_template),
        )
        .route(
            "/aws-connections/:id",
            put(routes::log_analyzer::update_connection)
                .delete(routes::log_analyzer::delete_connection),
        )
        .route(
            "/aws-connections/:id/test",
            post(routes::log_analyzer::test_connection),
        )
        .route(
            "/aws-connections/:id/log-groups",
            get(routes::log_analyzer::discover_log_groups),
        )
        .route(
            "/aws-connections/:id/abilities",
            put(routes::integrations::set_aws_abilities),
        )
        .route(
            "/aws-connections/:id/abilities/check",
            post(routes::integrations::check_aws),
        )
        .route(
            "/aws-connections/:id/permissions/check",
            post(routes::integrations::check_aws_permissions),
        )
        // AWS access: read-only scopes chosen on the AWS data source
        .route(
            "/aws-connections/:id/access",
            get(routes::aws_access::get_access).put(routes::aws_access::put_access),
        )
        .route(
            "/aws-connections/:id/access/check",
            post(routes::aws_access::check_access),
        )
        .route("/aws-access/validate", post(routes::aws_access::validate))
        .route("/aws-access/catalog", get(routes::aws_access::catalog))
        .route("/integrations", get(routes::integrations::list))
        // Recommendations
        .route(
            "/recommendations",
            get(routes::log_analyzer::list_recommendations),
        )
        .route(
            "/recommendations/notify",
            get(routes::log_analyzer::get_rec_notify).put(routes::log_analyzer::put_rec_notify),
        )
        .route(
            "/recommendations/:id/plan",
            post(routes::log_analyzer::create_plan_from_recommendation),
        )
        .route(
            "/recommendations/:id/dismiss",
            post(routes::log_analyzer::dismiss_recommendation),
        )
        // Logs: the log analyzer's findings and the fix runs started from them
        .route("/log-findings", get(routes::log_findings::list_findings))
        .route(
            "/log-findings/autofix",
            get(routes::log_findings::get_autofix).put(routes::log_findings::put_autofix),
        )
        .route(
            "/log-findings/:id/samples",
            get(routes::log_findings::get_samples),
        )
        .route(
            "/log-findings/:id/fix",
            post(routes::log_findings::create_fix),
        )
        .route(
            "/log-findings/:id/repo",
            get(routes::log_findings::get_repo),
        )
        .route(
            "/log-findings/:id/ignore",
            post(routes::log_findings::ignore_finding),
        )
        .route(
            "/log-findings/:id/acknowledge",
            post(routes::log_findings::acknowledge_finding),
        )
        .route(
            "/log-findings/:id/reopen",
            post(routes::log_findings::reopen_finding),
        )
        // MCP Servers
        // Plugin packages (the MCP servers keep /plugins, /plugins/catalog
        // and /plugins/:id/... for the Connections page).
        .route(
            "/plugins/flag",
            get(routes::plugin_pkgs::get_flag).put(routes::plugin_pkgs::put_flag),
        )
        .route(
            "/plugins/settings",
            get(routes::plugin_pkgs::get_settings).put(routes::plugin_pkgs::put_settings),
        )
        .route(
            "/plugins/sources",
            get(routes::plugin_pkgs::list_sources).post(routes::plugin_pkgs::add_source),
        )
        .route(
            "/plugins/sources/:id/sync",
            post(routes::plugin_pkgs::sync_source),
        )
        .route(
            "/plugins/sources/:id",
            delete(routes::plugin_pkgs::remove_source),
        )
        .route("/plugins/available", get(routes::plugin_pkgs::available))
        .route(
            "/plugins/install",
            post(routes::plugin_pkgs::install_plugin),
        )
        .route(
            "/plugins/installed",
            get(routes::plugin_pkgs::list_installed),
        )
        .route(
            "/plugins/installed/:id",
            get(routes::plugin_pkgs::get_installed).delete(routes::plugin_pkgs::uninstall),
        )
        .route(
            "/plugins/installed/:id/approve",
            post(routes::plugin_pkgs::approve_pending),
        )
        .route(
            "/plugins/installed/:id/decline",
            post(routes::plugin_pkgs::decline_pending),
        )
        .route(
            "/plugins/installed/:id/options",
            put(routes::plugin_pkgs::set_options),
        )
        .route(
            "/plugins/installed/:id/rollback",
            post(routes::plugin_pkgs::rollback),
        )
        .route(
            "/plugins/installed/:id/sync",
            post(routes::plugin_pkgs::sync_plugin),
        )
        .route(
            "/plugins/installed/:id/settings",
            put(routes::plugin_pkgs::set_plugin_settings),
        )
        .route(
            "/plugins/installed/:id/limit",
            put(routes::plugin_pkgs::set_limit),
        )
        .route(
            "/plugins/installed/:id/approvers",
            put(routes::plugin_pkgs::set_approvers),
        )
        .route(
            "/plugins/installed/:id/enabled",
            put(routes::plugin_pkgs::set_enabled),
        )
        .route(
            "/plugins/installed/:id/runs",
            post(routes::plugin_pkgs::start_run),
        )
        .route("/plugins/runs", get(routes::plugin_pkgs::list_runs))
        .route("/plugins/runs/:run_id", get(routes::plugin_pkgs::get_run))
        .route("/plugins/drafts", get(routes::plugin_pkgs::list_drafts))
        .route(
            "/plugins/drafts/:id",
            get(routes::plugin_pkgs::get_draft).put(routes::plugin_pkgs::edit_draft),
        )
        .route(
            "/plugins/drafts/:id/submit",
            post(routes::plugin_pkgs::submit_draft),
        )
        .route(
            "/plugins/drafts/:id/approve",
            post(routes::plugin_pkgs::approve_draft),
        )
        .route(
            "/plugins/drafts/:id/reject",
            post(routes::plugin_pkgs::reject_draft),
        )
        .route(
            "/plugins/drafts/:id/stop",
            post(routes::plugin_pkgs::stop_draft),
        )
        .route(
            "/plugins/drafts/:id/cancel",
            post(routes::plugin_pkgs::cancel_draft),
        )
        .route(
            "/plugins/brain-sources",
            get(routes::plugin_pkgs::brain_sources),
        )
        .route("/audit", get(routes::plugin_pkgs::audit_log))
        .route("/plugins/catalog", get(routes::plugins::list_catalog))
        .route("/plugins", get(routes::plugins::list_enabled))
        .route("/plugins/:id/enable", post(routes::plugins::enable_plugin))
        .route("/plugins/:id", delete(routes::plugins::disable_plugin))
        .route(
            "/plugins/:id/credentials",
            put(routes::plugins::update_credentials),
        )
        .route("/plugins/:id/prompt", put(routes::plugins::update_prompt))
        .route("/plugins/:id/test", post(routes::plugins::test_connection))
        // Remote MCP servers: by address, OAuth or a key, tools allowed one by one
        .route(
            "/mcp-servers",
            get(routes::mcp_servers::list).post(routes::mcp_servers::create),
        )
        .route(
            "/mcp-servers/detect",
            post(routes::mcp_servers::detect_auth),
        )
        .route(
            "/mcp-servers/oauth/callback",
            post(routes::mcp_servers::oauth_callback),
        )
        .route(
            "/mcp-servers/:id",
            get(routes::mcp_servers::get_one).delete(routes::mcp_servers::remove),
        )
        .route(
            "/mcp-servers/:id/connect",
            post(routes::mcp_servers::connect),
        )
        .route(
            "/mcp-servers/:id/sign-in",
            delete(routes::mcp_servers::cancel_sign_in),
        )
        .route(
            "/mcp-servers/:id/connection",
            delete(routes::mcp_servers::disconnect),
        )
        .route(
            "/mcp-servers/apps/:catalog_id",
            put(routes::mcp_servers::save_own_app),
        )
        .route(
            "/mcp-servers/apps/:catalog_id/coderhelm",
            post(routes::mcp_servers::connect_coderhelm_app),
        )
        .route(
            "/mcp-servers/:id/client",
            put(routes::mcp_servers::set_client),
        )
        .route("/mcp-servers/:id/key", put(routes::mcp_servers::set_key))
        .route(
            "/mcp-servers/:id/tools",
            put(routes::mcp_servers::set_tools),
        )
        .route(
            "/mcp-servers/:id/approve",
            post(routes::mcp_servers::approve),
        )
        .route("/mcp-servers/:id/check", post(routes::mcp_servers::check))
        .route(
            "/mcp-servers/:id/prompt",
            put(routes::mcp_servers::set_prompt),
        )
        .route(
            "/mcp-servers/:id/activity",
            get(routes::mcp_servers::activity),
        )
        // Data sources (read-only lookups for the reviewer)
        .route(
            "/tools",
            get(routes::tools::list).post(routes::tools::create),
        )
        .route("/tools/validate", post(routes::tools::check))
        .route("/tools/asks", get(routes::tools::asks))
        .route("/tools/asks/:id", post(routes::tools::decide))
        .route(
            "/tools/:name",
            get(routes::tools::get)
                .put(routes::tools::update)
                .delete(routes::tools::remove),
        )
        .route("/tools/:name/approve", post(routes::tools::approve))
        .route("/tools/:name/preview", post(routes::tools::preview))
        // Skills read from a connected repository (text only, never run)
        .route("/skills", get(routes::skills::list))
        .route("/skills/repos", post(routes::skills::connect))
        .route(
            "/skills/repos/:owner/:name",
            delete(routes::skills::disconnect),
        )
        .route(
            "/skills/repos/:owner/:name/sync",
            post(routes::skills::sync),
        )
        .route(
            "/skills/item",
            get(routes::skills::item).put(routes::skills::set_enabled),
        )
        .route(
            "/skills/asks",
            get(routes::skills::asks).post(routes::skills::try_agent),
        )
        .route("/skills/stats", get(routes::skills::stats))
        .route("/skills/recheck", post(routes::skills::recheck))
        .route("/skills/always", put(routes::skills::set_always_apply))
        .route("/skills/reviews", put(routes::skills::set_reviews))
        .route(
            "/skills/translated",
            put(routes::skills::set_use_translated),
        )
        .route("/skills/activity", get(routes::skills::activity))
        .route("/skills/used", get(routes::skills::used))
        .route(
            "/skill-runs",
            get(routes::skill_runs::list).post(routes::skill_runs::create),
        )
        .route("/skill-runs/options", get(routes::skill_runs::options))
        .route("/skill-runs/resolve", post(routes::skill_runs::resolve))
        .route("/skill-runs/resolve/:id", get(routes::skill_runs::resolved))
        .route(
            "/skill-runs/:id",
            put(routes::skill_runs::update).delete(routes::skill_runs::remove),
        )
        .route("/skill-runs/:id/run", post(routes::skill_runs::run_now))
        .route("/skill-runs/:id/runs", get(routes::skill_runs::runs))
        .route(
            "/auto-tasks",
            get(routes::auto_tasks::list).post(routes::auto_tasks::create),
        )
        .route("/auto-tasks/switch", put(routes::auto_tasks::set_switch))
        .route(
            "/auto-tasks/:id",
            put(routes::auto_tasks::update).delete(routes::auto_tasks::remove),
        )
        .route("/auto-tasks/:id/on", post(routes::auto_tasks::set_on))
        .route("/auto-tasks/:id/test", post(routes::auto_tasks::test))
        .route(
            "/auto-tasks/:id/secret",
            post(routes::auto_tasks::new_secret),
        )
        .route("/auto-tasks/:id/history", get(routes::auto_tasks::history))
        .route("/activity/summary", get(routes::activity::summary))
        .route("/data-sources", get(routes::data_sources::list))
        .route("/connectors", get(routes::connectors::list))
        .route("/connectors/aws-check", get(routes::connectors::aws_check))
        .route(
            "/connectors/:kind",
            put(routes::connectors::save).delete(routes::connectors::remove),
        )
        .route("/connectors/:kind/test", post(routes::connectors::test))
        .route(
            "/data-sources/activity",
            get(routes::data_sources::activity),
        )
        .route("/data-sources/api/probe", post(routes::data_sources::probe))
        .route("/data-sources/api/check", post(routes::data_sources::check))
        .route("/data-sources/api", post(routes::data_sources::create))
        .route(
            "/data-sources/rest",
            post(routes::data_sources::create_rest),
        )
        .route(
            "/data-sources/search",
            post(routes::data_sources::create_search),
        )
        .route(
            "/data-sources/aws/setup",
            get(routes::data_sources::aws_setup),
        )
        .route(
            "/data-sources/aws/connect",
            post(routes::data_sources::aws_connect),
        )
        .route(
            "/data-sources/logs",
            post(routes::data_sources::create_logs),
        )
        .route(
            "/data-sources/database",
            post(routes::data_sources::create_database),
        )
        .route(
            "/data-sources/:id",
            put(routes::data_sources::update).delete(routes::data_sources::remove),
        )
        .route(
            "/data-sources/:id/key",
            post(routes::data_sources::replace_key),
        )
        .route("/data-sources/:id/test", post(routes::data_sources::test))
        .route(
            "/data-sources/private-networks",
            get(routes::data_sources::private_networks),
        )
        .route(
            "/data-sources/:id/private-network",
            get(routes::data_sources::private_network_plan),
        )
        .route(
            "/data-sources/:id/samples",
            get(routes::data_sources::samples),
        )
        .route(
            "/data-sources/:id/try",
            post(routes::data_sources::try_lookup),
        )
        .route(
            "/data-sources/:id/hidden-suggestions",
            get(routes::data_sources::hidden_suggestions)
                .post(routes::data_sources::decide_hidden_suggestions),
        )
        // E2E test intelligence
        .route(
            "/tests/settings",
            get(routes::tests::get_settings).put(routes::tests::put_settings),
        )
        .route("/tests/summary", get(routes::tests::summary))
        .route("/tests/runs", get(routes::tests::list_runs))
        .route("/tests/runs/:run_key", get(routes::tests::get_run))
        .route("/tests/failure-groups", get(routes::tests::failure_groups))
        .route("/tests/coverage", get(routes::tests::coverage))
        .route(
            "/tests/recommendations/:id/accept",
            post(routes::tests::accept_recommendation),
        )
        .route(
            "/tests/recommendations/:id/dismiss",
            post(routes::tests::dismiss_recommendation),
        )
        .route(
            "/tests/recommendations/dismiss",
            post(routes::tests::dismiss_recommendations),
        )
        .route("/tests/setup", get(routes::tests_setup::status))
        .route("/tests/setup/preview", post(routes::tests_setup::preview))
        .route("/tests/setup/pr", post(routes::tests_setup::open_pr))
        .route("/tests", get(routes::tests::list_tests))
        .route("/tests/:id", get(routes::tests::get_test))
        .route("/tests/:id/quarantine", post(routes::tests::quarantine))
        .route("/tests/:id/pin", post(routes::tests::pin))
        .route("/tests/:id/fix", post(routes::tests::fix))
        .route("/tests/:id/remove", post(routes::tests::remove))
        // Memory browser
        .route(
            "/memories",
            get(routes::memory::list_memories).post(routes::memory::create_memory),
        )
        .route("/memories/agents", get(routes::memory::agent_profiles))
        // Proposals from local runs: the Memory page's review list.
        .route(
            "/memories/proposals",
            get(routes::memory_proposals::list_proposals).post(routes::memory_proposals::propose),
        )
        .route(
            "/memories/proposals/:id/keep",
            post(routes::memory_proposals::keep_proposal),
        )
        .route(
            "/memories/proposals/:id/dismiss",
            post(routes::memory_proposals::dismiss_proposal),
        )
        // Agent permissions: rules, presets, switches, pause, sandbox lists,
        // the "test a call" box, approval cards and sign-in prompts.
        .route(
            "/agents/policy",
            get(routes::agent_policy::get_policy).put(routes::agent_policy::save_settings),
        )
        .route("/agents/policy/rules", post(routes::agent_policy::add_rule))
        .route(
            "/agents/policy/rules/:id",
            delete(routes::agent_policy::remove_rule),
        )
        .route(
            "/agents/policy/preset",
            post(routes::agent_policy::apply_preset),
        )
        .route(
            "/agents/policy/switches",
            put(routes::agent_policy::set_switch),
        )
        .route(
            "/agents/policy/commands",
            put(routes::agent_policy::set_commands),
        )
        .route(
            "/agents/policy/suggestions",
            post(routes::agent_policy::decide_suggestion),
        )
        .route("/agents/policy/test", post(routes::agent_policy::test_call))
        .route(
            "/agents/pause",
            post(routes::agent_policy::pause_all).delete(routes::agent_policy::resume_all),
        )
        .route(
            "/agents/approvals",
            get(routes::agent_policy::list_approvals),
        )
        .route(
            "/agents/approvals/:id",
            get(routes::agent_policy::get_approval),
        )
        .route(
            "/agents/approvals/:id/decide",
            post(routes::agent_policy::decide),
        )
        .route("/agents/activity", get(routes::agent_policy::activity))
        .route(
            "/agents/sign-in/decline",
            post(routes::agent_policy::decline_sign_in),
        )
        .route("/memories/preview", post(routes::memory::preview_recall))
        .route("/memories/stats", get(routes::memory::memory_stats))
        .route(
            "/memories/:memory_id",
            delete(routes::memory::delete_memory).put(routes::memory::update_memory),
        )
        // Billing (hosted only; spec 15.1): billing.view reads, the rest
        // billing.manage (permissions::CAPABILITIES).
        .route("/billing/config", get(routes::billing::get_config))
        .route("/billing/summary", get(routes::billing::get_summary))
        .route("/billing/usage", get(routes::billing::get_usage))
        .route("/billing/status", get(routes::billing::get_status))
        .route("/billing/preview", post(routes::billing::preview))
        .route("/billing/subscribe", post(routes::billing::subscribe))
        .route(
            "/billing/subscribe/confirm",
            post(routes::billing::subscribe_confirm),
        )
        .route(
            "/billing/subscribe/abandon",
            post(routes::billing::subscribe_abandon),
        )
        .route("/billing/card/setup", post(routes::billing::card_setup))
        .route("/billing/card/default", post(routes::billing::card_default))
        .route("/billing/card", delete(routes::billing::card_remove))
        .route("/billing/invoices", get(routes::billing::list_invoices))
        .route(
            "/billing/invoices/archive",
            post(routes::billing::invoices_archive),
        )
        .route("/billing/invoices/:id", get(routes::billing::get_invoice))
        .route(
            "/billing/invoices/:id/pay",
            post(routes::billing::invoice_pay),
        )
        .route(
            "/billing/invoices/:id/pay-intent",
            post(routes::billing::invoice_pay_intent),
        )
        .route(
            "/billing/invoices/:id/send",
            post(routes::billing::invoice_send),
        )
        .route(
            "/billing/restore/preview",
            post(routes::billing::restore_preview),
        )
        .route("/billing/details", put(routes::billing::put_details))
        .route("/billing/tax-ids", post(routes::billing::add_tax_id))
        .route(
            "/billing/tax-ids/:id",
            delete(routes::billing::remove_tax_id),
        )
        .route("/billing/cancel", post(routes::billing::cancel))
        .route("/billing/resume", post(routes::billing::resume))
        .route("/billing/interval", post(routes::billing::change_interval))
        .route(
            "/billing/interval/preview",
            post(routes::billing::interval_preview),
        )
        .route(
            "/billing/interval/scheduled",
            delete(routes::billing::unschedule_interval),
        )
        .route("/billing/stop", post(routes::billing::stop))
        .route(
            "/billing/refund-request",
            post(routes::billing::refund_request),
        )
        // Staff billing tools (platform admins; spec 15.3).
        .route(
            "/admin/billing/teams",
            get(routes::billing_admin::list_teams),
        )
        .route(
            "/admin/billing/teams/:team",
            get(routes::billing_admin::get_team),
        )
        .route(
            "/admin/billing/installs",
            get(routes::billing_admin::list_installs),
        )
        .route(
            "/admin/billing/teams/:team/internal",
            post(routes::billing_admin::set_internal),
        )
        .route(
            "/admin/billing/teams/:team/refund",
            post(routes::billing_admin::refund),
        )
        .route(
            "/admin/billing/teams/:team/cancel-now",
            post(routes::billing_admin::cancel_now),
        )
        .route(
            "/admin/billing/teams/:team/coupon",
            post(routes::billing_admin::coupon),
        )
        .route(
            "/admin/billing/teams/:team/clear-dispute",
            post(routes::billing_admin::clear_dispute),
        )
        .route(
            "/admin/billing/teams/:team/reconcile",
            post(routes::billing_admin::reconcile_team),
        )
        .route(
            "/admin/billing/teams/:team/reissue",
            post(routes::billing_admin::reissue),
        )
        .route(
            "/admin/billing/installs/:install",
            post(routes::billing_admin::install_state),
        )
        .route(
            "/admin/billing/teams/:team/tax-exempt",
            post(routes::billing_admin::tax_exempt),
        )
        .route(
            "/admin/billing/teams/:team/tax-hold-override",
            post(routes::billing_admin::tax_hold_override),
        )
        .route(
            "/admin/billing/teams/:team/restore-from-payment",
            post(routes::billing_admin::restore_from_payment),
        )
        // Local runs (routes::local_runs): a person's machines and
        // settings, the team's policy, a run's local side.
        .route("/local-runs/me", get(routes::local_runs::dash::me))
        .route(
            "/local-runs/plan",
            get(routes::local_runs::dash_brain::plan),
        )
        .route(
            "/local-runs/me/settings",
            put(routes::local_runs::dash::save_settings),
        )
        .route(
            "/local-runs/enrol/:request_id",
            get(routes::local_runs::dash::consent).post(routes::local_runs::dash::answer_consent),
        )
        .route(
            "/local-runs/machines",
            get(routes::local_runs::dash::machines),
        )
        .route(
            "/local-runs/machines/:device_id/pause",
            post(routes::local_runs::dash::pause_machine),
        )
        .route(
            "/local-runs/machines/:device_id/look",
            post(routes::local_runs::dash::look_at_machine),
        )
        .route(
            "/local-runs/machines/:device_id",
            delete(routes::local_runs::dash::remove_machine),
        )
        .route(
            "/local-runs/policy",
            get(routes::local_runs::dash::policy).put(routes::local_runs::dash::save_policy),
        )
        .route(
            "/local-runs/work-routes",
            get(routes::local_runs::dash::work_routes_get)
                .put(routes::local_runs::dash::work_routes_save),
        )
        .route("/local-runs/run-on", get(routes::local_runs::dash::run_on))
        .route("/local-runs/kill", post(routes::local_runs::dash::kill))
        .route("/local-runs/foryou", get(routes::local_runs::dash::foryou))
        .route("/local-runs/asks", get(routes::local_runs::asks::my_asks))
        .route(
            "/local-runs/learning",
            get(routes::local_runs::dash::learning),
        )
        .route(
            "/local-runs/notifications",
            get(routes::local_runs::dash::notifications)
                .put(routes::local_runs::dash::save_notifications),
        )
        .route(
            "/local-runs/notifications/health",
            get(routes::local_runs::dash::notify_health),
        )
        .route(
            "/local-runs/notifications/test",
            post(routes::local_runs::dash::notify_test),
        )
        .route(
            "/local-runs/notifications/test/:id",
            get(routes::local_runs::dash::notify_test_status),
        )
        .route(
            "/local-runs/notifications/open-settings",
            post(routes::local_runs::dash::notify_open_settings),
        )
        .route("/local-runs/inbox", get(routes::local_runs::dash::inbox))
        .route(
            "/local-runs/inbox/read",
            post(routes::local_runs::dash::inbox_read),
        )
        .route(
            "/local-runs/push/key",
            get(routes::local_runs::dash::push_key),
        )
        .route(
            "/local-runs/push/subscriptions",
            post(routes::local_runs::dash::push_subscribe),
        )
        .route(
            "/local-runs/push/subscriptions/:id",
            axum::routing::delete(routes::local_runs::dash::push_forget),
        )
        .route(
            "/local-runs/send-link",
            post(routes::local_runs::dash::send_link),
        )
        .route(
            "/local-runs/ask-admin",
            post(routes::local_runs::dash::ask_admin),
        )
        .route(
            "/runs/:run_id/local",
            get(routes::local_runs::dash::run_local),
        )
        .route(
            "/runs/:run_id/local/where",
            post(routes::local_runs::dash::run_where),
        )
        .route(
            "/runs/:run_id/local/plan-on",
            post(routes::local_runs::plan_on::run_plan_on),
        )
        .route(
            "/runs/:run_id/local/follow-up",
            post(routes::local_runs::follow::run_follow_up),
        )
        .route(
            "/runs/:run_id/local/held",
            post(routes::local_runs::dash::run_held),
        )
        .route(
            "/runs/:run_id/local/asks",
            get(routes::local_runs::asks::run_asks),
        )
        .route(
            "/runs/:run_id/local/asks/:ask_id",
            post(routes::local_runs::asks::run_answer),
        )
        .route(
            "/runs/:run_id/local/start",
            post(routes::local_runs::dash::run_start),
        )
        .route(
            "/runs/:run_id/local/rating",
            post(routes::local_runs::dash::run_rating),
        )
        // CoderHelm in Slack and Teams: the connections, their channels,
        // one's own links.
        .route("/chat-apps", get(routes::chat_apps::status))
        .route(
            "/chat-apps/:platform",
            delete(routes::chat_apps::disconnect),
        )
        .route("/chat-apps/:platform/app", put(routes::chat_apps::save_app))
        .route(
            "/chat-apps/:platform/package",
            get(routes::chat_apps::package),
        )
        .route(
            "/chat-apps/:platform/channels",
            get(routes::chat_apps::channels),
        )
        .route(
            "/chat-apps/:platform/channels/:id",
            put(routes::chat_apps::set_channel),
        )
        .route(
            "/chat-apps/:platform/me",
            delete(routes::chat_apps::unlink_me),
        )
        // Only the gateway's own chat turns get past the handler.
        .route("/chat/start", post(routes::chat_apps::caller::start))
        // What a person's own Claude session calls through the plugin.
        .route(
            "/runs/:run_id/local/session-evidence",
            post(routes::local_runs::session::send_evidence),
        )
        .route(
            "/runs/:run_id/local/takeover",
            post(routes::local_runs::session::takeover),
        )
        .route(
            "/runs/:run_id/local/giveback",
            post(routes::local_runs::handed::give_back),
        )
        .route(
            "/runs/:run_id/local/open",
            post(routes::local_runs::open_here::open),
        )
        .route(
            "/pulls/review-brief",
            get(routes::local_runs::session::review_brief),
        )
        .route(
            "/pulls/ci-repro",
            get(routes::local_runs::session::ci_repro),
        )
        .route(
            "/pulls/review-notes",
            post(routes::local_runs::session::review_note),
        )
        .layer(axum_middleware::from_fn_with_state(
            state.clone(),
            middleware::auth::require_auth,
        ))
        // Outside auth: a self-hosted install has no platform pages at all.
        .layer(axum_middleware::from_fn(
            middleware::hosted_only::hosted_only_on_self_host,
        ));

    // The tools of the MCP server call the API router as the person who
    // connected the app, through its auth middleware (mcp_server::call).
    let mcp_api = mcp_server::McpApi(
        Router::new()
            .nest("/api", api_routes.clone())
            .with_state(state.clone()),
    );

    // Webhook routes (public, verified by signature)
    let webhook_routes = Router::new()
        .route("/github", post(routes::github_webhook::handle))
        .route("/jira/:token", post(routes::jira_webhook::handle))
        .route("/jira", post(routes::jira_webhook::handle_forge))
        // The Jira app's "Link my CoderHelm account" (a person's one-time code).
        .route(
            "/jira-link",
            post(routes::foryou_link::forge_link)
                .layer(axum::extract::DefaultBodyLimit::max(JIRA_LINK_BODY_LIMIT)),
        )
        .route("/alerts/sns", post(routes::alerts::handle_sns))
        // A task a person set up to start by a call of their own system's
        // (signed with the task's secret).
        .route(
            "/tasks/:hook",
            post(routes::auto_tasks::call).layer(axum::extract::DefaultBodyLimit::max(
                common::auto_tasks::MAX_BODY,
            )),
        )
        // Stripe's billing events (hosted only; 404 on a self-hosted
        // install): signature, marker, team, then queued for the worker.
        .route("/stripe", post(routes::billing::webhook::handle))
        // Knowledge sources: a provider says pages changed (signed).
        .route(
            "/knowledge/:token",
            post(routes::knowledge_sources::webhook),
        )
        // CoderHelm in Slack and Teams: what people write and press, signed
        // by Slack or with the Bot Framework's token
        // (routes::chat_apps), and each turn back from the worker, signed
        // with the install's own key.
        .route("/slack/events", post(routes::chat_apps::events))
        .route("/slack/actions", post(routes::chat_apps::actions))
        .route("/teams/messages", post(routes::chat_apps::messages))
        .route(
            "/chat/turn",
            post(routes::chat_apps::turn::receive).layer(axum::Extension(mcp_api.clone())),
        )
        // Plugin briefs from chat, verified with the team's own secrets
        .route("/slack/plugins", post(routes::plugin_pkgs::slack_command))
        .route(
            "/teams/plugins/:token",
            post(routes::plugin_pkgs::teams_message),
        )
        // CI calls signed with a GitHub Actions OIDC token
        .route("/ci/tests/results", post(routes::tests::ci_upload))
        .route("/ci/tests/quarantine", get(routes::tests::ci_quarantine))
        // Events CoderHelm's relay forwards to a hybrid install, and its
        // ownership proof (routes::hybrid_install).
        .route("/relay", post(routes::hybrid_install::intake))
        .route("/relay/proof", get(routes::hybrid_install::proof));

    // Auth routes (public, rate-limited)
    let auth_routes = Router::new()
        .route("/signup", post(routes::auth::signup))
        .route("/login", post(routes::auth::login_email))
        .route("/login/code", post(routes::auth::login_carry_over_code))
        .route("/verify-email", post(routes::auth::verify_email))
        .route("/forgot-password", post(routes::auth::forgot_password))
        .route("/confirm-reset", post(routes::auth::confirm_reset))
        .route("/mfa/verify", post(routes::auth::mfa_verify))
        .route("/2fa/verify", post(routes::sign_in::verify_second_step))
        .route("/google", get(routes::auth::google_login))
        .route("/google/callback", get(routes::auth::google_callback))
        // A person linking their own Jira account by signing in to
        // Atlassian (routes::atlassian_link): personal, never the team's.
        .route("/atlassian-link", get(routes::atlassian_link::start))
        .route(
            "/atlassian-link/callback",
            get(routes::atlassian_link::callback),
        )
        // Adding CoderHelm to Slack, and a person proving their own Slack
        // or Teams account (routes::chat_apps::link).
        .route("/chat/slack/install", get(routes::chat_apps::link::install))
        .route(
            "/chat/slack/installed",
            get(routes::chat_apps::link::installed),
        )
        .route("/chat/slack/link", get(routes::chat_apps::link::link))
        .route("/chat/slack/linked", get(routes::chat_apps::link::linked))
        .route("/chat/teams/link", get(routes::chat_apps::link::link_teams))
        .route(
            "/chat/teams/linked",
            get(routes::chat_apps::link::linked_teams),
        )
        .route("/github", get(routes::auth::github_login))
        .route("/github/callback", get(routes::auth::github_callback))
        // Microsoft and Okta: OpenID Connect from the gateway (routes::oidc_signin).
        .route("/microsoft", get(routes::oidc_signin::microsoft_login))
        .route(
            "/microsoft/callback",
            get(routes::oidc_signin::microsoft_callback),
        )
        .route("/okta", post(routes::oidc_signin::okta_login))
        .route("/okta/callback", get(routes::oidc_signin::okta_callback))
        .route("/okta/test", get(routes::oidc_signin::okta_test_start))
        .route("/okta/link", get(routes::oidc_signin::link_begin))
        .route("/microsoft/test", get(routes::entra_sso::test_begin))
        .route("/microsoft/app/test", get(routes::entra_app::test_begin))
        .route("/microsoft/link", get(routes::entra_sso::link_begin))
        .route("/sso/claim", get(routes::sso_claim::start))
        // An install's GitHub sign-in through CoderHelm's GitHub App comes
        // back here (routes::github_hybrid).
        .route(
            "/github/hybrid-callback",
            get(routes::github_hybrid::callback),
        )
        // This deployment's GitHub App on GitHub (install, or configure).
        .route("/github/app", get(routes::github::app_install))
        // Hybrid linking: GitHub sign-in that proves an installation is yours.
        .route(
            "/github/callback/hybrid",
            get(routes::hybrid::github_signin_return),
        )
        .route("/logout", post(routes::auth::logout))
        .layer(axum_middleware::from_fn_with_state(
            state.clone(),
            middleware::rate_limit::rate_limit_auth,
        ));

    // Unsubscribe links in emails: public, the signed token is the credential.
    let email_routes = Router::new()
        .route(
            "/unsubscribe",
            get(routes::email::unsubscribe_link).post(routes::email::unsubscribe_one_click),
        )
        // An outside address confirming it wants a support ticket's emails.
        .route(
            "/support-copy",
            get(routes::support::copy_confirm_page).post(routes::support::copy_confirm),
        )
        .layer(axum_middleware::from_fn_with_state(
            state.clone(),
            middleware::rate_limit::rate_limit_email,
        ));

    // Signed approval links from Slack, Teams and email: public, the signed
    // token is the credential. Opening one never answers anything.
    let approval_link_routes = Router::new()
        .route(
            "/link",
            get(routes::agent_policy::link).post(routes::agent_policy::link_answer),
        )
        .layer(axum_middleware::from_fn_with_state(
            state.clone(),
            middleware::rate_limit::rate_limit_email,
        ));

    // Signed email approval links for plugin drafts: public, the signed
    // token (one approver, one version) is the credential.
    let plugin_link_routes = Router::new()
        .route(
            "/approve",
            get(routes::plugin_pkgs::email_approve_page).post(routes::plugin_pkgs::email_approve),
        )
        .layer(axum_middleware::from_fn_with_state(
            state.clone(),
            middleware::rate_limit::rate_limit_email,
        ));

    // The CoderHelm runner on a person's machine (routes::local_runs::runner):
    // its own token on every call, checked against the machine and the
    // member; enrolment and refresh take the device code or refresh token.
    let runner_routes = Router::new()
        .route(
            "/enrol/start",
            post(routes::local_runs::runner::enrol_start),
        )
        .route(
            "/enrol/token",
            post(routes::local_runs::runner::enrol_token),
        )
        .route("/token/refresh", post(routes::local_runs::runner::refresh))
        .route("/poll", post(routes::local_runs::runner::poll))
        .route(
            "/runs/:run_id/claim",
            post(routes::local_runs::runner::claim),
        )
        .route(
            "/runs/:run_id/events",
            post(routes::local_runs::runner::events),
        )
        .route("/runs/:run_id/asks", post(routes::local_runs::asks::ask))
        .route(
            "/runs/:run_id/asks/:ask_id",
            post(routes::local_runs::asks::ask_status),
        )
        .route(
            "/runs/:run_id/asks/:ask_id/answer",
            post(routes::local_runs::asks::machine_answer),
        )
        .route("/asks", post(routes::local_runs::asks::machine_asks))
        .route(
            "/runs/:run_id/upload",
            post(routes::local_runs::runner::upload)
                .layer(axum::extract::DefaultBodyLimit::max(RUNNER_UPLOAD_LIMIT)),
        )
        .route(
            "/runs/:run_id/evidence",
            post(routes::local_runs::evidence::evidence)
                .layer(axum::extract::DefaultBodyLimit::max(RUNNER_UPLOAD_LIMIT)),
        )
        .route(
            "/runs/:run_id/finish",
            post(routes::local_runs::runner::finish),
        )
        .route(
            "/runs/:run_id/sent",
            post(routes::local_runs::goes_on::sent),
        )
        .route(
            "/runs/:run_id/plan",
            post(routes::local_runs::plan_on::plan),
        )
        .route(
            "/runs/:run_id/takeover",
            post(routes::local_runs::handed::runner_takeover)
                .get(routes::local_runs::handed::runner_whose),
        )
        .route(
            "/runs/:run_id/move",
            post(routes::local_runs::move_run::runner_move),
        )
        .route(
            "/runs/:run_id/handed",
            post(routes::local_runs::handed::handed),
        )
        .route("/team-runs", get(routes::local_runs::steer::team_runs))
        .route("/runs/:run_id/now", get(routes::local_runs::steer::now))
        .route("/runs/:run_id/say", post(routes::local_runs::steer::say))
        .route(
            "/runs/:run_id/cancel",
            post(routes::local_runs::steer::cancel),
        )
        .route(
            "/runs/:run_id/retry",
            post(routes::local_runs::steer::retry),
        )
        .route(
            "/runs/:run_id/answer",
            post(routes::local_runs::steer::answer),
        )
        .route("/start", post(routes::local_runs::steer::start))
        .route("/tickets", get(routes::local_runs::tickets::list))
        .route("/tickets/start", post(routes::local_runs::tickets::start))
        .route(
            "/runs/:run_id/conversation",
            get(routes::local_runs::steer::conversation),
        )
        .route(
            "/runs/:run_id/steer",
            post(routes::local_runs::steer::taken),
        )
        .route("/signout", post(routes::local_runs::runner::signout))
        // The runner's install script, for a self-hosted install's one-line
        // install (public, no sign-in). Under /api so it reaches the gateway
        // through every front door: the HTTP API's /api/{proxy+} route on
        // hosted and CloudFront's /api/* behaviour on a self-hosted install.
        .route(
            "/install.sh",
            get(routes::local_runs::runner::install_script),
        )
        .route("/project", post(routes::local_runs::runner::save_project))
        .route("/settings", post(routes::local_runs::runner::settings))
        .route(
            "/report",
            post(routes::local_runs::runner::report)
                .layer(axum::extract::DefaultBodyLimit::max(RUNNER_REPORT_LIMIT)),
        )
        .layer(axum_middleware::from_fn(
            routes::local_runs::runner::rate_limit_runner,
        ));

    // Signing in to CoderHelm's MCP server (public; routes::mcp_oauth).
    let oauth_routes = Router::new()
        .route("/register", post(routes::mcp_oauth::register))
        .route("/authorize", get(routes::mcp_oauth::authorize))
        .route("/token", post(routes::mcp_oauth::token))
        .route("/revoke", post(routes::mcp_oauth::revoke));

    Router::new()
        // Root health/info
        .route(
            "/",
            get(|| async {
                axum::Json(serde_json::json!({ "service": "coderhelm", "status": "ok" }))
            }),
        )
        // The public API's OpenAPI document (src/openapi.rs)
        .route("/openapi.json", get(openapi::serve))
        // Streaming endpoint uses Bearer JWT, not cookies — must be outside require_auth
        .route(
            "/api/plans/chat/stream",
            post(routes::plans::plan_chat_stream),
        )
        // Opt-in pings from self-host installers: public, no session, a
        // fixed set of non-identifying fields (routes::telemetry).
        .route("/api/telemetry/ping", post(routes::telemetry::ping))
        // The install guide's progress on hosted CoderHelm, read and written
        // with a key only the guide and the stack have, so nothing in the
        // install's account is public (routes::install_progress). 404 on a
        // self-hosted install.
        // The Bedrock export stack's reports, with the one-time token made
        // by "Set up in AWS" (bedrock_setup): no session, the token is the
        // proof.
        .route(
            "/api/knowledge/bedrock-setup/report",
            post(routes::knowledge_bedrock::report_setup),
        )
        .route(
            "/api/install-progress",
            post(routes::install_progress::create),
        )
        .route(
            "/api/install-progress/:id",
            put(routes::install_progress::report),
        )
        .route(
            "/api/install-progress/:id/read",
            post(routes::install_progress::read),
        )
        // Where GitHub's app manifest flow lands on a self-hosted install
        // (routes::setup). 404 on hosted.
        .route(
            "/api/setup/github/callback",
            get(routes::setup::github_callback),
        )
        // A self-hosted install's setup status for the install guide: public,
        // ids, labels, statuses and codes only, and only until the first
        // person has an account (routes::setup_checks). 404 on hosted.
        .route("/api/setup/status", get(routes::setup_checks::status))
        // The install guide's hybrid steps: the one-time setup key, only
        // until the first person signs up (routes::hybrid_install).
        .route(
            "/api/setup/hybrid",
            get(routes::hybrid_install::setup_status),
        )
        .route(
            "/api/setup/hybrid/register",
            post(routes::hybrid_install::setup_register),
        )
        .route(
            "/api/setup/hybrid/name",
            post(routes::hybrid_install::setup_claim_name),
        )
        .route(
            "/api/setup/hybrid/github/link",
            post(routes::hybrid_install::setup_github_link),
        )
        .route(
            "/api/setup/hybrid/settings",
            post(routes::hybrid_install::setup_settings),
        )
        .route("/api/brain/stream", post(routes::brain::brain_stream))
        .route(
            "/api/runs/terminal/stream",
            post(routes::run_terminal::stream),
        )
        // The updater's probe of Chat after an update: the streaming role's
        // own calls, answered only to a direct invoke (routes::stream_probe).
        .route(
            routes::stream_probe::PROBE_PATH,
            post(routes::stream_probe::probe),
        )
        .nest("/api/runner", runner_routes)
        .nest("/webhooks", webhook_routes)
        .nest("/hybrid", hybrid_routes())
        .route(
            "/integrations/jira/forge-register",
            post(routes::api::forge_register_urls),
        )
        // This install's OAuth client metadata document, fetched by MCP
        // sign-in servers (public, no sign-in).
        .route(
            routes::mcp_servers::METADATA_DOCUMENT_PATH,
            get(routes::mcp_servers::client_metadata_document),
        )
        // CoderHelm's MCP server, for Claude, Cursor, VS Code and other MCP
        // clients (mcp_server), and where its clients learn how to sign in.
        .route(
            "/mcp",
            post(mcp_server::post)
                .get(mcp_server::not_allowed)
                .delete(mcp_server::not_allowed)
                .layer(axum::Extension(mcp_api)),
        )
        .route(
            "/.well-known/oauth-protected-resource",
            get(routes::mcp_oauth::protected_resource),
        )
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(routes::mcp_oauth::protected_resource),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(routes::mcp_oauth::authorization_server),
        )
        .nest("/oauth", oauth_routes)
        // The sign-in methods that work here: the sign-in page reads it on
        // every load, so it stays out of the sign-in attempts' rate limit.
        .route("/auth/methods", get(routes::auth::methods))
        .nest("/auth", auth_routes)
        .nest("/email", email_routes)
        .nest("/agent-approvals", approval_link_routes)
        .nest("/plugins", plugin_link_routes)
        // Nest protected routes under /api
        .nest("/api", api_routes)
        .layer(SetResponseHeaderLayer::overriding(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("no-store"),
        ))
        // The public URL, if it couldn't be read at start (first deploy),
        // and the install's model provider (Settings, System, Models), read
        // again at most every 30 seconds.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            |State(st): State<Arc<AppState>>,
             req: axum::extract::Request,
             next: axum::middleware::Next| async move {
                common::public_urls::ensure().await;
                common::model_provider::refresh(&st.dynamo, &st.config.settings_table_name).await;
                next.run(req).await
            },
        ))
        // Cross-origin answers for browsers (middleware::cors): outside the
        // routes, so preflights are answered before routing.
        .layer(axum_middleware::from_fn(middleware::cors::cors))
        // Did it come through CloudFront (middleware::origin)? Before
        // anything reads the request, and the key goes no further.
        .layer(axum_middleware::from_fn(middleware::origin::guard))
        // Outermost: every request runs within its invocation's deadline,
        // and one that runs out of time logs its route and where the time
        // went, and answers 503 (middleware::deadline).
        .layer(axum_middleware::from_fn(middleware::deadline::guard))
        .with_state(state)
}

/// The hosted side of hybrid: what self-hosted installs call, signed with
/// their registration secret (404 everywhere else; routes::hybrid).
/// Signatures cover the full path (`/hybrid/...`), so the handlers read it
/// with `OriginalUri` (routes::hybrid::signed).
fn hybrid_routes() -> Router<Arc<AppState>> {
    Router::new()
        .route(
            "/installs",
            post(routes::hybrid::register).delete(routes::hybrid::unregister),
        )
        .route("/installs/verify", post(routes::hybrid::verify))
        .route("/status", get(routes::hybrid::status))
        // CoderHelm's mail relay: templates only, listed recipients
        // (routes::hybrid_email).
        .route("/email", post(routes::hybrid_email::send))
        .route("/email/recipients", post(routes::hybrid_email::recipients))
        .route("/email/admins", post(routes::hybrid_email::admins))
        .route("/email/domain", post(routes::hybrid_email::domain))
        .route("/email/status", get(routes::hybrid_email::status))
        .route("/email/stats", post(routes::hybrid_email::stats_route))
        .route("/settings", put(routes::hybrid::settings))
        .route(
            "/names",
            put(routes::hybrid::claim_name).delete(routes::hybrid::delete_name),
        )
        .route("/names/records", put(routes::hybrid::put_records))
        .route("/names/:name", get(routes::hybrid::name_available))
        .route("/fallback", get(routes::hybrid::fallback))
        .route("/github/link-start", post(routes::hybrid::link_start))
        .route("/github/setup", get(routes::hybrid::github_setup))
        .route("/github/confirm", post(routes::hybrid::github_confirm))
        .route(
            "/github/links/:installation_id",
            put(routes::hybrid::set_link_repos).delete(routes::hybrid::delete_link),
        )
        .route("/github/token", post(routes::hybrid::github_token))
        // Relay billing: the install's status and its link to the team that
        // pays (routes::hybrid_billing). Never refused.
        .route("/billing/status", get(routes::hybrid::billing_status))
        .route(
            "/billing/link-start",
            post(routes::hybrid::billing_link_start),
        )
        // GitHub sign-in on an install through CoderHelm's GitHub App: this
        // side carries the trip, the install decides who signs in
        // (common::hybrid::github_sign_in).
        .route("/github/sign-in/start", post(routes::hybrid::sign_in_start))
        .route(
            "/github/sign-in/exchange",
            post(routes::hybrid::sign_in_exchange),
        )
        .route(
            "/github/sign-in/revoke",
            post(routes::hybrid::sign_in_revoke),
        )
        .route("/jira/link-start", post(routes::hybrid_jira::link_start))
        .route("/jira/link", delete(routes::hybrid_jira::delete_link))
        .route("/jira/config", post(routes::hybrid_jira::config))
        .route(
            "/jira/trigger/:install_id/:trigger/:token",
            post(routes::hybrid_jira::trigger),
        )
        // How a release did on an install, when its admin turned the report
        // on: stable promotion waits for it (routes::hybrid_release).
        .route("/releases/evidence", post(routes::hybrid_release::evidence))
        // Support tickets from installs (routes::hybrid_support).
        .route("/support/tickets", post(routes::hybrid_support::tickets))
        .route("/support/messages", post(routes::hybrid_support::messages))
        .route("/support/updates", post(routes::hybrid_support::updates))
        .route("/deliveries", get(routes::hybrid::list_deliveries))
        .route("/deliveries/shared", post(routes::hybrid::share))
        .route("/deliveries/rollups", post(routes::hybrid::rollups))
        .route("/deliveries/:id/redeliver", post(routes::hybrid::redeliver))
        .route(
            "/oauth/:kind/authorize",
            get(routes::hybrid::oauth_authorize),
        )
        .route("/oauth/callback", post(routes::hybrid::oauth_callback))
        .route("/oauth/token", post(routes::hybrid::oauth_token))
        .route("/oauth/revoke", post(routes::hybrid::oauth_revoke))
        // CoderHelm's signature on every answer to an install's call
        // (common::hybrid::hosted_sig).
        .layer(axum::middleware::from_fn(routes::hybrid::sign_answer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use common::hybrid::sign;
    use tower::ServiceExt;

    const MASTER: &str = "a-hosted-master-key-of-32-or-more-chars";

    /// A hosted-side state whose AWS clients have no credentials: a request
    /// that passes the signature check stops at the first store read.
    pub(crate) fn hosted_state() -> Arc<AppState> {
        state_with_secrets(serde_json::json!({
            "jwt_secret": "test",
            "hybrid_master_key": MASTER,
        }))
    }

    pub(crate) fn state_with_secrets(secrets: serde_json::Value) -> Arc<AppState> {
        let aws = aws_config::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("us-east-1"))
            .build();
        let secrets: models::Secrets = serde_json::from_value(secrets).unwrap();
        Arc::new(AppState {
            dynamo: aws_sdk_dynamodb::Client::new(&aws),
            sqs: aws_sdk_sqs::Client::new(&aws),
            ses: aws_sdk_sesv2::Client::new(&aws),
            s3: aws_sdk_s3::Client::new(&aws),
            cognito: aws_sdk_cognitoidentityprovider::Client::new(&aws),
            lambda: aws_sdk_lambda::Client::new(&aws),
            kms: aws_sdk_kms::Client::new(&aws),
            sts: aws_sdk_sts::Client::new(&aws),
            bedrock: aws_sdk_bedrockruntime::Client::new(&aws),
            scheduler: common::plugins::schedule::aws_sdk_scheduler::Client::new(&aws),
            http: reqwest::Client::new(),
            secrets,
            config: models::Config {
                settings_table_name: "settings".into(),
                ..Default::default()
            },
            cognito_client_secret: String::new(),
        })
    }

    /// The whole router main() serves builds. axum panics while building on
    /// a method registered twice for one path (or two nests that collide),
    /// which in production is a gateway that can't start; here it is a
    /// failed test.
    #[test]
    fn the_gateway_router_builds_with_no_route_registered_twice() {
        let _ = build_app(hosted_state());
    }

    /// The install command a self-hosted install shows on Your machine
    /// fetches a path the gateway serves, with no sign-in, and points the
    /// runner back at the same install. (infra/test/synth.test.ts checks the
    /// same path reaches the gateway through the HTTP API and CloudFront.)
    #[tokio::test]
    async fn the_self_hosted_install_command_fetches_the_served_script() {
        use routes::local_runs::{dash, runner};
        let api = "https://coderhelm.example.org";
        let cmd = dash::install_command_for(true, api, None);
        let url = cmd
            .strip_prefix("curl -fsSL ")
            .and_then(|rest| rest.split(' ').next())
            .expect("a curl command");
        let path = url.strip_prefix(api).expect("the install's own address");
        assert_eq!(path, runner::INSTALL_PATH);
        assert!(path.starts_with("/api/"), "{path} is outside /api");
        assert!(cmd.ends_with(&format!("| sh -s -- --server {api}")));

        let res = build_app(hosted_state())
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()[axum::http::header::CONTENT_TYPE],
            "text/x-shellscript; charset=utf-8"
        );
        let body = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(&body[..], runner::INSTALL_SH.as_bytes());
        assert!(runner::INSTALL_SH.starts_with("#!/bin/sh"));

        // The old path was never reachable through either front door.
        let res = build_app(hosted_state())
            .oneshot(
                Request::builder()
                    .uri("/runner/install.sh")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    /// A request signed exactly as `common::hybrid::client::call` signs it,
    /// sent to `sent_to`.
    fn install_request(
        method: &str,
        signed_path: &str,
        sent_to: &str,
        body: &[u8],
    ) -> Request<Body> {
        let id = sign::new_install_id();
        let secret = sign::install_secret(MASTER, &id);
        let ts = chrono::Utc::now().timestamp();
        let rid = common::hybrid::hosted_sig::new_request_id();
        let sig = sign::sign_request_v2(&secret, ts, &rid, method, signed_path, body);
        Request::builder()
            .method(method)
            .uri(sent_to)
            .header(sign::INSTALL_HEADER, id)
            .header(sign::TIMESTAMP_HEADER, ts.to_string())
            .header(sign::SIGNATURE_HEADER, sig)
            .header(sign::REQUEST_ID_HEADER, rid)
            .header("content-type", "application/json")
            .body(Body::from(body.to_vec()))
            .unwrap()
    }

    async fn code_of(res: axum::response::Response) -> (StatusCode, String) {
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 16)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
        (status, v["code"].as_str().unwrap_or("").to_string())
    }

    /// The hybrid router as main() mounts it: an install's signature over
    /// the full `/hybrid/...` path is accepted, and one over any other path
    /// is refused.
    #[tokio::test]
    async fn the_hosted_side_accepts_what_an_install_signs() {
        let app = Router::new()
            .nest("/hybrid", hybrid_routes())
            .with_state(hosted_state());
        let body = br#"{"request_id":"01JABCDEFGHJKMNPQRSTVWXYZ0","to":"a@example.com","template":"test_email"}"#;
        for (method, path, b) in [
            ("POST", "/hybrid/email", &body[..]),
            ("GET", "/hybrid/status", &b""[..]),
            (
                "POST",
                "/hybrid/github/token",
                &br#"{"installation_id":1}"#[..],
            ),
            (
                "PUT",
                "/hybrid/github/links/42",
                &br#"{"repositories":[]}"#[..],
            ),
            // Support tickets from installs.
            ("POST", "/hybrid/support/tickets", &br#"{}"#[..]),
            ("POST", "/hybrid/support/messages", &br#"{}"#[..]),
            ("POST", "/hybrid/support/updates", &br#"{"since":""}"#[..]),
        ] {
            let res = app
                .clone()
                .oneshot(install_request(method, path, path, b))
                .await
                .unwrap();
            // Past the signature: the install lookup is the first store read.
            assert_eq!(
                code_of(res).await,
                (StatusCode::SERVICE_UNAVAILABLE, "store_unavailable".into()),
                "{method} {path}"
            );
        }
        // Signed for one route, sent to another; or signed without the prefix.
        for (signed_path, sent_to) in [
            ("/hybrid/email/status", "/hybrid/email"),
            ("/email", "/hybrid/email"),
        ] {
            let res = app
                .clone()
                .oneshot(install_request("POST", signed_path, sent_to, body))
                .await
                .unwrap();
            assert_eq!(
                code_of(res).await,
                (StatusCode::UNAUTHORIZED, "signature_mismatch".into()),
                "signed {signed_path}, sent to {sent_to}"
            );
        }
    }

    /// An install's GitHub sign-in: only a request the install signed, for
    /// that exact route, starts or finishes one at the hosted side.
    #[tokio::test]
    async fn only_a_signed_install_request_starts_or_finishes_a_github_sign_in() {
        let app = Router::new()
            .nest("/hybrid", hybrid_routes())
            .with_state(hosted_state());
        let body = br#"{"redirect_uri":"https://d1234.cloudfront.net/auth/github/hybrid-callback","state":"SSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSS","code_challenge":"cccccccccccccccccccccccccccccccccccccccccccc"}"#;
        for path in [
            "/hybrid/github/sign-in/start",
            "/hybrid/github/sign-in/exchange",
            "/hybrid/github/sign-in/revoke",
        ] {
            // Not signed at all (a browser, or anyone on the internet).
            let req = Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_vec()))
                .unwrap();
            assert_eq!(
                code_of(app.clone().oneshot(req).await.unwrap()).await,
                (StatusCode::UNAUTHORIZED, "signature_missing".into()),
                "{path}"
            );
            // Signed with a secret that isn't this install's.
            let id = sign::new_install_id();
            let other = sign::install_secret(MASTER, &sign::new_install_id());
            let ts = chrono::Utc::now().timestamp();
            let rid = common::hybrid::hosted_sig::new_request_id();
            let req = Request::builder()
                .method("POST")
                .uri(path)
                .header(sign::INSTALL_HEADER, id)
                .header(sign::TIMESTAMP_HEADER, ts.to_string())
                .header(
                    sign::SIGNATURE_HEADER,
                    sign::sign_request_v2(&other, ts, &rid, "POST", path, body),
                )
                .header(sign::REQUEST_ID_HEADER, rid)
                .header("content-type", "application/json")
                .body(Body::from(body.to_vec()))
                .unwrap();
            assert_eq!(
                code_of(app.clone().oneshot(req).await.unwrap()).await,
                (StatusCode::UNAUTHORIZED, "signature_mismatch".into()),
                "{path}"
            );
            // Signed for the other sign-in route.
            let elsewhere = if path.ends_with("start") || path.ends_with("revoke") {
                "/hybrid/github/sign-in/exchange"
            } else {
                "/hybrid/github/sign-in/start"
            };
            let res = app
                .clone()
                .oneshot(install_request("POST", elsewhere, path, body))
                .await
                .unwrap();
            assert_eq!(
                code_of(res).await,
                (StatusCode::UNAUTHORIZED, "signature_mismatch".into()),
                "{path}"
            );
            // Signed by the install: past the signature, at the store.
            let res = app
                .clone()
                .oneshot(install_request("POST", path, path, body))
                .await
                .unwrap();
            assert_eq!(
                code_of(res).await,
                (StatusCode::SERVICE_UNAVAILABLE, "store_unavailable".into()),
                "{path}"
            );
        }
    }

    /// GitHub's return for an unknown or malformed sign-in flow goes nowhere:
    /// no redirect to any install.
    #[tokio::test]
    async fn a_github_return_for_an_unknown_sign_in_flow_is_refused() {
        let app = Router::new()
            .route(
                "/auth/github/callback/hybrid",
                get(routes::hybrid::github_signin_return),
            )
            .with_state(hosted_state());
        let known_shape = format!("hsi_{}", "a".repeat(40));
        for state in ["hsi_short", "hsi_", known_shape.as_str()] {
            let req = Request::builder()
                .uri(format!(
                    "/auth/github/callback/hybrid?code=c0de&state={state}"
                ))
                .body(Body::empty())
                .unwrap();
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{state}");
            assert!(res.headers().get("location").is_none(), "{state}");
        }
    }

    fn location(res: &axum::response::Response) -> String {
        res.headers()
            .get("location")
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default()
    }

    fn set_cookies(res: &axum::response::Response) -> Vec<String> {
        res.headers()
            .get_all("set-cookie")
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect()
    }

    fn microsoft_state() -> Arc<AppState> {
        state_with_secrets(serde_json::json!({
            "jwt_secret": "test",
            "microsoft_client_id": "ms-client-1",
            "microsoft_client_secret": "never-shown",
        }))
    }

    fn get_req(uri: &str, cookies: &str) -> Request<Body> {
        let mut b = Request::builder().uri(uri);
        if !cookies.is_empty() {
            b = b.header("cookie", cookies);
        }
        b.header("x-forwarded-for", "203.0.113.9")
            .body(Body::empty())
            .unwrap()
    }

    /// Without the deployment's app registration, Microsoft goes back to the
    /// sign-in screen with not_set_up, never to Microsoft with no client.
    #[tokio::test]
    async fn microsoft_without_a_client_is_not_set_up() {
        let app = build_app(hosted_state());
        for path in [
            "/auth/microsoft",
            "/auth/microsoft/callback?code=c&state=S1",
        ] {
            let res = app.clone().oneshot(get_req(path, "")).await.unwrap();
            let to = location(&res);
            assert!(
                to.ends_with("?signin_error=not_set_up&provider=microsoft"),
                "{path}: {to}"
            );
            assert!(!to.contains("microsoftonline"), "{to}");
        }
    }

    /// The trip to Microsoft: the common endpoint, our client, S256 PKCE, a
    /// nonce, and the state in the URL equal to the state cookie.
    #[tokio::test]
    async fn microsoft_sign_in_starts_with_pkce_a_nonce_and_the_state_cookie() {
        let st = microsoft_state();
        let app = build_app(st.clone());
        let res = app
            .clone()
            .oneshot(get_req("/auth/microsoft", ""))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SEE_OTHER);
        let to = url::Url::parse(&location(&res)).unwrap();
        assert_eq!(to.host_str(), Some("login.microsoftonline.com"));
        assert_eq!(to.path(), "/common/oauth2/v2.0/authorize");
        let q: std::collections::HashMap<_, _> = to.query_pairs().into_owned().collect();
        assert_eq!(q["client_id"], "ms-client-1");
        assert_eq!(q["response_type"], "code");
        assert_eq!(q["code_challenge_method"], "S256");
        assert_eq!(q["scope"], "openid email profile");
        assert!(q["redirect_uri"].ends_with("/auth/microsoft/callback"));
        assert!(
            !to.as_str().contains("never-shown"),
            "the secret never leaves"
        );
        let cookies = set_cookies(&res);
        let state_c = cookies
            .iter()
            .find(|c| c.starts_with("__Host-oauth_state_ms="))
            .unwrap();
        let flow_c = cookies
            .iter()
            .find(|c| c.starts_with("__Host-oauth_flow_ms="))
            .unwrap();
        assert_eq!(
            state_c.split(';').next().unwrap(),
            format!("__Host-oauth_state_ms={}", q["state"])
        );
        let flow = routes::oidc_signin::read_flow(
            routes::oauth_signin::Provider::Microsoft,
            flow_c.split(';').next().unwrap(),
            "test",
        )
        .unwrap();
        assert_eq!(q["nonce"], flow.nonce);
        assert_eq!(
            q["code_challenge"],
            routes::oidc_signin::pkce_challenge(&flow.verifier)
        );
        assert!(!to.as_str().contains(&flow.verifier));
    }

    /// Every callback failure before the provider is asked lands on the
    /// sign-in screen with its code.
    #[tokio::test]
    async fn microsoft_and_okta_callbacks_fail_back_to_the_sign_in_screen() {
        let app = build_app(microsoft_state());
        let cases = [
            (
                "/auth/microsoft/callback?error=access_denied&state=S1",
                "",
                "cancelled",
                "microsoft",
            ),
            (
                "/auth/microsoft/callback?code=c&state=S1",
                "",
                "expired",
                "microsoft",
            ),
            (
                "/auth/microsoft/callback?code=c&state=S2",
                "__Host-oauth_state_ms=S1",
                "expired",
                "microsoft",
            ),
            // The state matches but there is no signed flow cookie.
            (
                "/auth/microsoft/callback?code=c&state=S1",
                "__Host-oauth_state_ms=S1",
                "expired",
                "microsoft",
            ),
            (
                "/auth/microsoft/callback?code=c&state=S1",
                "__Host-oauth_state_ms=S1; __Host-oauth_flow_ms=forged",
                "expired",
                "microsoft",
            ),
            (
                "/auth/okta/callback?error=access_denied&state=S1",
                "",
                "cancelled",
                "okta",
            ),
            (
                "/auth/okta/callback?code=c&state=S1",
                "__Host-oauth_state_okta=S1",
                "expired",
                "okta",
            ),
            (
                "/auth/okta/callback?state=S1",
                "__Host-oauth_state_okta=S1",
                "provider",
                "okta",
            ),
        ];
        for (path, cookies, code, provider) in cases {
            let res = app.clone().oneshot(get_req(path, cookies)).await.unwrap();
            assert_eq!(res.status(), StatusCode::FOUND, "{path}");
            let to = location(&res);
            assert!(
                to.ends_with(&format!("?signin_error={code}&provider={provider}")),
                "{path} {cookies}: {to}"
            );
        }
    }

    /// Okta's form with something that isn't an email: back with okta_not_found.
    #[tokio::test]
    async fn okta_needs_an_email() {
        let app = build_app(hosted_state());
        for body in ["email=", "email=not-an-email", ""] {
            let req = Request::builder()
                .method("POST")
                .uri("/auth/okta")
                .header("content-type", "application/x-www-form-urlencoded")
                .header("x-forwarded-for", "203.0.113.9")
                .body(Body::from(body))
                .unwrap();
            let res = app.clone().oneshot(req).await.unwrap();
            assert!(
                location(&res).ends_with("?signin_error=okta_not_found&provider=okta"),
                "{body}: {}",
                location(&res)
            );
        }
    }

    /// A Test sign-in link that isn't ours (or is old) goes back to Settings.
    #[tokio::test]
    async fn an_okta_test_link_must_be_signed() {
        let app = build_app(hosted_state());
        for q in ["", "?ticket=", "?ticket=abc.def.ghi"] {
            let res = app
                .clone()
                .oneshot(get_req(&format!("/auth/okta/test{q}"), ""))
                .await
                .unwrap();
            assert!(
                location(&res).ends_with("/settings/sign-in/?okta_test=failed&reason=expired#okta"),
                "{q}: {}",
                location(&res)
            );
        }
    }
}
