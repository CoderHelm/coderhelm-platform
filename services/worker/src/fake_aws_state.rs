//! The worker's own state against the AWS stand-in the gateway's tests use
//! (`crate::fake_aws`), for replays of whole runs (`crate::replay_local`).

use serde_json::json;

/// The worker's state with every AWS client pointed at the stand-in.
pub fn state(url: &str) -> crate::WorkerState {
    state_with(url, reqwest::Client::new(), "")
}

/// The same, with the HTTP client GitHub is called with and the app's key.
pub fn state_with(url: &str, http: reqwest::Client, app_key: &str) -> crate::WorkerState {
    use aws_sdk_dynamodb::config::{Credentials, SharedCredentialsProvider};
    let aws = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .endpoint_url(url)
        .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
            "AKIDTEST", "secret", None, None, "test",
        )))
        .build();
    let named = |n: &str| n.to_string();
    crate::WorkerState {
        dynamo: aws_sdk_dynamodb::Client::new(&aws),
        s3: aws_sdk_s3::Client::new(&aws),
        ses: aws_sdk_sesv2::Client::new(&aws),
        bedrock: aws_sdk_bedrockruntime::Client::new(&aws),
        lambda: aws_sdk_lambda::Client::new(&aws),
        kms: aws_sdk_kms::Client::new(&aws),
        sts: aws_sdk_sts::Client::new(&aws),
        sqs: aws_sdk_sqs::Client::new(&aws),
        codebuild: aws_sdk_codebuild::Client::new(&aws),
        logs: aws_sdk_cloudwatchlogs::Client::new(&aws),
        scheduler: common::plugins::schedule::aws_sdk_scheduler::Client::new(&aws),
        route53: aws_sdk_route53::Client::new(&aws),
        http,
        config: crate::models::Config {
            stage: named("test"),
            plugin_schedule_group: String::new(),
            plugin_scheduler_role_arn: String::new(),
            ticket_queue_arn: String::new(),
            table_name: named("main"),
            teams_table_name: named("teams"),
            runs_table_name: named("runs"),
            analytics_table_name: named("analytics"),
            users_table_name: named("users"),
            plans_table_name: named("plans"),
            jira_config_table_name: named("jira-config"),
            repos_table_name: named("repos"),
            settings_table_name: named("settings"),
            aws_insights_table_name: String::new(),
            infra_table_name: named("infra"),
            mcp_configs_table_name: named("mcp-configs"),
            traces_table_name: named("traces"),
            checkpoints_table_name: named("checkpoints"),
            events_table_name: named("events"),
            bucket_name: named("bucket"),
            secrets_name: String::new(),
            model_id: named("claude-sonnet-5-5"),
            light_model_id: named("claude-sonnet-5-5"),
            ses_from_address: named("CoderHelm <noreply@coderhelm.example>"),
            ses_template_prefix: named("test"),
            mcp_proxy_function_name: String::new(),
            secrets_key_id: named("key"),
            ci_fix_queue_url: format!("{url}/queue/ci-fix"),
            ticket_queue_url: format!("{url}/queue/tickets"),
            feedback_queue_url: format!("{url}/queue/feedback"),
            webhook_queue_url: String::new(),
            dlq_url: String::new(),
            sandbox_bucket_name: named("sandbox"),
            sandbox_project_name: named("sandbox"),
            tests_table_name: named("tests"),
            weekly_summary_enabled: false,
            weekly_summary_listed_teams_only: true,
        },
        secrets: serde_json::from_value(json!({
            "github_app_id": "1",
            "github_private_key": app_key,
            "jwt_secret": "test-jwt-secret",
        }))
        .expect("the test secrets read"),
    }
}
