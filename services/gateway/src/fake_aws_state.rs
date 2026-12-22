//! The gateway's own state against the AWS stand-in (`crate::fake_aws`). The
//! worker's replays use the same stand-in with a state of their own.

use serde_json::json;
use std::sync::Arc;

/// The gateway's state with every AWS client pointed at the stand-in.
pub fn state(url: &str) -> Arc<crate::AppState> {
    state_with(url, |_| {})
}

/// The same, with every table named as its deployment's suffix (`users`,
/// `plans`, `mcp-configs`; the main table is `main`), so a test can map
/// each call to the table the infrastructure creates.
pub fn state_all_tables(url: &str) -> Arc<crate::AppState> {
    state_with(url, |c| {
        for (field, name) in [
            (&mut c.runs_table_name, "runs"),
            (&mut c.analytics_table_name, "analytics"),
            (&mut c.events_table_name, "events"),
            (&mut c.jira_tokens_table_name, "jira-tokens"),
            (&mut c.jira_events_table_name, "jira-events"),
            (&mut c.plans_table_name, "plans"),
            (&mut c.jira_config_table_name, "jira-config"),
            (&mut c.aws_insights_table_name, "aws-insights"),
            (&mut c.infra_table_name, "infra"),
            (&mut c.banners_table_name, "banners"),
            (&mut c.mcp_configs_table_name, "mcp-configs"),
            (&mut c.waitlist_table_name, "waitlist"),
            (&mut c.traces_table_name, "traces"),
            (&mut c.tests_table_name, "tests"),
        ] {
            *field = name.to_string();
        }
    })
}

fn state_with(url: &str, tweak: impl FnOnce(&mut crate::models::Config)) -> Arc<crate::AppState> {
    use aws_sdk_dynamodb::config::{Credentials, SharedCredentialsProvider};
    let aws = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .endpoint_url(url)
        .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
            "AKIDTEST", "secret", None, None, "test",
        )))
        .build();
    let secrets: crate::models::Secrets = serde_json::from_value(json!({
        "jwt_secret": "test-jwt-secret-for-the-okta-rule",
        // The deployment's own Entra app (no request reaches Microsoft:
        // the tests stop at the redirect or start after the token).
        "microsoft_client_id": "ms-client",
        "microsoft_client_secret": "ms-secret",
    }))
    .unwrap();
    let mut state = crate::AppState {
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
        config: crate::models::Config {
            table_name: "main".into(),
            teams_table_name: "teams".into(),
            users_table_name: "users".into(),
            settings_table_name: "settings".into(),
            repos_table_name: "repos".into(),
            bucket_name: "bucket".into(),
            ticket_queue_url: format!("{url}/queue/tickets"),
            cognito_user_pool_id: "pool".into(),
            cognito_client_id: "client".into(),
            secrets_key_id: "key".into(),
            ..Default::default()
        },
        cognito_client_secret: "cognito-secret".into(),
    };
    tweak(&mut state.config);
    Arc::new(state)
}
