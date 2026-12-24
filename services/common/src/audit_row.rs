//! One row of the team's audit log (`pk = <team_id>`,
//! `sk = ROLE_AUDIT#<time>#<id>`), as the gateway writes it for what people do
//! and the worker for what CoderHelm does under a setting of theirs.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;

pub const PREFIX: &str = "ROLE_AUDIT#";
/// How long a row is kept.
pub const DAYS: i64 = 365;

pub struct Row<'a> {
    pub team_id: &'a str,
    /// Who, as a person reads it, and the id behind it.
    pub actor: &'a str,
    pub actor_id: &'a str,
    pub action: &'a str,
    pub role_id: &'a str,
    pub role_name: &'a str,
    pub detail: &'a str,
}

/// The item to write, at the time it is made.
pub fn item(r: &Row<'_>) -> HashMap<String, AttributeValue> {
    let now = chrono::Utc::now();
    let at = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let ttl = (now + chrono::Duration::days(DAYS)).timestamp();
    let s = |v: &str| AttributeValue::S(v.to_string());
    HashMap::from([
        ("pk".to_string(), s(r.team_id)),
        (
            "sk".to_string(),
            s(&format!("{PREFIX}{at}#{}", ulid::Ulid::new())),
        ),
        ("record_type".to_string(), s("role_audit")),
        ("at".to_string(), s(&at)),
        ("actor".to_string(), s(r.actor)),
        ("actor_id".to_string(), s(r.actor_id)),
        ("action".to_string(), s(r.action)),
        ("role_id".to_string(), s(r.role_id)),
        ("role_name".to_string(), s(r.role_name)),
        ("detail".to_string(), s(crate::truncate_str(r.detail, 1000))),
        ("ttl".to_string(), AttributeValue::N(ttl.to_string())),
    ])
}
