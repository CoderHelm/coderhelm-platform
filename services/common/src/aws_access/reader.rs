//! The reads a team grants on its AWS access page, through the team's role:
//! any resource type through AWS Cloud Control (`list` and `get`, read-only;
//! each also needs the service's own read, which the scope grants),
//! Security Hub findings and Cost Explorer. Plus the two checks of the
//! access itself: what the access stack holds, and whether a run's need is
//! granted now (IAM's policy simulator on the role).
//!
//! What comes back is redacted before it goes anywhere ([`redact`]): any
//! field named like an environment, a password, a secret, a token, a key
//! or user data is replaced, so a function's environment variables never
//! reach a person, a log or a model even though AWS returns them.

use serde_json::{json, Value};

use super::Access;
use crate::live::aws::Session;

macro_rules! client {
    ($krate:ident, $s:expr, $region:expr) => {{
        use $krate::config::{BehaviorVersion, Credentials, Region};
        let s: &Session = $s;
        let creds = Credentials::new(
            &s.access_key_id,
            &s.secret_access_key,
            Some(s.session_token.clone()),
            None,
            "coderhelm-team-role",
        );
        $krate::Client::from_conf(
            $krate::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new($region))
                .credentials_provider(creds)
                .build(),
        )
    }};
}

/// Most resources one list returns.
pub const MAX_RESOURCES: usize = 200;
/// Most findings one read returns.
pub const MAX_FINDINGS: i32 = 50;

/// What a read got: the text for the agent, the run page's line, and the
/// refusal when the role lacks the read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Got {
    pub text: String,
    /// "Read 29 routes from API Gateway".
    pub summary: String,
    pub count: usize,
    pub empty: bool,
}

/// A read that didn't work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failed {
    /// AWS refused the role: the action and resource it named.
    Refused {
        action: String,
        resource: String,
        message: String,
    },
    /// Anything else, in a line.
    Other(String),
}

impl Failed {
    fn of<E, R>(e: &aws_smithy_runtime_api::client::result::SdkError<E, R>) -> Failed
    where
        E: std::error::Error + aws_smithy_types::error::metadata::ProvideErrorMetadata + 'static,
        R: std::fmt::Debug,
    {
        let detail = crate::aws_error::detail(e);
        match super::refused_in(&detail) {
            Some((action, resource)) => Failed::Refused {
                action,
                resource,
                message: crate::truncate_str(&detail, 400).to_string(),
            },
            None if crate::aws_error::kind(e).contains("AccessDenied") => Failed::Refused {
                action: String::new(),
                resource: String::new(),
                message: crate::truncate_str(&detail, 400).to_string(),
            },
            None => Failed::Other(crate::truncate_str(&detail, 400).to_string()),
        }
    }
}

const SECRET_WORDS: &[&str] = &[
    "environment",
    "variables",
    "password",
    "secret",
    "token",
    "credential",
    "privatekey",
    "private_key",
    "userdata",
    "user_data",
    "connectionstring",
    "apikey",
    "api_key",
    "authorization",
];

/// Pure: `v` with every field named like a secret replaced.
pub fn redact(v: &Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, x)| {
                    let lk = k.to_ascii_lowercase().replace('-', "");
                    if SECRET_WORDS.iter().any(|w| lk.contains(w)) {
                        (k.clone(), json!("[not read by CoderHelm]"))
                    } else {
                        (k.clone(), redact(x))
                    }
                })
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(redact).collect()),
        x => x.clone(),
    }
}

/// Pure: what a Cloud Control type is, in words: ("route", "API Gateway")
/// for `AWS::ApiGatewayV2::Route`.
pub fn type_words(type_name: &str) -> (String, String) {
    let parts: Vec<&str> = type_name.split("::").collect();
    let svc = parts.get(1).copied().unwrap_or(type_name);
    let noun = parts.get(2).copied().unwrap_or("resource");
    let service = match svc {
        "ApiGateway" | "ApiGatewayV2" => "API Gateway",
        "WAFv2" => "WAF",
        "Logs" => "CloudWatch Logs",
        "CloudWatch" => "CloudWatch",
        "SecurityHub" => "Security Hub",
        other => other,
    };
    let noun = match noun {
        "RestApi" => "REST API".to_string(),
        "Api" => "API".to_string(),
        "WebACL" => "web ACL".to_string(),
        "DBCluster" => "DB cluster".to_string(),
        "DBInstance" => "DB instance".to_string(),
        n => {
            let mut w = String::new();
            for (i, c) in n.char_indices() {
                if c.is_ascii_uppercase()
                    && i > 0
                    && !n[..i].ends_with(|p: char| p.is_ascii_uppercase())
                {
                    w.push(' ');
                }
                w.push(c.to_ascii_lowercase());
            }
            w
        }
    };
    (noun, service.to_string())
}

fn plural(n: usize, noun: &str) -> String {
    if n == 1 {
        return format!("1 {noun}");
    }
    let many = if noun.ends_with('s') || noun.ends_with('x') {
        format!("{noun}es")
    } else if noun.ends_with('y') && !noun.ends_with("ey") {
        format!("{}ies", &noun[..noun.len() - 1])
    } else {
        format!("{noun}s")
    };
    format!("{n} {many}")
}

/// Pure: the run page's line for a list or a get of `type_name`.
pub fn summary(type_name: &str, count: usize, got_one: bool) -> String {
    let (noun, service) = type_words(type_name);
    if got_one {
        format!("Read a {noun} from {service}")
    } else {
        format!("Read {} from {service}", plural(count, &noun))
    }
}

/// A Cloud Control type name (`AWS::Service::Thing`).
pub fn is_type(t: &str) -> bool {
    let p: Vec<&str> = t.split("::").collect();
    p.len() == 3
        && p[0] == "AWS"
        && p[1..]
            .iter()
            .all(|x| !x.is_empty() && x.chars().all(|c| c.is_ascii_alphanumeric()))
}

/// Lists resources of `type_name` (with `parent`, the properties a child
/// type needs, `{"ApiId": "a1b2c3"}`), or gets one by `identifier`.
pub async fn resources(
    s: &Session,
    region: &str,
    type_name: &str,
    identifier: Option<&str>,
    parent: Option<&Value>,
) -> Result<Got, Failed> {
    if !is_type(type_name) {
        return Err(Failed::Other(format!(
            "{type_name} isn't a resource type: write it as AWS::Service::Thing (AWS::ApiGatewayV2::Route)."
        )));
    }
    let cc = client!(aws_sdk_cloudcontrol, s, region.to_string());
    if let Some(id) = identifier.map(str::trim).filter(|i| !i.is_empty()) {
        let out = cc
            .get_resource()
            .type_name(type_name)
            .identifier(id)
            .send()
            .await
            .map_err(|e| Failed::of(&e))?;
        let props = out
            .resource_description()
            .and_then(|d| d.properties())
            .and_then(|p| serde_json::from_str::<Value>(p).ok())
            .unwrap_or(Value::Null);
        return Ok(Got {
            text: serde_json::to_string_pretty(
                &json!({ "identifier": id, "properties": redact(&props) }),
            )
            .unwrap_or_default(),
            summary: summary(type_name, 1, true),
            count: 1,
            empty: props.is_null(),
        });
    }
    let mut items: Vec<Value> = Vec::new();
    let mut next: Option<String> = None;
    loop {
        let mut req = cc.list_resources().type_name(type_name).max_results(100);
        if let Some(p) = parent.filter(|p| p.is_object()) {
            req = req.resource_model(p.to_string());
        }
        if let Some(t) = next.take() {
            req = req.next_token(t);
        }
        let out = req.send().await.map_err(|e| Failed::of(&e))?;
        for d in out.resource_descriptions() {
            let props = d
                .properties()
                .and_then(|p| serde_json::from_str::<Value>(p).ok())
                .unwrap_or(Value::Null);
            items.push(json!({ "identifier": d.identifier(), "properties": redact(&props) }));
        }
        match out.next_token() {
            Some(t) if !t.is_empty() && items.len() < MAX_RESOURCES => next = Some(t.to_string()),
            _ => break,
        }
    }
    items.truncate(MAX_RESOURCES);
    let n = items.len();
    Ok(Got {
        text: serde_json::to_string_pretty(&json!({ "count": n, "resources": items }))
            .unwrap_or_default(),
        summary: summary(type_name, n, false),
        count: n,
        empty: n == 0,
    })
}

/// Security Hub's active findings, newest first, optionally by severity
/// (`CRITICAL`, `HIGH`, ...), a resource (an ARN or its start) or words in
/// the title.
pub async fn findings(
    s: &Session,
    region: &str,
    severity: Option<&str>,
    resource: Option<&str>,
    title: Option<&str>,
    limit: i32,
) -> Result<Got, Failed> {
    use aws_sdk_securityhub::types::{
        AwsSecurityFindingFilters, SortCriterion, SortOrder, StringFilter, StringFilterComparison,
    };
    let sh = client!(aws_sdk_securityhub, s, region.to_string());
    let f =
        |v: &str, c: StringFilterComparison| StringFilter::builder().value(v).comparison(c).build();
    let mut filters = AwsSecurityFindingFilters::builder()
        .record_state(f("ACTIVE", StringFilterComparison::Equals));
    if let Some(sev) = severity.map(str::trim).filter(|x| !x.is_empty()) {
        filters =
            filters.severity_label(f(&sev.to_ascii_uppercase(), StringFilterComparison::Equals));
    }
    if let Some(r) = resource.map(str::trim).filter(|x| !x.is_empty()) {
        filters = filters.resource_id(f(r, StringFilterComparison::Prefix));
    }
    if let Some(t) = title.map(str::trim).filter(|x| !x.is_empty()) {
        filters = filters.title(f(t, StringFilterComparison::Contains));
    }
    let out = sh
        .get_findings()
        .filters(filters.build())
        .sort_criteria(
            SortCriterion::builder()
                .field("UpdatedAt")
                .sort_order(SortOrder::Descending)
                .build(),
        )
        .max_results(limit.clamp(1, MAX_FINDINGS))
        .send()
        .await
        .map_err(|e| Failed::of(&e))?;
    let lines: Vec<String> = out
        .findings()
        .iter()
        .map(|x| {
            let sev = x
                .severity()
                .and_then(|s| s.label())
                .map(|l| l.as_str().to_string())
                .unwrap_or_default();
            let res: Vec<String> = x
                .resources()
                .iter()
                .map(|r| format!("{} {}", r.r#type().unwrap_or(""), r.id().unwrap_or("")))
                .collect();
            let control = x
                .compliance()
                .and_then(|c| c.security_control_id())
                .unwrap_or("");
            format!(
                "[{sev}] {}{} | {} | updated {} | {}",
                x.title().unwrap_or(""),
                if control.is_empty() {
                    String::new()
                } else {
                    format!(" ({control})")
                },
                res.join("; "),
                x.updated_at().unwrap_or(""),
                crate::truncate_str(x.description().unwrap_or(""), 300)
            )
        })
        .collect();
    let n = lines.len();
    Ok(Got {
        text: if n == 0 {
            "No active findings match.".into()
        } else {
            lines.join("\n")
        },
        summary: format!("Read {} from Security Hub", plural(n, "finding")),
        count: n,
        empty: n == 0,
    })
}

/// Costs by service (or usage type) per month or day between two dates
/// (`YYYY-MM-DD`, the end exclusive), unblended.
pub async fn costs(
    s: &Session,
    start: &str,
    end: &str,
    daily: bool,
    by_usage_type: bool,
) -> Result<Got, Failed> {
    use aws_sdk_costexplorer::types::{
        DateInterval, Granularity, GroupDefinition, GroupDefinitionType,
    };
    let ok_date = |d: &str| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").is_ok();
    if !ok_date(start) || !ok_date(end) || start >= end {
        return Err(Failed::Other(
            "Give since and until as dates (2026-11-01), since before until.".into(),
        ));
    }
    // Cost Explorer has one endpoint.
    let ce = client!(aws_sdk_costexplorer, s, "us-east-1".to_string());
    let out = ce
        .get_cost_and_usage()
        .time_period(
            DateInterval::builder()
                .start(start)
                .end(end)
                .build()
                .map_err(|e| Failed::Other(e.to_string()))?,
        )
        .granularity(if daily {
            Granularity::Daily
        } else {
            Granularity::Monthly
        })
        .metrics("UnblendedCost")
        .group_by(
            GroupDefinition::builder()
                .r#type(GroupDefinitionType::Dimension)
                .key(if by_usage_type {
                    "USAGE_TYPE"
                } else {
                    "SERVICE"
                })
                .build(),
        )
        .send()
        .await
        .map_err(|e| Failed::of(&e))?;
    let mut lines = Vec::new();
    for r in out.results_by_time() {
        let when = r
            .time_period()
            .map(|p| p.start().to_string())
            .unwrap_or_default();
        let mut groups: Vec<(f64, String)> = r
            .groups()
            .iter()
            .filter_map(|g| {
                let amount = g
                    .metrics()
                    .and_then(|m| m.get("UnblendedCost"))
                    .and_then(|m| m.amount())
                    .and_then(|a| a.parse::<f64>().ok())?;
                Some((amount, g.keys().join(" ")))
            })
            .filter(|(a, _)| *a >= 0.01)
            .collect();
        groups.sort_by(|a, b| b.0.total_cmp(&a.0));
        for (a, k) in groups.into_iter().take(25) {
            lines.push(format!("{when} {k}: ${a:.2}"));
        }
    }
    let n = lines.len();
    Ok(Got {
        text: if n == 0 {
            "No costs in that window.".into()
        } else {
            lines.join("\n")
        },
        summary: format!("Read {} from Cost Explorer", plural(n, "cost line")),
        count: n,
        empty: n == 0,
    })
}

/// What the access stack on `role` holds and its status: `Ok(None)` when
/// there is no such stack.
pub async fn stack(
    s: &Session,
    region: &str,
    role: &str,
) -> Result<Option<(Access, String)>, String> {
    let cf = client!(aws_sdk_cloudformation, s, region.to_string());
    match cf
        .describe_stacks()
        .stack_name(super::stack_name(role))
        .send()
        .await
    {
        Ok(out) => {
            let Some(st) = out.stacks().first() else {
                return Ok(None);
            };
            let status = st
                .stack_status()
                .map(|x| x.as_str().to_string())
                .unwrap_or_default();
            if status == "DELETE_COMPLETE" {
                return Ok(None);
            }
            let params: Vec<(String, String)> = st
                .parameters()
                .iter()
                .map(|p| {
                    (
                        p.parameter_key().unwrap_or_default().to_string(),
                        p.parameter_value().unwrap_or_default().to_string(),
                    )
                })
                .collect();
            Ok(Some((super::from_params(&params), status)))
        }
        Err(e) => {
            let d = crate::aws_error::detail(&e);
            if d.contains("does not exist") {
                Ok(None)
            } else {
                Err(crate::truncate_str(&d, 300).to_string())
            }
        }
    }
}

/// Whether the role may now take what `need` asks for (IAM's policy
/// simulator on the role itself): `None` when the simulator didn't answer.
pub async fn granted(s: &Session, role_arn: &str, need: &super::Need) -> Option<bool> {
    let iam = client!(aws_sdk_iam, s, "us-east-1".to_string());
    let actions = need.actions();
    if actions.is_empty() {
        return None;
    }
    let out = iam
        .simulate_principal_policy()
        .policy_source_arn(role_arn)
        .set_action_names(Some(actions))
        .resource_arns(need.resource_or_all())
        .send()
        .await
        .ok()?;
    use aws_sdk_iam::types::PolicyEvaluationDecisionType as D;
    Some(
        !out.evaluation_results().is_empty()
            && out
                .evaluation_results()
                .iter()
                .all(|e| matches!(e.eval_decision(), D::Allowed)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_secret_named_field_never_leaves_the_reader() {
        let v = json!({
            "FunctionName": "orders",
            "Environment": { "Variables": { "DB_PASSWORD": "hunter2" } },
            "Routes": [{ "RouteKey": "GET /orders", "AuthorizationType": "JWT" }],
            "UserData": "IyEvYmluL2Jhc2g=",
            "MasterUserPassword": "x",
        });
        let r = redact(&v);
        let s = r.to_string();
        assert!(
            !s.contains("hunter2") && !s.contains("IyEv") && !s.contains("\"x\""),
            "{s}"
        );
        assert_eq!(r["FunctionName"], "orders");
        assert_eq!(r["Routes"][0]["RouteKey"], "GET /orders");
    }

    #[test]
    fn the_run_page_line_says_what_was_read() {
        assert_eq!(
            summary("AWS::ApiGatewayV2::Route", 29, false),
            "Read 29 routes from API Gateway"
        );
        assert_eq!(
            summary("AWS::ApiGateway::RestApi", 2, false),
            "Read 2 REST APIs from API Gateway"
        );
        assert_eq!(
            summary("AWS::Lambda::Function", 1, true),
            "Read a function from Lambda"
        );
        assert_eq!(
            summary("AWS::WAFv2::WebACL", 3, false),
            "Read 3 web ACLs from WAF"
        );
        assert_eq!(
            summary("AWS::ECS::Service", 1, false),
            "Read 1 service from ECS"
        );
        assert_eq!(
            summary("AWS::Lambda::Alias", 4, false),
            "Read 4 aliases from Lambda"
        );
        assert_eq!(
            summary("AWS::SQS::Queue", 0, false),
            "Read 0 queues from SQS"
        );
        assert!(is_type("AWS::ApiGatewayV2::Route"));
        assert!(
            !is_type("AWS::ApiGatewayV2") && !is_type("Custom::X::Y") && !is_type("AWS::A::B c")
        );
    }
}
