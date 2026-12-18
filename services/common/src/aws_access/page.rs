//! The AWS access page's views, pure: what one account's page shows, and
//! what the catalog search returns. The gateway serves them; the
//! dashboard's tests read fixtures written from them.

use serde_json::{json, Value};

use super::{self as access, Access, Custom, Kind};
use crate::live::aws::AwsTarget;
use crate::live::aws_account::AwsAccount;

pub fn custom_view(c: &Custom, applied: Option<&Access>) -> Value {
    json!({
        "actions": c.actions,
        "resources": c.resources,
        "note": c.note,
        "words": access::custom_words(c),
        "applied": applied.is_some_and(|a| a.custom.iter().any(|x| x.actions == c.actions && x.resources == c.resources)),
    })
}

/// Pure: the page's view of one account's access.
pub fn view(a: &AwsAccount, sources: &[(String, AwsTarget)], template_url: &str) -> Value {
    let role = a.access_role();
    let applied = a.access_applied.as_ref();
    let exists = applied.is_some();
    let scopes: Vec<Value> = access::SCOPES
        .iter()
        .map(|s| {
            json!({
                "key": s.key,
                "name": s.name,
                "short": s.short,
                "reads": s.reads,
                "never": s.never,
                "on": a.access.has(s.key),
                "applied": applied.is_some_and(|x| x.has(s.key)),
                "statements": s.statements.iter().map(|st| json!({ "actions": st.actions, "resources": st.resources })).collect::<Vec<_>>(),
            })
        })
        .collect();
    let databases: Vec<Value> = sources
        .iter()
        .filter(|(_, t)| {
            t.account() == a.account && (!t.cluster_arn.is_empty() || !t.cluster_id.is_empty())
        })
        .map(|(name, t)| {
            json!({
                "name": name,
                "kind": if t.engine == "redshift" { "warehouse" } else { "database" },
            })
        })
        .collect();
    let adopt: Vec<Value> = access::adoptable(a, sources)
        .into_iter()
        .map(|(role, names)| json!({ "role": role, "sources": names }))
        .collect();
    json!({
        "account": a.account,
        "region": a.region,
        "connected_role": a.role_arn.rsplit('/').next().unwrap_or_default(),
        "role": role,
        "scopes": scopes,
        "buckets": a.access.buckets,
        "applied_buckets": applied.map(|x| x.buckets.clone()).unwrap_or_default(),
        "added": a.access.custom.iter().map(|c| custom_view(c, applied)).collect::<Vec<_>>(),
        "stack": {
            "name": access::stack_name(&role),
            "exists": exists,
            "status": a.access_stack_status,
            "checked_at": a.access_checked_at,
        },
        "pending": a.access_pending(),
        "changes": access::changes(applied, &a.access),
        "diff": access::diff(applied, &a.access, &a.account, &role),
        "update": {
            "quick_create_url": (!exists).then(|| access::quick_create_url(template_url, &a.region, &a.access, &role)),
            "command": access::cli_command(template_url, &a.region, &a.access, &role, exists),
            "cloudshell_url": access::cloudshell_url(&a.region),
            "template_url": template_url,
        },
        "adopt": adopt,
        "databases": databases,
        "never": access::NEVER.iter().map(|(a, why)| json!({ "action": a, "why": why })).collect::<Vec<_>>(),
    })
}

pub fn action_view(prefix: &str, name: &str, kind: Kind) -> Value {
    let full = format!("{prefix}:{name}");
    let why = access::check_action(&full).err();
    json!({
        "action": full,
        "name": name,
        "kind": match kind { Kind::List => "list", Kind::Read => "read", Kind::Data => "data", Kind::Write => "write" },
        "allowed": why.is_none(),
        "why": why,
    })
}

/// Pure: the catalog's answer: services whose prefix or name match `q`,
/// each with its read actions; with `service`, every action of it. Actions
/// CoderHelm never takes are listed with why.
pub fn catalog_view(q: &str, service: &str) -> Value {
    let q = q.trim().to_ascii_lowercase();
    if !service.trim().is_empty() {
        let Some(s) = access::service(service.trim()) else {
            return json!({ "services": [] });
        };
        return json!({ "services": [{
            "prefix": s.prefix,
            "name": s.name,
            "actions": s.actions.iter().filter(|(_, k)| *k != Kind::Write).map(|(n, k)| action_view(&s.prefix, n, *k)).collect::<Vec<_>>(),
        }]});
    }
    let mut out: Vec<Value> = Vec::new();
    for s in access::catalog() {
        let svc_match =
            q.is_empty() || s.prefix.contains(&q) || s.name.to_ascii_lowercase().contains(&q);
        let actions: Vec<Value> = s
            .actions
            .iter()
            .filter(|(_, k)| *k != Kind::Write)
            .filter(|(n, _)| svc_match || n.to_ascii_lowercase().contains(&q))
            .take(if q.is_empty() { 0 } else { 60 })
            .map(|(n, k)| action_view(&s.prefix, n, *k))
            .collect();
        if svc_match || !actions.is_empty() {
            out.push(json!({
                "prefix": s.prefix,
                "name": s.name,
                "count": s.actions.iter().filter(|(_, k)| *k != Kind::Write).count(),
                "actions": actions,
            }));
        }
        if out.len() >= 25 {
            break;
        }
    }
    json!({ "services": out })
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str =
        "https://coderhelm-public.s3.amazonaws.com/launch/v1.4.0/coderhelm-aws-access.yaml";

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

    fn sources() -> Vec<(String, AwsTarget)> {
        vec![(
            "Orders database".to_string(),
            AwsTarget {
                role_arn: "arn:aws:iam::123456789012:role/CoderhelmReadOnly".into(),
                external_id: "y".into(),
                region: "us-east-1".into(),
                cluster_arn: "arn:aws:rds:us-east-1:123456789012:cluster:orders-db".into(),
                ..Default::default()
            },
        )]
    }

    /// The dashboard's tests read these (`AWS_ACCESS_FIXTURES=<dir>`), so
    /// its pages are checked against what the gateway really serves.
    #[test]
    fn the_pages_fixtures() {
        let a = account();
        let fresh = view(&a, &sources(), URL);
        assert_eq!(
            fresh["scopes"].as_array().unwrap().len(),
            access::SCOPES.len()
        );
        let mut pending = a.clone();
        pending.access_applied = Some(Access {
            scopes: vec!["cloudwatch".into()],
            ..Default::default()
        });
        pending.access_stack_status = "CREATE_COMPLETE".into();
        pending.access_checked_at = "2026-12-17T14:02:00Z".into();
        pending.access = access::check(&Access {
            scopes: vec![
                "cloudwatch".into(),
                "apigateway".into(),
                "securityhub".into(),
            ],
            buckets: vec!["exports-example".into()],
            custom: vec![Custom {
                actions: vec!["sqs:ListQueues".into(), "sqs:GetQueueAttributes".into()],
                resources: vec!["arn:aws:sqs:us-east-1:123456789012:orders-*".into()],
                note: String::new(),
            }],
            role: String::new(),
        })
        .unwrap();
        let waiting = view(&pending, &sources(), URL);
        assert_eq!(waiting["pending"], true);
        assert!(waiting["update"]["quick_create_url"].is_null());
        let mut first = a.clone();
        first.access = Access {
            scopes: vec!["apigateway".into(), "securityhub".into()],
            ..Default::default()
        };
        let created = view(&first, &sources(), URL);
        assert!(created["update"]["quick_create_url"].is_string());
        let mut done = pending.clone();
        done.access_applied = Some(done.access.clone());
        let applied = view(&done, &sources(), URL);
        assert_eq!(applied["pending"], false);
        let picked = vec![custom_view(
            &access::check_custom(&Custom {
                actions: vec!["sqs:ListQueues".into(), "sqs:GetQueueAttributes".into()],
                resources: vec![],
                note: String::new(),
            })
            .unwrap(),
            None,
        )];
        let refused = access::parse_pasted(
            r#"{"Effect":"Allow","Action":["sqs:ListQueues","sqs:DeleteQueue","secretsmanager:GetSecretValue","s3:GetObject"],"Resource":"*"}"#,
        )
        .unwrap_err();
        let Ok(dir) = std::env::var("AWS_ACCESS_FIXTURES") else {
            return;
        };
        let write = |name: &str, v: &Value| {
            std::fs::write(
                format!("{dir}/{name}.json"),
                serde_json::to_string_pretty(v).unwrap() + "\n",
            )
            .unwrap()
        };
        write("view-fresh", &fresh);
        write("view-first", &created);
        write("view-pending", &waiting);
        write("view-applied", &applied);
        write("catalog-search-sqs", &catalog_view("sqs", ""));
        write("catalog-service-sqs", &catalog_view("", "sqs"));
        write("validate-picked", &json!({ "statements": picked }));
        write(
            "validate-refused",
            &json!({ "error": refused[0], "errors": refused }),
        );
    }
}
