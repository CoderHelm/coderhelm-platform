//! What a team lets CoderHelm read in one AWS account, chosen on the AWS
//! data source (Settings, Integrations, AWS, "AWS access") instead of by
//! someone editing IAM by hand.
//!
//! A run on an API Gateway ticket stopped because the team's role couldn't
//! list API Gateway or read Security Hub findings, and the question it put
//! to a person was a wall of IAM actions. The fix is not a new server or a
//! plugin: every AWS read already goes through the one role a team connects
//! per account, whose permissions come from CoderHelm's own CloudFormation
//! templates (`log_reader`). This adds one more template of the same kind,
//! `infra/cfn/coderhelm-aws-access.yaml`, rendered from this file
//! ([`template`]; a test keeps the checked-in copy equal):
//!
//! - **Scopes** ([`SCOPES`]): a checklist in plain words, each the exact
//!   read-only IAM actions and resources it grants, switched by one stack
//!   parameter each.
//! - **Named buckets**: the only way object contents are ever read.
//! - **Added access** ([`Custom`]): a statement picked from the catalog of
//!   AWS's read actions ([`catalog`], generated from AWS's service
//!   authorization reference by `scripts/aws_read_actions.py`) or pasted,
//!   each checked by [`check_custom`]: any write, delete, permissions
//!   change, tagging, data-plane read or secret value is refused with why.
//! - **Guards**: the template itself only accepts read verbs in an added
//!   statement, and always carries an explicit deny on secret values
//!   ([`NEVER`]), so a hand-edited link can't widen the role either.
//!
//! CoderHelm never holds IAM write permission: the account's admin applies
//! a change with the one-click link ([`quick_create_url`]) or one command
//! ([`cli_command`]), after seeing the exact policy diff ([`diff`]). What
//! the stack has applied is read back from its parameters ([`from_params`]).
//!
//! A run that is refused a read records a [`Need`]: the scope that covers
//! it, or the one statement that would. The run's question is then short
//! and plain ([`Need::question`]) with a grant button that opens this page
//! with that scope ticked, and the run carries on by itself once a re-check
//! finds the read granted (`run_wake::Wake::AwsAccess`).

use std::sync::OnceLock;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// The access stack: one per role, named so the role's existing
/// `cloudformation:DescribeStacks` on `CoderHelmLogReaderUpdate-*` covers it.
pub const STACK_PREFIX: &str = "CoderHelmLogReaderUpdate-AwsAccess";
/// The template's file name, published next to the role's.
pub const TEMPLATE_FILE: &str = "coderhelm-aws-access.yaml";
/// The template as built into this release (rendered by [`template`]).
pub const TEMPLATE: &str = include_str!("../../../infra/cfn/coderhelm-aws-access.yaml");
/// Statements a team may add by picking or pasting.
pub const MAX_CUSTOM: usize = 8;
const MAX_CUSTOM_ACTIONS: usize = 40;
const MAX_CUSTOM_RESOURCES: usize = 20;
const MAX_BUCKETS: usize = 20;
/// A managed policy holds at most 6,144 characters; the added statements
/// share one, with room for its wrapper.
const MAX_CUSTOM_CHARS: usize = 5_000;

/// The answer a run's question offers besides the grant.
pub const EXPORT_OPTION: &str = "I'll attach an export instead";

/// One IAM statement of a scope or a guard: actions on resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stmt {
    pub sid: &'static str,
    pub actions: &'static [&'static str],
    pub resources: &'static [&'static str],
}

/// One line of the checklist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scope {
    pub key: &'static str,
    /// As the checklist shows it.
    pub name: &'static str,
    /// The short name a run's question uses ("read API Gateway").
    pub short: &'static str,
    /// What CoderHelm reads with it, in plain words.
    pub reads: &'static str,
    /// What it never reads, in plain words.
    pub never: &'static str,
    /// The stack parameter that switches it on.
    pub param: &'static str,
    pub statements: &'static [Stmt],
}

const ALL: &[&str] = &["*"];

/// The checklist. The template's scope statements are rendered from this.
pub const SCOPES: &[Scope] = &[
    Scope {
        key: "apigateway",
        name: "API Gateway (APIs and routes)",
        short: "API Gateway",
        reads: "REST and HTTP APIs, their routes, resources, methods, integrations, stages and custom domains.",
        never: "API keys or usage plan keys, and nothing is changed.",
        param: "ApiGateway",
        statements: &[Stmt {
            sid: "ReadApiGateway",
            actions: &["apigateway:GET"],
            resources: &[
                "arn:aws:apigateway:*::/restapis",
                "arn:aws:apigateway:*::/restapis/*",
                "arn:aws:apigateway:*::/apis",
                "arn:aws:apigateway:*::/apis/*",
                "arn:aws:apigateway:*::/domainnames",
                "arn:aws:apigateway:*::/domainnames/*",
                "arn:aws:apigateway:*::/vpclinks",
                "arn:aws:apigateway:*::/vpclinks/*",
            ],
        }],
    },
    Scope {
        key: "securityhub",
        name: "Security Hub findings",
        short: "Security Hub findings",
        reads: "Findings, their history, insights and which standards and controls are on.",
        never: "Nothing is changed: no finding is updated, suppressed or archived.",
        param: "SecurityHub",
        statements: &[Stmt {
            sid: "ReadSecurityHubFindings",
            actions: &[
                "securityhub:GetFindings",
                "securityhub:GetFindingHistory",
                "securityhub:GetInsights",
                "securityhub:GetInsightResults",
                "securityhub:DescribeHub",
                "securityhub:GetEnabledStandards",
                "securityhub:DescribeStandards",
                "securityhub:DescribeStandardsControls",
                "securityhub:ListFindingAggregators",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "cloudwatch",
        name: "CloudWatch logs and metrics",
        short: "CloudWatch logs and metrics",
        reads: "Log groups and their lines, Logs Insights queries, metrics, alarms and alarm history.",
        never: "Nothing is changed: no log group, retention, metric or alarm.",
        param: "CloudWatch",
        statements: &[Stmt {
            sid: "ReadLogsAndMetrics",
            actions: &[
                "logs:DescribeLogGroups",
                "logs:DescribeLogStreams",
                "logs:StartQuery",
                "logs:GetQueryResults",
                "logs:StopQuery",
                "logs:FilterLogEvents",
                "logs:GetLogEvents",
                "cloudwatch:GetMetricData",
                "cloudwatch:GetMetricStatistics",
                "cloudwatch:ListMetrics",
                "cloudwatch:DescribeAlarms",
                "cloudwatch:DescribeAlarmHistory",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "lambda",
        name: "Lambda configuration",
        short: "Lambda configuration",
        reads: "Functions, their runtime, memory, timeout, triggers, aliases, versions and resource policy.",
        never: "Function code. AWS returns environment variables with a function's settings; CoderHelm drops them before anything is kept, shown or sent to a model.",
        param: "Lambda",
        statements: &[Stmt {
            sid: "ReadLambdaConfiguration",
            actions: &[
                "lambda:ListFunctions",
                "lambda:GetFunctionConfiguration",
                "lambda:ListEventSourceMappings",
                "lambda:GetEventSourceMapping",
                "lambda:ListAliases",
                "lambda:ListVersionsByFunction",
                "lambda:GetFunctionConcurrency",
                "lambda:GetFunctionUrlConfig",
                "lambda:ListFunctionUrlConfigs",
                "lambda:GetPolicy",
                "lambda:GetAccountSettings",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "ecs",
        name: "ECS services",
        short: "ECS services",
        reads: "Clusters, services, deployments, running tasks and task definitions.",
        never: "Container environment variables: CoderHelm drops them from task definitions before anything is kept, shown or sent to a model.",
        param: "Ecs",
        statements: &[Stmt {
            sid: "ReadEcsServices",
            actions: &[
                "ecs:ListClusters",
                "ecs:DescribeClusters",
                "ecs:ListServices",
                "ecs:DescribeServices",
                "ecs:ListTasks",
                "ecs:DescribeTasks",
                "ecs:ListTaskDefinitions",
                "ecs:DescribeTaskDefinition",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "rds",
        name: "RDS and Aurora metadata (not data)",
        short: "RDS and Aurora metadata",
        reads: "Clusters, instances, parameter groups and their settings, subnet groups, proxies, events and pending maintenance.",
        never: "Any row in a database, snapshots or log files. Querying a database is a named database data source.",
        param: "Rds",
        statements: &[Stmt {
            sid: "ReadRdsMetadata",
            actions: &[
                "rds:DescribeDBClusters",
                "rds:DescribeDBInstances",
                "rds:DescribeDBClusterParameterGroups",
                "rds:DescribeDBClusterParameters",
                "rds:DescribeDBParameterGroups",
                "rds:DescribeDBParameters",
                "rds:DescribeDBSubnetGroups",
                "rds:DescribeDBProxies",
                "rds:DescribeEvents",
                "rds:DescribePendingMaintenanceActions",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "s3",
        name: "S3 bucket list and policies",
        short: "S3 bucket settings",
        reads: "The bucket list and each bucket's region, policy, public access, encryption, versioning, CORS, lifecycle, logging, tags, ownership, notifications and website settings.",
        never: "Any object in a bucket, unless you name the bucket below.",
        param: "S3Buckets",
        statements: &[Stmt {
            sid: "ReadBucketSettings",
            actions: &[
                "s3:ListAllMyBuckets",
                "s3:GetBucketLocation",
                "s3:GetBucketPolicy",
                "s3:GetBucketPolicyStatus",
                "s3:GetBucketPublicAccessBlock",
                "s3:GetEncryptionConfiguration",
                "s3:GetBucketVersioning",
                "s3:GetBucketCORS",
                "s3:GetLifecycleConfiguration",
                "s3:GetBucketLogging",
                "s3:GetBucketTagging",
                "s3:GetBucketOwnershipControls",
                "s3:GetBucketNotification",
                "s3:GetBucketWebsite",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "cloudfront_waf",
        name: "CloudFront and WAF configuration",
        short: "CloudFront and WAF configuration",
        reads: "Distributions and their behaviors, cache, origin request and response header policies, invalidations, and WAF web ACLs, rule groups, IP sets, regex sets, managed rules and logging settings.",
        never: "Nothing is changed: no distribution, rule or web ACL.",
        param: "CloudFrontWaf",
        statements: &[Stmt {
            sid: "ReadCloudFrontAndWaf",
            actions: &[
                "cloudfront:ListDistributions",
                "cloudfront:GetDistribution",
                "cloudfront:GetDistributionConfig",
                "cloudfront:ListCachePolicies",
                "cloudfront:GetCachePolicy",
                "cloudfront:ListOriginRequestPolicies",
                "cloudfront:GetOriginRequestPolicy",
                "cloudfront:ListResponseHeadersPolicies",
                "cloudfront:GetResponseHeadersPolicy",
                "cloudfront:ListInvalidations",
                "wafv2:ListWebACLs",
                "wafv2:GetWebACL",
                "wafv2:ListRuleGroups",
                "wafv2:GetRuleGroup",
                "wafv2:ListIPSets",
                "wafv2:GetIPSet",
                "wafv2:ListRegexPatternSets",
                "wafv2:GetRegexPatternSet",
                "wafv2:GetLoggingConfiguration",
                "wafv2:ListResourcesForWebACL",
                "wafv2:GetWebACLForResource",
                "wafv2:ListAvailableManagedRuleGroups",
                "wafv2:DescribeManagedRuleGroup",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "iam",
        name: "IAM read (policies and roles, no secrets)",
        short: "IAM roles and policies",
        reads: "Roles, users and groups, their attached and inline policies, managed policies and their versions.",
        never: "Access keys, passwords, credential reports or SSH keys, and nothing is changed.",
        param: "IamRead",
        statements: &[Stmt {
            sid: "ReadIamPolicies",
            actions: &[
                "iam:ListRoles",
                "iam:GetRole",
                "iam:ListRolePolicies",
                "iam:GetRolePolicy",
                "iam:ListAttachedRolePolicies",
                "iam:ListInstanceProfilesForRole",
                "iam:ListPolicies",
                "iam:GetPolicy",
                "iam:GetPolicyVersion",
                "iam:ListPolicyVersions",
                "iam:ListUsers",
                "iam:ListGroups",
                "iam:ListAttachedUserPolicies",
                "iam:ListAttachedGroupPolicies",
            ],
            resources: ALL,
        }],
    },
    Scope {
        key: "costs",
        name: "Cost Explorer",
        short: "Cost Explorer",
        reads: "Costs and usage by service, usage type and tag, and the forecast.",
        never: "Nothing is changed: no budget, anomaly monitor or report. Each Cost Explorer request is billed by AWS (about $0.01).",
        param: "CostExplorer",
        statements: &[Stmt {
            sid: "ReadCosts",
            actions: &[
                "ce:GetCostAndUsage",
                "ce:GetCostForecast",
                "ce:GetDimensionValues",
                "ce:GetTags",
            ],
            resources: ALL,
        }],
    },
];

/// Reads that hand out a secret value, a credential or the contents of
/// stored data, with why. The template denies every one of them on the
/// role, whatever else allows it ([`template`]: `NeverReadSecretValues`),
/// and [`check_action`] refuses them. A pattern may end in `*`.
pub const NEVER: &[(&str, &str)] = &[
    ("secretsmanager:GetSecretValue", "returns a secret's value"),
    (
        "secretsmanager:BatchGetSecretValue",
        "returns secrets' values",
    ),
    (
        "ssm:GetParameter",
        "returns a parameter's value, often a secret",
    ),
    (
        "ssm:GetParameters",
        "returns parameters' values, often secrets",
    ),
    (
        "ssm:GetParametersByPath",
        "returns parameters' values, often secrets",
    ),
    (
        "ssm:GetParameterHistory",
        "returns every past value of a parameter",
    ),
    (
        "ec2:GetPasswordData",
        "returns a Windows instance's administrator password",
    ),
    (
        "ec2:GetLaunchTemplateData",
        "returns an instance's user data, which often holds secrets",
    ),
    (
        "ec2:DescribeInstanceAttribute",
        "can return an instance's user data, which often holds secrets",
    ),
    (
        "ec2:DescribeLaunchTemplateVersions",
        "returns launch templates' user data, which often holds secrets",
    ),
    (
        "ecr:GetAuthorizationToken",
        "returns a registry sign-in token",
    ),
    (
        "ecr-public:GetAuthorizationToken",
        "returns a registry sign-in token",
    ),
    (
        "codeartifact:GetAuthorizationToken",
        "returns a package registry sign-in token",
    ),
    ("sts:GetSessionToken", "returns AWS credentials"),
    ("sts:GetFederationToken", "returns AWS credentials"),
    ("sts:GetServiceBearerToken", "returns a sign-in token"),
    (
        "cognito-idp:DescribeUserPoolClient",
        "returns an app client's secret",
    ),
    ("appsync:ListApiKeys", "returns API key values"),
    ("glue:GetConnection", "returns a connection's password"),
    ("glue:GetConnections", "returns connections' passwords"),
    ("dynamodb:GetItem", "returns a table's rows"),
    ("dynamodb:BatchGetItem", "returns a table's rows"),
    ("dynamodb:Query", "returns a table's rows"),
    ("dynamodb:Scan", "returns a table's rows"),
    ("dynamodb:GetRecords", "returns a table's changed rows"),
    ("dynamodb:PartiQLSelect", "returns a table's rows"),
    ("kinesis:GetRecords", "returns a stream's records"),
    ("sqs:ReceiveMessage", "takes messages off a queue"),
    (
        "lightsail:GetInstanceAccessDetails",
        "returns sign-in keys and passwords",
    ),
    (
        "lightsail:GetRelationalDatabaseMasterUserPassword",
        "returns a database password",
    ),
    (
        "redshift-serverless:GetCredentials",
        "returns database credentials",
    ),
    (
        "bedrock-agentcore:GetWorkloadAccessToken*",
        "returns access tokens",
    ),
];

/// API Gateway paths whose GET returns key values: denied by the template.
pub const API_KEY_RESOURCES: &[&str] = &[
    "arn:aws:apigateway:*::/apikeys",
    "arn:aws:apigateway:*::/apikeys/*",
    "arn:aws:apigateway:*::/usageplans/*/keys",
    "arn:aws:apigateway:*::/usageplans/*/keys/*",
];

/// The only secrets any CoderHelm read may see: the read-only database
/// user's password (`live::aws::SECRET_PREFIX`), and AWS's public
/// parameters.
const SECRET_EXCEPTION: &str = "arn:aws:secretsmanager:*:*:secret:coderhelm-readonly-*";
const PUBLIC_PARAMETERS: &str = "arn:aws:ssm:*::parameter/aws/service/*";

/// Verbs a read starts with. An action named otherwise is refused even
/// when AWS calls it a read (`sqs:ReceiveMessage` hides a message).
pub const READ_VERBS: &[&str] = &[
    "List",
    "Get",
    "Describe",
    "BatchGet",
    "BatchDescribe",
    "Search",
    "Lookup",
    "View",
];

/// A statement a team added: picked from the catalog or pasted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Custom {
    pub actions: Vec<String>,
    /// ARNs or ARN patterns; `*` for every resource.
    pub resources: Vec<String>,
    /// Why, in the team's words (shown on the page, never sent to AWS).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

/// What a team chose for one account.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Access {
    /// Scope keys ([`SCOPES`]).
    #[serde(default)]
    pub scopes: Vec<String>,
    /// Buckets whose objects CoderHelm may read.
    #[serde(default)]
    pub buckets: Vec<String>,
    #[serde(default)]
    pub custom: Vec<Custom>,
    /// The role the stack adds the policies to: the account's connected
    /// role, or a hand-made `CoderhelmReadOnly*` role the team adopted.
    /// Empty: the account's connected role.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub role: String,
}

impl Access {
    pub fn is_empty(&self) -> bool {
        self.scopes.is_empty() && self.buckets.is_empty() && self.custom.is_empty()
    }

    pub fn has(&self, scope: &str) -> bool {
        self.scopes.iter().any(|s| s == scope)
    }
}

pub fn scope(key: &str) -> Option<&'static Scope> {
    SCOPES.iter().find(|s| s.key == key)
}

// ── The catalog of AWS read actions ─────────────────────────────────────────

/// One action of AWS's service authorization reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    List,
    Read,
    /// Reads stored contents (an object, a row, a message, a log line).
    Data,
    /// Named like a read, marked by AWS as a change.
    Write,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Service {
    pub prefix: String,
    pub name: String,
    pub actions: Vec<(String, Kind)>,
}

#[derive(Deserialize)]
struct RawCatalog {
    services: Vec<RawService>,
}

#[derive(Deserialize)]
struct RawService {
    p: String,
    n: String,
    a: Vec<(String, String)>,
}

/// AWS's read actions by service (`aws_read_actions.json`).
pub fn catalog() -> &'static [Service] {
    static C: OnceLock<Vec<Service>> = OnceLock::new();
    C.get_or_init(|| {
        let raw: RawCatalog = serde_json::from_str(include_str!("aws_read_actions.json"))
            .expect("aws_read_actions.json is the generator's output");
        raw.services
            .into_iter()
            .map(|s| Service {
                prefix: s.p,
                name: s.n,
                actions: s
                    .a
                    .into_iter()
                    .map(|(a, k)| {
                        let kind = match k.as_str() {
                            "l" => Kind::List,
                            "d" => Kind::Data,
                            "w" => Kind::Write,
                            _ => Kind::Read,
                        };
                        (a, kind)
                    })
                    .collect(),
            })
            .collect()
    })
}

pub fn service(prefix: &str) -> Option<&'static Service> {
    catalog().iter().find(|s| s.prefix == prefix)
}

/// The catalog's entry for `action` (`svc:Name`), case as AWS writes it.
pub fn lookup(action: &str) -> Option<(&'static Service, &'static str, Kind)> {
    let (svc, name) = action.split_once(':')?;
    let s = service(&svc.to_ascii_lowercase())?;
    s.actions
        .iter()
        .find(|(a, _)| a.eq_ignore_ascii_case(name))
        .map(|(a, k)| (s, a.as_str(), *k))
}

/// Pure: an action matches an IAM pattern (`*` any run, `?` one
/// character), case-insensitively as IAM compares actions.
pub fn action_matches(pattern: &str, action: &str) -> bool {
    glob(
        &pattern.to_ascii_lowercase().chars().collect::<Vec<_>>(),
        &action.to_ascii_lowercase().chars().collect::<Vec<_>>(),
    )
}

/// Pure: a resource matches an ARN pattern, case-sensitively.
pub fn resource_matches(pattern: &str, resource: &str) -> bool {
    glob(
        &pattern.chars().collect::<Vec<_>>(),
        &resource.chars().collect::<Vec<_>>(),
    )
}

fn glob(p: &[char], s: &[char]) -> bool {
    let (mut pi, mut si) = (0usize, 0usize);
    let (mut star, mut mark) = (None::<usize>, 0usize);
    while si < s.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == s[si]) {
            pi += 1;
            si += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = si;
            pi += 1;
        } else if let Some(st) = star {
            pi = st + 1;
            mark += 1;
            si = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn never_reason(action: &str) -> Option<&'static str> {
    NEVER
        .iter()
        .find(|(p, _)| action_matches(p, action))
        .map(|(_, why)| *why)
}

fn starts_with_read_verb(name: &str) -> bool {
    READ_VERBS.iter().any(|v| name.starts_with(v))
}

/// Pure: whether `action` may be in a statement a team adds, and if not,
/// why, in plain words. A wildcard is checked against every action of the
/// service it would match.
pub fn check_action(action: &str) -> Result<String, String> {
    let a = action.trim();
    if a == "*" {
        return Err("\"*\" means every action in every service, changes included.".into());
    }
    let Some((svc, name)) = a.split_once(':') else {
        return Err(format!(
            "{a} isn't an IAM action: write it as service:Action (sqs:ListQueues)."
        ));
    };
    let svc = svc.to_ascii_lowercase();
    if svc.is_empty() || name.is_empty() {
        return Err(format!("{a} isn't an IAM action."));
    }
    let Some(service) = service(&svc) else {
        return Err(format!(
            "{svc} isn't a service in AWS's service authorization reference."
        ));
    };
    if svc.starts_with("s3") {
        return Err(format!(
            "{a}: S3 reads come with the \"S3 bucket list and policies\" scope; to read a bucket's objects, name the bucket."
        ));
    }
    let wild = name.contains('*') || name.contains('?');
    if wild {
        if name == "*" {
            return Err(format!(
                "{a} covers every {} action, including changes and deletes.",
                service.name
            ));
        }
        let first = name.split(['*', '?']).next().unwrap_or("");
        if !starts_with_read_verb(first) {
            return Err(format!(
                "{a} could match actions that change things: a wildcard must start with a read verb (List, Get, Describe)."
            ));
        }
        let mut refused: Vec<String> = Vec::new();
        for (n, k) in &service.actions {
            let full = format!("{svc}:{n}");
            // What [`NEVER`] names is denied on the role whatever allows
            // it, so a wildcard that also covers it grants nothing more.
            if !action_matches(&format!("{svc}:{name}"), &full) || never_reason(&full).is_some() {
                continue;
            }
            if let Err(why) = check_exact(&svc, n, *k, service) {
                refused.push(why);
            }
        }
        if let Some(first) = refused.first() {
            return Err(format!(
                "{a} also matches {}: {first} List the actions you need one by one instead.",
                if refused.len() == 1 {
                    "an action CoderHelm never takes".to_string()
                } else {
                    format!("{} actions CoderHelm never takes", refused.len())
                }
            ));
        }
        return Ok(format!("{svc}:{name}"));
    }
    match service
        .actions
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
    {
        Some((n, k)) => check_exact(&svc, n, *k, service).map(|_| format!("{svc}:{n}")),
        None => Err(format!(
            "{a} isn't a read action of {} in AWS's service authorization reference: it may change something, or not exist.",
            service.name
        )),
    }
}

fn check_exact(svc: &str, name: &str, kind: Kind, service: &Service) -> Result<(), String> {
    let full = format!("{svc}:{name}");
    if let Some(why) = never_reason(&full) {
        return Err(format!(
            "{full} {why}, and CoderHelm never reads secret values or stored data that way."
        ));
    }
    match kind {
        Kind::Write => Err(format!(
            "{full} is marked by AWS as a change, not a read."
        )),
        Kind::Data => Err(format!(
            "{full} reads stored contents of {} (data, not settings), which CoderHelm reads only through a named data source.",
            service.name
        )),
        _ if svc == "apigateway" => Ok(()),
        _ if !starts_with_read_verb(name) => Err(format!(
            "{full} doesn't only read: CoderHelm takes List, Get and Describe actions."
        )),
        _ => Ok(()),
    }
}

/// Pure: a resource an added statement may name: `*` or an ARN pattern,
/// with nothing a command line or a stack parameter would split on.
pub fn check_resource(r: &str) -> Result<String, String> {
    let r = r.trim();
    if r == "*" {
        return Ok("*".into());
    }
    let ok_chars = r
        .chars()
        .all(|c| c.is_ascii_graphic() && !matches!(c, ',' | '\'' | '"' | '\\' | '`' | '$'));
    let parts: Vec<&str> = r.splitn(6, ':').collect();
    if !ok_chars || parts.len() < 6 || parts[0] != "arn" || !parts[1].starts_with("aws") {
        return Err(format!(
            "{r} isn't an ARN (arn:aws:service:region:account:resource) or *."
        ));
    }
    if r.len() > 1_500 {
        return Err("An ARN is at most 1,500 characters.".into());
    }
    Ok(r.to_string())
}

/// Pure: an added statement, checked and normalized (actions as AWS names
/// them, once each, sorted; resources once each; none means `*`), or every
/// reason it is refused.
pub fn check_custom(c: &Custom) -> Result<Custom, Vec<String>> {
    let mut errs: Vec<String> = Vec::new();
    let mut actions: Vec<String> = Vec::new();
    for a in c.actions.iter().filter(|a| !a.trim().is_empty()) {
        match check_action(a) {
            Ok(n) if !actions.iter().any(|x| x.eq_ignore_ascii_case(&n)) => actions.push(n),
            Ok(_) => {}
            Err(e) => errs.push(e),
        }
    }
    if actions.is_empty() && errs.is_empty() {
        errs.push("Add at least one action.".into());
    }
    if actions.len() > MAX_CUSTOM_ACTIONS {
        errs.push(format!(
            "A statement holds at most {MAX_CUSTOM_ACTIONS} actions."
        ));
    }
    let mut resources: Vec<String> = Vec::new();
    for r in c.resources.iter().filter(|r| !r.trim().is_empty()) {
        match check_resource(r) {
            Ok(n) if !resources.contains(&n) => resources.push(n),
            Ok(_) => {}
            Err(e) => errs.push(e),
        }
    }
    if resources.is_empty() || resources.iter().any(|r| r == "*") {
        resources = vec!["*".into()];
    }
    if resources.len() > MAX_CUSTOM_RESOURCES {
        errs.push(format!(
            "A statement names at most {MAX_CUSTOM_RESOURCES} resources."
        ));
    }
    if !errs.is_empty() {
        return Err(errs);
    }
    actions.sort_by_key(|a| a.to_ascii_lowercase());
    Ok(Custom {
        actions,
        resources,
        note: crate::truncate_str(c.note.trim(), 200).to_string(),
    })
}

/// Pure: a pasted policy (a whole policy, one statement, or a list of
/// statements) as added statements, or every reason it is refused.
pub fn parse_pasted(text: &str) -> Result<Vec<Custom>, Vec<String>> {
    let v: Value = serde_json::from_str(text.trim()).map_err(|e| {
        vec![format!(
            "That isn't JSON a policy is written in ({e}). Paste a statement such as {{\"Effect\": \"Allow\", \"Action\": [\"sqs:ListQueues\"], \"Resource\": \"*\"}}."
        )]
    })?;
    let list: Vec<Value> = match &v {
        Value::Array(a) => a.clone(),
        Value::Object(o) if o.contains_key("Statement") => match &o["Statement"] {
            Value::Array(a) => a.clone(),
            s @ Value::Object(_) => vec![s.clone()],
            _ => {
                return Err(vec![
                    "Statement must be a statement or a list of them.".into()
                ])
            }
        },
        Value::Object(_) => vec![v.clone()],
        _ => {
            return Err(vec![
                "Paste a policy, a statement or a list of statements.".into()
            ])
        }
    };
    if list.is_empty() {
        return Err(vec!["There is no statement in it.".into()]);
    }
    let strings = |v: &Value| -> Option<Vec<String>> {
        match v {
            Value::String(s) => Some(vec![s.clone()]),
            Value::Array(a) => a.iter().map(|x| x.as_str().map(str::to_string)).collect(),
            _ => None,
        }
    };
    let mut out: Vec<Custom> = Vec::new();
    let mut errs: Vec<String> = Vec::new();
    for (i, s) in list.iter().enumerate() {
        let n = i + 1;
        let Some(o) = s.as_object() else {
            errs.push(format!("Statement {n} isn't an object."));
            continue;
        };
        let effect = o.get("Effect").and_then(Value::as_str).unwrap_or("");
        if effect != "Allow" {
            errs.push(format!(
                "Statement {n}: only Allow statements are added (CoderHelm's template carries its own denies)."
            ));
            continue;
        }
        for k in ["NotAction", "NotResource", "Principal", "NotPrincipal"] {
            if o.contains_key(k) {
                errs.push(format!(
                    "Statement {n}: {k} can't be used: it would allow everything except what it names."
                ));
            }
        }
        if o.contains_key("Condition") {
            errs.push(format!(
                "Statement {n}: conditions can't be carried into the stack; narrow it with Resource instead."
            ));
        }
        let Some(actions) = o.get("Action").and_then(strings) else {
            errs.push(format!(
                "Statement {n} needs Action: an action or a list of them."
            ));
            continue;
        };
        let resources = match o.get("Resource") {
            None => vec!["*".to_string()],
            Some(r) => match strings(r) {
                Some(r) => r,
                None => {
                    errs.push(format!(
                        "Statement {n}: Resource must be text or a list of text."
                    ));
                    continue;
                }
            },
        };
        let note = o
            .get("Sid")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        match check_custom(&Custom {
            actions,
            resources,
            note,
        }) {
            Ok(c) => out.push(c),
            Err(e) => errs.extend(e.into_iter().map(|m| format!("Statement {n}: {m}"))),
        }
    }
    if errs.is_empty() {
        Ok(out)
    } else {
        Err(errs)
    }
}

/// A bucket name S3 accepts.
pub fn is_bucket(b: &str) -> bool {
    (3..=63).contains(&b.len())
        && b.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '-')
        && b.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
        && b.chars().last().is_some_and(|c| c.is_ascii_alphanumeric())
}

/// A role the stack may add policies to: the stack's own role, or one the
/// older setup made (`CoderhelmReadOnly*`). CoderHelm may only take on
/// roles with those names, so no other role is worth widening.
pub fn is_role_name(r: &str) -> bool {
    let ok = !r.is_empty()
        && r.len() <= 64
        && r.chars()
            .all(|c| c.is_ascii_alphanumeric() || "+=,.@_-".contains(c));
    ok && (r == crate::live::aws::LOG_READER_ROLE || r.starts_with(crate::live::aws::ROLE_PREFIX))
}

/// Pure: a choice checked and normalized (known scopes in checklist order,
/// buckets and statements once each), or every reason it is refused.
pub fn check(a: &Access) -> Result<Access, Vec<String>> {
    let mut errs: Vec<String> = Vec::new();
    for s in &a.scopes {
        if scope(s).is_none() {
            errs.push(format!("{s} isn't a scope CoderHelm offers."));
        }
    }
    let scopes: Vec<String> = SCOPES
        .iter()
        .filter(|s| a.has(s.key))
        .map(|s| s.key.to_string())
        .collect();
    let mut buckets: Vec<String> = Vec::new();
    for b in a.buckets.iter().map(|b| b.trim()).filter(|b| !b.is_empty()) {
        let b = b.strip_prefix("s3://").unwrap_or(b).trim_end_matches('/');
        if !is_bucket(b) {
            errs.push(format!("{b} isn't a bucket name."));
        } else if !buckets.iter().any(|x| x == b) {
            buckets.push(b.to_string());
        }
    }
    buckets.sort();
    if buckets.len() > MAX_BUCKETS {
        errs.push(format!("Name at most {MAX_BUCKETS} buckets."));
    }
    let mut custom: Vec<Custom> = Vec::new();
    for (i, c) in a.custom.iter().enumerate() {
        match check_custom(c) {
            Ok(c)
                if !custom
                    .iter()
                    .any(|x| x.actions == c.actions && x.resources == c.resources) =>
            {
                custom.push(c)
            }
            Ok(_) => {}
            Err(e) => errs.extend(
                e.into_iter()
                    .map(|m| format!("Added access {}: {m}", i + 1)),
            ),
        }
    }
    if custom.len() > MAX_CUSTOM {
        errs.push(format!(
            "At most {MAX_CUSTOM} added statements: put actions that share resources in one."
        ));
    }
    let size: usize = custom
        .iter()
        .map(|c| c.actions.join(",").len() + c.resources.join(",").len() + 60)
        .sum();
    if size > MAX_CUSTOM_CHARS {
        errs.push(
            "The added statements are too long for one AWS policy: use wildcards such as ec2:Describe* or fewer resources."
                .into(),
        );
    }
    let role = a.role.trim().to_string();
    if !role.is_empty() && !is_role_name(&role) {
        errs.push(format!(
            "{role} can't hold CoderHelm's access: only CoderHelmLogReader or a CoderhelmReadOnly role can."
        ));
    }
    if !errs.is_empty() {
        return Err(errs);
    }
    Ok(Access {
        scopes,
        buckets,
        custom,
        role,
    })
}

// ── The policy and its diff ─────────────────────────────────────────────────

fn stmt_json(sid: &str, effect: &str, actions: &[String], resources: &[String]) -> Value {
    let one = |v: &[String]| {
        if v.len() == 1 {
            json!(v[0])
        } else {
            json!(v)
        }
    };
    json!({ "Sid": sid, "Effect": effect, "Action": one(actions), "Resource": one(resources) })
}

fn owned(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

/// Pure: every statement the stack puts on `role` in `account` for `a`,
/// as IAM will hold it: the chosen scopes, the named buckets, the added
/// statements, and the guards that are always there.
pub fn statements(a: &Access, account: &str, role: &str) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    for s in SCOPES.iter().filter(|s| a.has(s.key)) {
        for st in s.statements {
            out.push(stmt_json(
                st.sid,
                "Allow",
                &owned(st.actions),
                &owned(st.resources),
            ));
        }
    }
    if !a.buckets.is_empty() {
        out.push(stmt_json(
            "ListNamedBuckets",
            "Allow",
            &owned(&["s3:ListBucket", "s3:GetBucketLocation"]),
            &a.buckets
                .iter()
                .map(|b| format!("arn:aws:s3:::{b}"))
                .collect::<Vec<_>>(),
        ));
        out.push(stmt_json(
            "ReadNamedBucketObjects",
            "Allow",
            &owned(&["s3:GetObject"]),
            &a.buckets
                .iter()
                .map(|b| format!("arn:aws:s3:::{b}/*"))
                .collect::<Vec<_>>(),
        ));
        let mut d = stmt_json(
            "DecryptNamedBucketsThroughS3",
            "Allow",
            &owned(&["kms:Decrypt"]),
            &owned(ALL),
        );
        d["Condition"] = json!({ "StringLike": { "kms:ViaService": "s3.*.amazonaws.com" } });
        out.push(d);
    }
    for (i, c) in a.custom.iter().enumerate() {
        out.push(stmt_json(
            &format!("AddedAccess{}", i + 1),
            "Allow",
            &c.actions,
            &c.resources,
        ));
    }
    for g in guards(account, role) {
        out.push(g);
    }
    out
}

/// The statements every access stack carries.
fn guards(account: &str, role: &str) -> Vec<Value> {
    let mut never: Vec<String> = NEVER
        .iter()
        .map(|(a, _)| a.to_string())
        .filter(|a| !a.starts_with("secretsmanager:") && !a.starts_with("ssm:GetParameter"))
        .collect();
    never.sort();
    vec![
        stmt_json(
            "ReadThroughCloudControl",
            "Allow",
            &owned(&["cloudformation:ListResources", "cloudformation:GetResource"]),
            &owned(ALL),
        ),
        stmt_json(
            "CheckOwnAccess",
            "Allow",
            &owned(&["iam:SimulatePrincipalPolicy"]),
            &[format!("arn:aws:iam::{account}:role/{role}")],
        ),
        stmt_json(
            "CheckOwnAccessStack",
            "Allow",
            &owned(&["cloudformation:DescribeStacks"]),
            &[format!(
                "arn:aws:cloudformation:*:{account}:stack/CoderHelmLogReaderUpdate-*/*"
            )],
        ),
        stmt_json("NeverReadSecretValues", "Deny", &never, &owned(ALL)),
        {
            let mut s = stmt_json(
                "NeverReadSecretsButTheReadOnlyUsers",
                "Deny",
                &owned(&[
                    "secretsmanager:GetSecretValue",
                    "secretsmanager:BatchGetSecretValue",
                ]),
                &[],
            );
            s.as_object_mut().unwrap().remove("Resource");
            s["NotResource"] = json!(SECRET_EXCEPTION);
            s
        },
        {
            let mut s = stmt_json(
                "NeverReadParametersButAwsPublicOnes",
                "Deny",
                &owned(&[
                    "ssm:GetParameter",
                    "ssm:GetParameters",
                    "ssm:GetParametersByPath",
                    "ssm:GetParameterHistory",
                ]),
                &[],
            );
            s.as_object_mut().unwrap().remove("Resource");
            s["NotResource"] = json!(PUBLIC_PARAMETERS);
            s
        },
        stmt_json(
            "NeverReadApiKeys",
            "Deny",
            &owned(&["apigateway:GET"]),
            &owned(API_KEY_RESOURCES),
        ),
    ]
}

/// Pure: the policy document for display and diff.
pub fn policy(a: &Access, account: &str, role: &str) -> Value {
    json!({ "Version": "2012-10-17", "Statement": statements(a, account, role) })
}

/// One line of a diff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DiffLine {
    /// `+` added, `-` removed, ` ` unchanged.
    pub op: char,
    pub text: String,
}

/// Pure: the exact policy diff between what the stack holds now (`None`:
/// no access stack yet) and what the update makes it, line by line.
pub fn diff(before: Option<&Access>, after: &Access, account: &str, role: &str) -> Vec<DiffLine> {
    let lines = |v: &Value| -> Vec<String> {
        serde_json::to_string_pretty(v)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    };
    let a = before
        .map(|b| lines(&policy(b, account, role)))
        .unwrap_or_default();
    let b = lines(&policy(after, account, role));
    line_diff(&a, &b)
}

fn line_diff(a: &[String], b: &[String]) -> Vec<DiffLine> {
    let (n, m) = (a.len(), b.len());
    let mut lcs = vec![vec![0u32; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            lcs[i][j] = if a[i] == b[j] {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::new();
    while i < n && j < m {
        if a[i] == b[j] {
            out.push(DiffLine {
                op: ' ',
                text: a[i].clone(),
            });
            i += 1;
            j += 1;
        } else if lcs[i + 1][j] >= lcs[i][j + 1] {
            out.push(DiffLine {
                op: '-',
                text: a[i].clone(),
            });
            i += 1;
        } else {
            out.push(DiffLine {
                op: '+',
                text: b[j].clone(),
            });
            j += 1;
        }
    }
    out.extend(a[i..].iter().map(|t| DiffLine {
        op: '-',
        text: t.clone(),
    }));
    out.extend(b[j..].iter().map(|t| DiffLine {
        op: '+',
        text: t.clone(),
    }));
    out
}

/// In plain words, what the update adds and removes, one line each.
pub fn changes(before: Option<&Access>, after: &Access) -> Vec<String> {
    let empty = Access::default();
    let b = before.unwrap_or(&empty);
    let mut out = Vec::new();
    for s in SCOPES {
        match (b.has(s.key), after.has(s.key)) {
            (false, true) => out.push(format!("Adds {}", s.name)),
            (true, false) => out.push(format!("Removes {}", s.name)),
            _ => {}
        }
    }
    for x in after.buckets.iter().filter(|x| !b.buckets.contains(x)) {
        out.push(format!("Adds reading objects in the bucket {x}"));
    }
    for x in b.buckets.iter().filter(|x| !after.buckets.contains(x)) {
        out.push(format!("Removes reading objects in the bucket {x}"));
    }
    for c in after.custom.iter().filter(|c| !b.custom.contains(c)) {
        out.push(format!("Adds {}", custom_words(c)));
    }
    for c in b.custom.iter().filter(|c| !after.custom.contains(c)) {
        out.push(format!("Removes {}", custom_words(c)));
    }
    if b.role != after.role && before.is_some() {
        out.push(format!(
            "Moves the access to the role {}",
            if after.role.is_empty() {
                "the account connects with"
            } else {
                &after.role
            }
        ));
    }
    out
}

/// "list Amazon SQS queues (sqs:ListQueues)" for a statement, in a few words.
pub fn custom_words(c: &Custom) -> String {
    let first = c.actions.first().map(String::as_str).unwrap_or("");
    let more = if c.actions.len() > 1 {
        format!(" and {} more", c.actions.len() - 1)
    } else {
        String::new()
    };
    let on = if c.resources == ["*"] {
        String::new()
    } else {
        format!(" on {}", c.resources.join(", "))
    };
    format!("{} ({first}{more}){on}", action_words(first))
}

/// "Amazon SQS: list queues" for `sqs:ListQueues`.
pub fn action_words(action: &str) -> String {
    let Some((svc, name)) = action.split_once(':') else {
        return action.to_string();
    };
    let service = service(svc).map(|s| s.name.as_str()).unwrap_or(svc);
    let mut words = String::new();
    for (i, c) in name.trim_end_matches('*').chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            words.push(' ');
        }
        words.push(c.to_ascii_lowercase());
    }
    if name.ends_with('*') {
        words.push_str(" (all)");
    }
    format!("{service}: {words}")
}

// ── The stack ───────────────────────────────────────────────────────────────

/// The access stack's name for `role`.
pub fn stack_name(role: &str) -> String {
    let r: String = role
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect();
    crate::truncate_str(&format!("{STACK_PREFIX}-{r}"), 128).to_string()
}

/// Pure: the stack's parameters for `a` on `role`, every one, in template
/// order.
pub fn params(a: &Access, role: &str) -> Vec<(String, String)> {
    let mut out = vec![("RoleName".to_string(), role.to_string())];
    for s in SCOPES {
        out.push((
            s.param.to_string(),
            if a.has(s.key) { "on" } else { "off" }.into(),
        ));
    }
    out.push(("NamedBuckets".into(), a.buckets.join(",")));
    for i in 0..MAX_CUSTOM {
        let c = a.custom.get(i);
        out.push((
            format!("Added{}Actions", i + 1),
            c.map(|c| c.actions.join(",")).unwrap_or_default(),
        ));
        out.push((
            format!("Added{}Resources", i + 1),
            c.map(|c| c.resources.join(",")).unwrap_or_default(),
        ));
    }
    out
}

/// Pure: what a stack holds, from its parameters as CloudFormation returns
/// them (the inverse of [`params`]).
pub fn from_params(p: &[(String, String)]) -> Access {
    let get = |k: &str| {
        p.iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    };
    let list = |v: &str| -> Vec<String> {
        v.split(',')
            .map(str::trim)
            .filter(|x| !x.is_empty())
            .map(str::to_string)
            .collect()
    };
    let mut custom = Vec::new();
    for i in 1..=MAX_CUSTOM {
        let actions = list(get(&format!("Added{i}Actions")));
        if actions.is_empty() {
            continue;
        }
        let mut resources = list(get(&format!("Added{i}Resources")));
        if resources.is_empty() {
            resources = vec!["*".into()];
        }
        custom.push(Custom {
            actions,
            resources,
            note: String::new(),
        });
    }
    Access {
        scopes: SCOPES
            .iter()
            .filter(|s| get(s.param) == "on")
            .map(|s| s.key.to_string())
            .collect(),
        buckets: list(get("NamedBuckets")),
        custom,
        role: get("RoleName").to_string(),
    }
}

/// The template's public URL next to the role template's
/// (`launch/<version>/coderhelm-log-reader.yaml`).
pub fn template_url(role_template_url: &str) -> Option<String> {
    role_template_url
        .rsplit_once('/')
        .map(|(base, _)| format!("{base}/{TEMPLATE_FILE}"))
}

/// The one-click link that creates the access stack, its parameters filled
/// in (only those that differ from the template's defaults).
pub fn quick_create_url(template_url: &str, region: &str, a: &Access, role: &str) -> String {
    let mut u = format!(
        "https://console.aws.amazon.com/cloudformation/home?region={region}#/stacks/quickcreate?stackName={}&templateURL={}",
        stack_name(role),
        urlencoding::encode(template_url)
    );
    for (k, v) in params(a, role) {
        if v.is_empty() || v == "off" {
            continue;
        }
        u.push_str(&format!("&param_{k}={}", urlencoding::encode(&v)));
    }
    u
}

/// The one command that creates the stack or (`exists`) updates it to `a`:
/// what an admin pastes into AWS CloudShell. Every value was checked, so
/// none holds a quote.
pub fn cli_command(
    template_url: &str,
    region: &str,
    a: &Access,
    role: &str,
    exists: bool,
) -> String {
    let p: Vec<Value> = params(a, role)
        .into_iter()
        .map(|(k, v)| json!({ "ParameterKey": k, "ParameterValue": v }))
        .collect();
    format!(
        "aws cloudformation {} --region {region} --stack-name {} --template-url {template_url} --capabilities CAPABILITY_NAMED_IAM --parameters '{}'",
        if exists { "update-stack" } else { "create-stack" },
        stack_name(role),
        Value::Array(p)
    )
}

/// AWS CloudShell in `region`, where the command is pasted.
pub fn cloudshell_url(region: &str) -> String {
    format!("https://console.aws.amazon.com/cloudshell/home?region={region}")
}

// ── The template ────────────────────────────────────────────────────────────

const ACTIONS_PATTERN: &str = concat!(
    "^(|(?:[a-rt-z0-9][a-z0-9-]*|s|s[a-z0-24-9-][a-z0-9-]*)",
    ":(?:List|Get|Describe|BatchGet|BatchDescribe|Search|Lookup|View|GET)[A-Za-z0-9]*[*]?",
    "(,(?:[a-rt-z0-9][a-z0-9-]*|s|s[a-z0-24-9-][a-z0-9-]*)",
    ":(?:List|Get|Describe|BatchGet|BatchDescribe|Search|Lookup|View|GET)[A-Za-z0-9]*[*]?){0,39})$"
);
const RESOURCES_PATTERN: &str =
    "^(|[*]|arn:aws[^,'\"\\s]{1,1500}(,arn:aws[^,'\"\\s]{1,1500}){0,19})$";
const BUCKETS_PATTERN: &str =
    "^(|[a-z0-9][a-z0-9.-]{1,61}[a-z0-9](,[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]){0,19})$";

fn yaml_list(out: &mut String, indent: usize, items: &[String]) {
    for i in items {
        out.push_str(&format!("{}- \"{i}\"\n", " ".repeat(indent)));
    }
}

/// The access template, rendered from [`SCOPES`], [`NEVER`] and the
/// guards: `infra/cfn/coderhelm-aws-access.yaml` is this, byte for byte.
pub fn template() -> String {
    let mut t = String::new();
    t.push_str("# Rendered from services/common/src/aws_access.rs (a test keeps them equal).\n");
    t.push_str("AWSTemplateFormatVersion: \"2010-09-09\"\nDescription: >\n");
    t.push_str("  Read-only access CoderHelm may use in this account, chosen on CoderHelm's\n");
    t.push_str("  AWS data source: one managed policy for the scopes switched on, one for\n");
    t.push_str("  the statements added there, and one that is always there with the\n");
    t.push_str("  denies on secret values. Every added statement may only list, get or\n");
    t.push_str("  describe; the parameters refuse anything else. It adds policies to an\n");
    t.push_str("  existing role and never changes the role itself, its trust policy or\n");
    t.push_str("  its other policies.\n\nParameters:\n");
    t.push_str("  RoleName:\n    Type: String\n    Default: CoderHelmLogReader\n");
    t.push_str("    Description: The role CoderHelm uses in this account (CoderHelmLogReader, or a CoderhelmReadOnly role you made by hand).\n");
    t.push_str("    AllowedPattern: \"^(CoderHelmLogReader|CoderhelmReadOnly[A-Za-z0-9+=,.@_-]{0,47})$\"\n");
    for s in SCOPES {
        t.push_str(&format!(
            "\n  {}:\n    Type: String\n    Default: \"off\"\n    AllowedValues: [\"off\", \"on\"]\n    Description: >\n      {}. With \"on\" CoderHelm reads {} Never {}\n",
            s.param,
            s.name,
            lower_first(s.reads),
            lower_first(s.never),
        ));
    }
    t.push_str("\n  NamedBuckets:\n    Type: String\n    Default: \"\"\n    Description: >\n");
    t.push_str("      Buckets whose objects CoderHelm may read (names separated by commas),\n");
    t.push_str("      decrypting through S3 only. Empty: no object in any bucket.\n");
    t.push_str(&format!("    AllowedPattern: \"{}\"\n", BUCKETS_PATTERN));
    for i in 1..=MAX_CUSTOM {
        t.push_str(&format!(
            "\n  Added{i}Actions:\n    Type: String\n    Default: \"\"\n    Description: Actions of added statement {i}, separated by commas. Only List, Get, Describe, BatchGet, Search, Lookup and View actions; never S3.\n    AllowedPattern: \"{}\"\n",
            ACTIONS_PATTERN
        ));
        t.push_str(&format!(
            "\n  Added{i}Resources:\n    Type: String\n    Default: \"\"\n    Description: Resources of added statement {i} (ARNs separated by commas). Empty or * for every resource.\n    AllowedPattern: \"{}\"\n",
            RESOURCES_PATTERN.replace('\\', "\\\\").replace('"', "\\\"")
        ));
    }
    t.push_str("\nConditions:\n");
    for s in SCOPES {
        t.push_str(&format!(
            "  {}On: !Equals [!Ref {}, \"on\"]\n",
            s.param, s.param
        ));
    }
    t.push_str(&format!(
        "  AnyScope: !Or [{}]\n",
        SCOPES
            .iter()
            .map(|s| format!("!Condition {}On", s.param))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    t.push_str("  ReadsNamedBuckets: !Not [!Equals [!Ref NamedBuckets, \"\"]]\n");
    for i in 1..=MAX_CUSTOM {
        t.push_str(&format!(
            "  Added{i}: !Not [!Equals [!Ref Added{i}Actions, \"\"]]\n  Added{i}EveryResource: !Or [!Equals [!Ref Added{i}Resources, \"\"], !Equals [!Ref Added{i}Resources, \"*\"]]\n"
        ));
    }
    t.push_str(&format!(
        "  AnyAdded: !Or [{}]\n",
        (1..=MAX_CUSTOM)
            .map(|i| format!("!Condition Added{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    t.push_str("\nResources:\n");
    // Scopes.
    t.push_str("  ScopesPolicy:\n    Type: AWS::IAM::ManagedPolicy\n    Condition: AnyScope\n    Properties:\n");
    t.push_str("      ManagedPolicyName: !Sub \"CoderHelmAwsAccess-${RoleName}\"\n");
    t.push_str("      Description: The read-only scopes chosen on CoderHelm's AWS data source.\n");
    t.push_str("      Roles: [!Ref RoleName]\n      PolicyDocument:\n        Version: \"2012-10-17\"\n        Statement:\n");
    for s in SCOPES {
        for st in s.statements {
            t.push_str(&format!(
                "          - !If\n            - {}On\n            - Sid: {}\n              Effect: Allow\n              Action:\n",
                s.param, st.sid
            ));
            yaml_list(&mut t, 16, &owned(st.actions));
            t.push_str("              Resource:\n");
            yaml_list(&mut t, 16, &owned(st.resources));
            t.push_str("            - !Ref AWS::NoValue\n");
        }
    }
    // Added statements.
    t.push_str("\n  AddedPolicy:\n    Type: AWS::IAM::ManagedPolicy\n    Condition: AnyAdded\n    Properties:\n");
    t.push_str("      ManagedPolicyName: !Sub \"CoderHelmAwsAccessAdded-${RoleName}\"\n");
    t.push_str("      Description: Read-only statements added on CoderHelm's AWS data source.\n");
    t.push_str("      Roles: [!Ref RoleName]\n      PolicyDocument:\n        Version: \"2012-10-17\"\n        Statement:\n");
    for i in 1..=MAX_CUSTOM {
        t.push_str(&format!(
            "          - !If\n            - Added{i}\n            - Sid: AddedAccess{i}\n              Effect: Allow\n              Action: !Split [\",\", !Ref Added{i}Actions]\n              Resource: !If [Added{i}EveryResource, \"*\", !Split [\",\", !Ref Added{i}Resources]]\n            - !Ref AWS::NoValue\n"
        ));
    }
    // Guards, named buckets.
    t.push_str("\n  GuardPolicy:\n    Type: AWS::IAM::ManagedPolicy\n    Properties:\n");
    t.push_str("      ManagedPolicyName: !Sub \"CoderHelmAwsAccessGuard-${RoleName}\"\n");
    t.push_str("      Description: Always there with CoderHelm's access - reads through Cloud Control, checks of its own access, the named buckets, and denies on secret values.\n");
    t.push_str("      Roles: [!Ref RoleName]\n      PolicyDocument:\n        Version: \"2012-10-17\"\n        Statement:\n");
    t.push_str("          # Reads of any resource type through Cloud Control: each needs the\n          # service's own read above as well.\n");
    t.push_str("          - Sid: ReadThroughCloudControl\n            Effect: Allow\n            Action:\n");
    yaml_list(
        &mut t,
        14,
        &owned(&["cloudformation:ListResources", "cloudformation:GetResource"]),
    );
    t.push_str("            Resource: \"*\"\n");
    t.push_str("          - Sid: CheckOwnAccess\n            Effect: Allow\n            Action:\n");
    yaml_list(&mut t, 14, &owned(&["iam:SimulatePrincipalPolicy"]));
    t.push_str("            Resource: !Sub \"arn:aws:iam::${AWS::AccountId}:role/${RoleName}\"\n");
    t.push_str(
        "          - Sid: CheckOwnAccessStack\n            Effect: Allow\n            Action:\n",
    );
    yaml_list(&mut t, 14, &owned(&["cloudformation:DescribeStacks"]));
    t.push_str("            Resource: !Sub \"arn:aws:cloudformation:*:${AWS::AccountId}:stack/CoderHelmLogReaderUpdate-*/*\"\n");
    t.push_str("          - !If\n            - ReadsNamedBuckets\n            - Sid: ListNamedBuckets\n              Effect: Allow\n              Action:\n");
    yaml_list(
        &mut t,
        16,
        &owned(&["s3:ListBucket", "s3:GetBucketLocation"]),
    );
    t.push_str("              Resource: !Split [\",\", !Sub [\"arn:aws:s3:::${Names}\", {Names: !Join [\",arn:aws:s3:::\", !Split [\",\", !Ref NamedBuckets]]}]]\n            - !Ref AWS::NoValue\n");
    t.push_str("          - !If\n            - ReadsNamedBuckets\n            - Sid: ReadNamedBucketObjects\n              Effect: Allow\n              Action:\n");
    yaml_list(&mut t, 16, &owned(&["s3:GetObject"]));
    t.push_str("              Resource: !Split [\",\", !Sub [\"arn:aws:s3:::${Names}/*\", {Names: !Join [\"/*,arn:aws:s3:::\", !Split [\",\", !Ref NamedBuckets]]}]]\n            - !Ref AWS::NoValue\n");
    t.push_str("          - !If\n            - ReadsNamedBuckets\n            - Sid: DecryptNamedBucketsThroughS3\n              Effect: Allow\n              Action:\n");
    yaml_list(&mut t, 16, &owned(&["kms:Decrypt"]));
    t.push_str("              Resource: \"*\"\n              Condition:\n                StringLike:\n                  kms:ViaService: \"s3.*.amazonaws.com\"\n            - !Ref AWS::NoValue\n");
    t.push_str("          # Whatever else allows it: never a secret value, a credential or\n          # stored rows and messages.\n");
    t.push_str(
        "          - Sid: NeverReadSecretValues\n            Effect: Deny\n            Action:\n",
    );
    let mut never: Vec<String> = NEVER
        .iter()
        .map(|(a, _)| a.to_string())
        .filter(|a| !a.starts_with("secretsmanager:") && !a.starts_with("ssm:GetParameter"))
        .collect();
    never.sort();
    yaml_list(&mut t, 14, &never);
    t.push_str("            Resource: \"*\"\n");
    t.push_str("          - Sid: NeverReadSecretsButTheReadOnlyUsers\n            Effect: Deny\n            Action:\n");
    yaml_list(
        &mut t,
        14,
        &owned(&[
            "secretsmanager:GetSecretValue",
            "secretsmanager:BatchGetSecretValue",
        ]),
    );
    t.push_str(&format!(
        "            NotResource: \"{SECRET_EXCEPTION}\"\n"
    ));
    t.push_str("          - Sid: NeverReadParametersButAwsPublicOnes\n            Effect: Deny\n            Action:\n");
    yaml_list(
        &mut t,
        14,
        &owned(&[
            "ssm:GetParameter",
            "ssm:GetParameters",
            "ssm:GetParametersByPath",
            "ssm:GetParameterHistory",
        ]),
    );
    t.push_str(&format!(
        "            NotResource: \"{PUBLIC_PARAMETERS}\"\n"
    ));
    t.push_str(
        "          - Sid: NeverReadApiKeys\n            Effect: Deny\n            Action:\n",
    );
    yaml_list(&mut t, 14, &owned(&["apigateway:GET"]));
    t.push_str("            Resource:\n");
    yaml_list(&mut t, 14, &owned(API_KEY_RESOURCES));
    t.push_str("\nOutputs:\n  RoleName:\n    Description: The role these policies are on.\n    Value: !Ref RoleName\n");
    t
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_lowercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

// ── What a run needs ────────────────────────────────────────────────────────

/// A read a run was refused, and what would grant it: a scope, or the one
/// statement to add.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Need {
    pub account: String,
    /// A scope key, or empty when no scope covers it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom: Option<Custom>,
    /// What AWS refused.
    pub action: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resource: String,
}

/// Pure: what grants `action` on `resource` (both as AWS named them in the
/// refusal), or `None` when CoderHelm never takes that read.
pub fn need_for(account: &str, action: &str, resource: &str) -> Option<Need> {
    let action = action.trim();
    if action.is_empty() || never_reason(action).is_some() {
        return None;
    }
    let res = resource.trim();
    let covered = |st: &Stmt| {
        st.actions.iter().any(|a| action_matches(a, action))
            && (res.is_empty() || st.resources.iter().any(|r| resource_matches(r, res)))
    };
    if API_KEY_RESOURCES.iter().any(|r| resource_matches(r, res)) {
        return None;
    }
    if let Some(s) = SCOPES.iter().find(|s| s.statements.iter().any(covered)) {
        return Some(Need {
            account: account.to_string(),
            scope: s.key.to_string(),
            custom: None,
            action: action.to_string(),
            resource: res.to_string(),
        });
    }
    let c = check_custom(&Custom {
        actions: vec![action.to_string()],
        resources: vec![if res.is_empty() {
            "*".into()
        } else {
            res.to_string()
        }],
        note: String::new(),
    })
    .ok()?;
    Some(Need {
        account: account.to_string(),
        scope: String::new(),
        custom: Some(c),
        action: action.to_string(),
        resource: res.to_string(),
    })
}

impl Need {
    /// What the grant reads, for a person: "API Gateway", "Amazon SQS:
    /// list queues".
    pub fn label(&self) -> String {
        match scope(&self.scope) {
            Some(s) => s.short.to_string(),
            None => action_words(&self.action),
        }
    }

    /// The run's question, in one plain sentence.
    pub fn question(&self) -> String {
        format!(
            "To fix this, CoderHelm needs to read {} in account {}.",
            self.label(),
            self.account
        )
    }

    /// The grant button's words.
    pub fn grant_option(&self) -> String {
        match scope(&self.scope) {
            Some(s) => format!("Grant {} read", s.short),
            None => {
                let svc = self.action.split(':').next().unwrap_or_default();
                let name = service(svc).map(|s| s.name.as_str()).unwrap_or(svc);
                format!("Grant {name} read")
            }
        }
    }

    /// Where the grant button goes: the account's access page with the
    /// scope ticked, or the statement filled in, ready for the update.
    pub fn grant_path(&self) -> String {
        let mut p = format!(
            "/settings/integrations/aws/access/?account={}",
            urlencoding::encode(&self.account)
        );
        match (&self.custom, self.scope.is_empty()) {
            (_, false) => p.push_str(&format!("&grant={}", urlencoding::encode(&self.scope))),
            (Some(c), true) => p.push_str(&format!(
                "&add={}",
                urlencoding::encode(&serde_json::to_string(c).unwrap_or_default())
            )),
            _ => {}
        }
        p
    }

    /// The IAM actions a re-check asks the simulator about.
    pub fn actions(&self) -> Vec<String> {
        match (scope(&self.scope), &self.custom) {
            (Some(_), _) => vec![self.action.clone()],
            (None, Some(c)) => c
                .actions
                .iter()
                .filter(|a| !a.contains('*'))
                .cloned()
                .collect(),
            _ => vec![self.action.clone()],
        }
    }

    /// A re-check's resource: what was refused, or every resource.
    pub fn resource_or_all(&self) -> String {
        if self.resource.is_empty() {
            "*".into()
        } else {
            self.resource.clone()
        }
    }
}

/// What a run's question grants: what one account needs, in one plain
/// question with one button.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub account: String,
    pub needs: Vec<Need>,
}

/// "A, B and C".
pub fn and_list(v: &[String]) -> String {
    match v {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

impl Grant {
    /// The first account's needs, each grant once. `None` when there are
    /// none.
    pub fn of(needs: &[Need]) -> Option<Grant> {
        let account = needs.first()?.account.clone();
        let mut out: Vec<Need> = Vec::new();
        for n in needs.iter().filter(|n| n.account == account) {
            let same = out.iter().any(|o| {
                (!n.scope.is_empty() && o.scope == n.scope)
                    || (n.scope.is_empty() && o.scope.is_empty() && o.custom == n.custom)
            });
            if !same {
                out.push(n.clone());
            }
        }
        Some(Grant {
            account,
            needs: out,
        })
    }

    /// One grant for each account in `needs`, in the order they were
    /// refused.
    pub fn by_account(needs: &[Need]) -> Vec<Grant> {
        let mut out: Vec<Grant> = Vec::new();
        for n in needs {
            if out.iter().any(|g| g.account == n.account) {
                continue;
            }
            let here: Vec<Need> = needs
                .iter()
                .filter(|o| o.account == n.account)
                .cloned()
                .collect();
            out.extend(Grant::of(&here));
        }
        out
    }

    pub fn labels(&self) -> Vec<String> {
        self.needs.iter().map(Need::label).collect()
    }

    /// "To fix this, CoderHelm needs to read API Gateway and Security Hub
    /// findings in account 123456789012."
    pub fn question(&self) -> String {
        format!(
            "To fix this, CoderHelm needs to read {} in account {}.",
            and_list(&self.labels()),
            self.account
        )
    }

    /// The grant button's words.
    pub fn button(&self) -> String {
        match self.needs.as_slice() {
            [one] => one.grant_option(),
            _ => format!("Grant {} read", and_list(&self.labels())),
        }
    }

    /// The account's access page with every scope ticked and every
    /// statement filled in.
    pub fn path(&self) -> String {
        let mut p = format!(
            "/settings/integrations/aws/access/?account={}",
            urlencoding::encode(&self.account)
        );
        let scopes: Vec<&str> = self
            .needs
            .iter()
            .filter(|n| !n.scope.is_empty())
            .map(|n| n.scope.as_str())
            .collect();
        if !scopes.is_empty() {
            p.push_str(&format!(
                "&grant={}",
                urlencoding::encode(&scopes.join(","))
            ));
        }
        let added: Vec<&Custom> = self
            .needs
            .iter()
            .filter(|n| n.scope.is_empty())
            .filter_map(|n| n.custom.as_ref())
            .collect();
        if !added.is_empty() {
            p.push_str(&format!(
                "&add={}",
                urlencoding::encode(&serde_json::to_string(&added).unwrap_or_default())
            ));
        }
        p
    }

    /// What AWS refused, one line each, for "what the run tried".
    pub fn refused(&self) -> Vec<String> {
        self.needs
            .iter()
            .map(|n| {
                if n.resource.is_empty() {
                    format!("AWS refused {} to CoderHelm's role", n.action)
                } else {
                    format!(
                        "AWS refused {} on {} to CoderHelm's role",
                        n.action, n.resource
                    )
                }
            })
            .collect()
    }

    /// `a` grants every need.
    pub fn covered_by(&self, a: &Access) -> bool {
        self.needs.iter().all(|n| covers(a, n))
    }
}

/// What stands where an AWS name was in [`without_names`].
pub const NAME_LEFT_OUT: &str = "(name left out)";

/// Pure: `text` as it may stand in a pull request, which can be public: no
/// account number, no ARN and no name of a resource AWS refused in `needs`.
pub fn without_names(text: &str, needs: &[Need]) -> String {
    use regex::Regex;
    use std::sync::LazyLock;
    static ARN: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"arn:aws[a-z-]*:[^\s"'`,;)]+"#).expect("valid pattern"));
    static IN_ACCOUNT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(in|of|from|for) (?:the )?(?:AWS )?account \d{4}[ -]?\d{4}[ -]?\d{4}\b")
            .expect("valid pattern")
    });
    static ACCOUNT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\b\d{4}[ -]?\d{4}[ -]?\d{4}\b").expect("valid pattern"));
    let mut out = ARN.replace_all(text, NAME_LEFT_OUT).into_owned();
    let mut names: Vec<String> = needs
        .iter()
        .flat_map(|n| resource_names(&n.resource))
        .collect();
    // The longest first: a path before its last part.
    names.sort_by_key(|n| std::cmp::Reverse(n.len()));
    names.dedup();
    for n in names {
        // Whole words, as AWS writes them: a table `data` leaves "database".
        let edge = |c: Option<char>| match c {
            Some(c) if c.is_alphanumeric() || c == '_' => r"\b",
            _ => "",
        };
        let (before, after) = (edge(n.chars().next()), edge(n.chars().last()));
        let Ok(re) = Regex::new(&format!("{before}{}{after}", regex::escape(&n))) else {
            continue;
        };
        out = re.replace_all(&out, NAME_LEFT_OUT).into_owned();
    }
    let out = IN_ACCOUNT.replace_all(&out, "$1 the AWS account");
    ACCOUNT.replace_all(&out, "(number left out)").into_owned()
}

/// The names in a refused resource's ARN: `orders-export` and
/// `orders-export/2026/a.csv` for an object, `/aws/lambda/checkout` and
/// `checkout` for a log group. Never the type before it.
fn resource_names(arn: &str) -> Vec<String> {
    let parts: Vec<&str> = arn.splitn(6, ':').collect();
    let [_, _, service, _, _, resource] = parts.as_slice() else {
        return Vec::new();
    };
    // An object's key can hold a colon; elsewhere it ends a part.
    let pieces: Vec<&str> = match *service {
        "s3" => vec![resource],
        _ => resource.split(':').collect(),
    };
    let mut out: Vec<String> = Vec::new();
    for (i, piece) in pieces.iter().enumerate() {
        // `log-group:<name>`, `table/<name>`: the first word is the type.
        let named = if i == 0 && pieces.len() > 1 {
            continue;
        } else if i == 0 && *service != "s3" && !piece.starts_with('/') {
            piece.split_once('/').map_or(*piece, |(_, rest)| rest)
        } else {
            piece
        };
        out.push(named.to_string());
        let inside: Vec<&str> = named.split('/').filter(|p| !p.is_empty()).collect();
        let names: Vec<&str> = match *service {
            "s3" => inside
                .first()
                .into_iter()
                .chain(inside.last())
                .copied()
                .collect(),
            // Types and names take turns: `/apis/<id>/routes`,
            // `table/<name>/index/<name>`.
            "apigateway" => inside.iter().skip(1).step_by(2).copied().collect(),
            "dynamodb" => inside.iter().step_by(2).copied().collect(),
            // `loadbalancer/app/<name>/<id>`.
            "elasticloadbalancing" => inside,
            _ => inside.last().into_iter().copied().collect(),
        };
        out.extend(names.iter().map(|n| n.to_string()));
        // AWS adds a dash and six characters to a secret's name.
        if *service == "secretsmanager" {
            let own = |n: &str| {
                Some(
                    n.rsplit_once('-')
                        .filter(|(_, s)| s.len() == 6)?
                        .0
                        .to_string(),
                )
            };
            out.extend([named].into_iter().chain(names).filter_map(own));
        }
    }
    out.retain(|n| n.chars().filter(|c| c.is_alphanumeric()).count() > 3 && !n.contains('*'));
    out
}

/// Pure: the role CoderHelm reads through for `account`'s access: the
/// account's own connection, or, when the team adopted a hand-made
/// `CoderhelmReadOnly` role, that role as one of the team's data sources
/// in the account already reaches it (its trust policy and External ID
/// carry over unchanged). `sources` are the AWS targets of the team's data
/// sources.
pub fn target_for(
    account: &crate::live::aws_account::AwsAccount,
    sources: &[crate::live::aws::AwsTarget],
) -> crate::live::aws::AwsTarget {
    let own = account.target();
    let want = account.access_role();
    if own.role_arn.rsplit('/').next() == Some(want.as_str()) {
        return own;
    }
    sources
        .iter()
        .find(|t| {
            t.account() == account.account
                && t.role_arn.rsplit('/').next() == Some(want.as_str())
                && !t.external_id.is_empty()
        })
        .map(|t| crate::live::aws::AwsTarget {
            role_arn: t.role_arn.clone(),
            external_id: t.external_id.clone(),
            region: account.region.clone(),
            ..Default::default()
        })
        .unwrap_or(own)
}

/// Pure: the hand-made roles the team could adopt in `account`: each
/// `CoderhelmReadOnly*` role one of its data sources reads through there,
/// with those sources' names, other than the role access goes to now.
pub fn adoptable(
    account: &crate::live::aws_account::AwsAccount,
    sources: &[(String, crate::live::aws::AwsTarget)],
) -> Vec<(String, Vec<String>)> {
    let current = account.access_role();
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for (name, t) in sources {
        let role = t
            .role_arn
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_string();
        if t.account() != account.account
            || !role.starts_with(crate::live::aws::ROLE_PREFIX)
            || role == current
        {
            continue;
        }
        match out.iter_mut().find(|(r, _)| *r == role) {
            Some((_, names)) => names.push(name.clone()),
            None => out.push((role, vec![name.clone()])),
        }
    }
    out
}

/// Pure: the chosen access grants what `need` asks for.
pub fn covers(a: &Access, need: &Need) -> bool {
    if !need.scope.is_empty() {
        return a.has(&need.scope);
    }
    let Some(c) = &need.custom else {
        return false;
    };
    c.actions.iter().all(|act| {
        a.custom.iter().any(|x| {
            x.actions.iter().any(|p| action_matches(p, act))
                && c.resources.iter().all(|r| {
                    x.resources
                        .iter()
                        .any(|p| p == "*" || resource_matches(p, r))
                })
        })
    })
}

/// Pure: `a` with what `need` asks for added (a scope ticked, or its
/// statement added).
pub fn with_need(a: &Access, need: &Need) -> Access {
    let mut out = a.clone();
    if covers(a, need) {
        return out;
    }
    if !need.scope.is_empty() {
        out.scopes.push(need.scope.clone());
    } else if let Some(c) = &need.custom {
        out.custom.push(c.clone());
    }
    check(&out).unwrap_or(out)
}

/// Pure: the action and resource an AWS refusal names ("... is not
/// authorized to perform: apigateway:GET on resource:
/// arn:aws:apigateway:us-east-1::/apis because ...").
pub fn refused_in(message: &str) -> Option<(String, String)> {
    let (_, rest) = message.split_once("perform: ")?;
    let action: String = rest
        .chars()
        .take_while(|c| !c.is_whitespace() && *c != ',')
        .collect();
    if !action.contains(':') {
        return None;
    }
    let resource = rest
        .split_once("on resource: ")
        .map(|(_, r)| {
            r.chars()
                .take_while(|c| !c.is_whitespace() && *c != ',')
                .collect::<String>()
                .trim_end_matches('.')
                .to_string()
        })
        .unwrap_or_default();
    Some((action, resource))
}

pub mod page;
pub mod reader;
pub mod store;

#[cfg(test)]
mod tests;
