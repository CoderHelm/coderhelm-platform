use super::*;

const ACCOUNT: &str = "123456789012";
const ROLE: &str = "CoderHelmLogReader";
const TEMPLATE_URL: &str = "https://b.s3.amazonaws.com/launch/v1.2.3/coderhelm-aws-access.yaml";

fn scopes(keys: &[&str]) -> Access {
    Access {
        scopes: keys.iter().map(|k| k.to_string()).collect(),
        ..Default::default()
    }
}

#[test]
fn every_scope_action_is_an_aws_read_from_the_reference() {
    for s in SCOPES {
        assert!(!s.name.is_empty() && !s.reads.is_empty() && !s.never.is_empty());
        for st in s.statements {
            for a in st.actions {
                let Some((_, _, kind)) = lookup(a) else {
                    panic!("{a} ({}) isn't in AWS's reference", s.key)
                };
                assert_ne!(kind, Kind::Write, "{a} is a change");
                assert!(never_reason(a).is_none(), "{a} is never read");
            }
        }
    }
}

#[test]
fn a_scope_is_its_exact_read_only_statements() {
    let p = statements(&scopes(&["apigateway"]), ACCOUNT, ROLE);
    let api = p
        .iter()
        .find(|s| s["Sid"] == "ReadApiGateway")
        .expect("the scope's statement");
    assert_eq!(api["Effect"], "Allow");
    assert_eq!(api["Action"], "apigateway:GET");
    let res: Vec<&str> = api["Resource"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_str().unwrap())
        .collect();
    assert!(res.contains(&"arn:aws:apigateway:*::/restapis/*"));
    assert!(res.contains(&"arn:aws:apigateway:*::/apis/*"));
    assert!(!res.iter().any(|r| r.contains("apikeys")), "never API keys");
    // No other scope's statement, and the guards are always there.
    assert!(!p.iter().any(|s| s["Sid"] == "ReadSecurityHubFindings"));
    for sid in [
        "ReadThroughCloudControl",
        "CheckOwnAccess",
        "NeverReadSecretValues",
        "NeverReadSecretsButTheReadOnlyUsers",
        "NeverReadApiKeys",
    ] {
        assert!(p.iter().any(|s| s["Sid"] == sid), "{sid}");
    }
    let deny = p
        .iter()
        .find(|s| s["Sid"] == "NeverReadSecretValues")
        .unwrap();
    assert_eq!(deny["Effect"], "Deny");
    let denied = deny["Action"].as_array().unwrap();
    for a in ["ec2:GetPasswordData", "dynamodb:Scan", "glue:GetConnection"] {
        assert!(denied.iter().any(|x| x == a), "{a}");
    }
    // Every allow is a read: no action starts with a change verb.
    for s in p.iter().filter(|s| s["Effect"] == "Allow") {
        let acts: Vec<String> = match &s["Action"] {
            Value::String(a) => vec![a.clone()],
            Value::Array(l) => l.iter().map(|x| x.as_str().unwrap().to_string()).collect(),
            _ => panic!(),
        };
        for a in acts {
            let name = a.split(':').nth(1).unwrap();
            assert!(
                starts_with_read_verb(name)
                    || name == "GET"
                    || [
                        "StartQuery",
                        "StopQuery",
                        "Decrypt",
                        "SimulatePrincipalPolicy"
                    ]
                    .contains(&name),
                "{a}"
            );
        }
    }
}

#[test]
fn named_buckets_are_the_only_object_reads() {
    let a = check(&Access {
        scopes: vec!["s3".into()],
        buckets: vec!["s3://exports-example/".into(), "exports-example".into()],
        ..Default::default()
    })
    .unwrap();
    assert_eq!(a.buckets, vec!["exports-example"]);
    let p = statements(&a, ACCOUNT, ROLE);
    let objects = p
        .iter()
        .find(|s| s["Sid"] == "ReadNamedBucketObjects")
        .unwrap();
    assert_eq!(objects["Resource"], "arn:aws:s3:::exports-example/*");
    // Without a named bucket: no object read at all.
    let none = statements(&scopes(&["s3"]), ACCOUNT, ROLE);
    assert!(!serde_json::to_string(&none)
        .unwrap()
        .contains("s3:GetObject"));
}

#[test]
fn reads_are_taken_and_everything_else_is_refused_with_why() {
    assert_eq!(check_action("sqs:ListQueues").unwrap(), "sqs:ListQueues");
    assert_eq!(check_action("SQS:listqueues").unwrap(), "sqs:ListQueues");
    // It also covers ec2:DescribeInstanceAttribute (user data), which the
    // template's guard policy denies whatever allows it, so it is taken.
    assert_eq!(check_action("ec2:Describe*").unwrap(), "ec2:Describe*");
    assert_eq!(check_action("apigateway:GET").unwrap(), "apigateway:GET");
    let refused = |a: &str, word: &str| {
        let e = check_action(a).expect_err(a);
        assert!(e.contains(word), "{a}: {e}");
    };
    refused("*", "every action");
    refused("ec2:*", "including changes");
    refused("iam:CreateRole", "may change something");
    refused("iam:PutRolePolicy", "may change something");
    refused("ec2:TerminateInstances", "may change something");
    refused("secretsmanager:GetSecretValue", "secret's value");
    refused("ssm:GetParameter", "value");
    refused("ssm:Get*", "never takes");
    refused("dynamodb:GetItem", "rows");
    refused("sqs:ReceiveMessage", "takes messages");
    refused("s3:GetObject", "name the bucket");
    refused("s3:ListAllMyBuckets", "S3 bucket list and policies");
    refused("Create*", "service:Action");
    refused("nosuchservice:ListThings", "isn't a service");
    refused("logs:Get*", "never takes");
    refused("ec2:*Instances", "read verb");
}

#[test]
fn a_pasted_policy_is_checked_statement_by_statement() {
    let ok = parse_pasted(
        r#"{"Version":"2012-10-17","Statement":[
            {"Sid":"Queues","Effect":"Allow","Action":["sqs:ListQueues","sqs:GetQueueAttributes"],"Resource":"*"},
            {"Effect":"Allow","Action":"ec2:DescribeInstances","Resource":["arn:aws:ec2:us-east-1:123456789012:instance/*"]}
        ]}"#,
    )
    .unwrap();
    assert_eq!(ok.len(), 2);
    assert_eq!(
        ok[0].actions,
        vec!["sqs:GetQueueAttributes", "sqs:ListQueues"]
    );
    assert_eq!(ok[0].note, "Queues");
    assert_eq!(
        ok[1].resources,
        vec!["arn:aws:ec2:us-east-1:123456789012:instance/*"]
    );
    // One statement, no Resource: every resource.
    let one = parse_pasted(r#"{"Effect":"Allow","Action":"sqs:ListQueues"}"#).unwrap();
    assert_eq!(one[0].resources, vec!["*"]);
    let errs = parse_pasted(
        r#"[{"Effect":"Deny","Action":"sqs:ListQueues"},
            {"Effect":"Allow","NotAction":"iam:*","Resource":"*"},
            {"Effect":"Allow","Action":"sqs:ListQueues","Resource":"*","Condition":{"Bool":{"aws:SecureTransport":"true"}}},
            {"Effect":"Allow","Action":["sqs:DeleteQueue","secretsmanager:GetSecretValue"],"Resource":"*"}]"#,
    )
    .unwrap_err();
    let all = errs.join(" | ");
    assert!(all.contains("Statement 1: only Allow"), "{all}");
    assert!(all.contains("Statement 2: NotAction"), "{all}");
    assert!(all.contains("Statement 3: conditions"), "{all}");
    assert!(all.contains("Statement 4: sqs:DeleteQueue"), "{all}");
    assert!(all.contains("secret's value"), "{all}");
    assert!(parse_pasted("not json").unwrap_err()[0].contains("isn't JSON"));
    assert!(check_resource("arn:aws:sqs:us-east-1:123456789012:q,x").is_err());
    assert!(check_resource("arn:aws:sqs:us-east-1:123456789012:q'; rm").is_err());
}

#[test]
fn a_choice_is_normalized_or_refused() {
    let a = check(&Access {
        scopes: vec!["costs".into(), "apigateway".into(), "apigateway".into()],
        custom: vec![
            Custom {
                actions: vec!["sqs:ListQueues".into()],
                resources: vec![],
                note: String::new(),
            },
            Custom {
                actions: vec!["SQS:ListQueues".into()],
                resources: vec!["*".into()],
                note: String::new(),
            },
        ],
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        a.scopes,
        vec!["apigateway", "costs"],
        "checklist order, once each"
    );
    assert_eq!(a.custom.len(), 1, "the same statement once");
    let e = check(&Access {
        scopes: vec!["everything".into()],
        buckets: vec!["Not A Bucket".into()],
        role: "AdminRole".into(),
        ..Default::default()
    })
    .unwrap_err()
    .join(" ");
    assert!(e.contains("everything isn't a scope"), "{e}");
    assert!(e.contains("isn't a bucket name"), "{e}");
    assert!(e.contains("AdminRole can't hold"), "{e}");
    assert!(check(&Access {
        role: "CoderhelmReadOnly".into(),
        ..Default::default()
    })
    .is_ok());
    let many = Access {
        custom: (0..9)
            .map(|i| Custom {
                actions: vec!["sqs:ListQueues".into()],
                resources: vec![format!("arn:aws:sqs:us-east-1:123456789012:q{i}")],
                note: String::new(),
            })
            .collect(),
        ..Default::default()
    };
    assert!(check(&many).unwrap_err().join(" ").contains("At most 8"));
}

#[test]
fn the_stack_parameters_round_trip() {
    let a = check(&Access {
        scopes: vec!["apigateway".into(), "securityhub".into()],
        buckets: vec!["exports-example".into()],
        custom: vec![Custom {
            actions: vec!["sqs:ListQueues".into(), "sqs:GetQueueAttributes".into()],
            resources: vec!["arn:aws:sqs:us-east-1:123456789012:orders".into()],
            note: "queues".into(),
        }],
        role: ROLE.into(),
    })
    .unwrap();
    let p = params(&a, ROLE);
    assert_eq!(p[0], ("RoleName".into(), ROLE.into()));
    assert!(p.contains(&("ApiGateway".into(), "on".into())));
    assert!(p.contains(&("CostExplorer".into(), "off".into())));
    assert!(p.contains(&(
        "Added1Actions".into(),
        "sqs:GetQueueAttributes,sqs:ListQueues".into()
    )));
    assert!(p.contains(&("Added8Actions".into(), String::new())));
    let back = from_params(&p);
    assert_eq!(back.scopes, a.scopes);
    assert_eq!(back.buckets, a.buckets);
    assert_eq!(back.custom[0].actions, a.custom[0].actions);
    assert_eq!(back.custom[0].resources, a.custom[0].resources);
    assert_eq!(back.role, ROLE);
}

#[test]
fn the_one_click_link_creates_the_stack_with_the_choice() {
    let a = scopes(&["apigateway", "securityhub"]);
    let u = quick_create_url(TEMPLATE_URL, "eu-west-1", &a, ROLE);
    assert!(u.starts_with(
        "https://console.aws.amazon.com/cloudformation/home?region=eu-west-1#/stacks/quickcreate?"
    ));
    assert!(u.contains("stackName=CoderHelmLogReaderUpdate-AwsAccess-CoderHelmLogReader"));
    assert!(u.contains(&format!(
        "templateURL={}",
        urlencoding::encode(TEMPLATE_URL)
    )));
    assert!(u.contains("&param_ApiGateway=on") && u.contains("&param_SecurityHub=on"));
    assert!(!u.contains("param_Lambda"), "defaults are left out: {u}");
    // The role's DescribeStacks on CoderHelmLogReaderUpdate-* covers it.
    assert!(stack_name(ROLE).starts_with(crate::log_reader::UPDATE_STACK_PREFIX));
    assert_eq!(
        stack_name("CoderhelmReadOnly.x"),
        "CoderHelmLogReaderUpdate-AwsAccess-CoderhelmReadOnly-x"
    );
}

#[test]
fn the_command_creates_or_updates_the_stack_with_every_parameter() {
    let a = check(&Access {
        scopes: vec!["lambda".into()],
        custom: vec![Custom {
            actions: vec!["sqs:ListQueues".into()],
            resources: vec![],
            note: String::new(),
        }],
        ..Default::default()
    })
    .unwrap();
    let create = cli_command(TEMPLATE_URL, "us-east-1", &a, ROLE, false);
    let update = cli_command(TEMPLATE_URL, "us-east-1", &a, ROLE, true);
    assert!(create.starts_with("aws cloudformation create-stack --region us-east-1 --stack-name CoderHelmLogReaderUpdate-AwsAccess-CoderHelmLogReader"));
    assert!(update.starts_with("aws cloudformation update-stack "));
    assert!(update.contains("--capabilities CAPABILITY_NAMED_IAM"));
    // The parameters are one single-quoted JSON list, with every parameter.
    let json_part = update
        .split_once("--parameters '")
        .unwrap()
        .1
        .trim_end_matches('\'');
    let v: Value = serde_json::from_str(json_part).unwrap();
    assert_eq!(v.as_array().unwrap().len(), params(&a, ROLE).len());
    assert!(json_part.contains(r#"{"ParameterKey":"Lambda","ParameterValue":"on"}"#));
    assert!(!json_part.contains('\''));
    assert_eq!(
        cloudshell_url("us-east-1"),
        "https://console.aws.amazon.com/cloudshell/home?region=us-east-1"
    );
}

#[test]
fn the_checked_in_template_is_the_rendered_one() {
    let rendered = template();
    if std::env::var("UPDATE_AWS_ACCESS_TEMPLATE").is_ok() {
        std::fs::write(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../infra/cfn/coderhelm-aws-access.yaml"
            ),
            &rendered,
        )
        .unwrap();
        return;
    }
    assert_eq!(
        TEMPLATE, rendered,
        "run UPDATE_AWS_ACCESS_TEMPLATE=1 cargo test -p common aws_access to render it again"
    );
    let y: serde_yaml::Value = serde_yaml::from_str(TEMPLATE).expect("the template is YAML");
    let params = y["Parameters"].as_mapping().unwrap();
    assert_eq!(params.len(), 1 + SCOPES.len() + 1 + 2 * MAX_CUSTOM);
    for s in SCOPES {
        assert!(params.contains_key(s.param), "{}", s.param);
        for st in s.statements {
            for a in st.actions {
                assert!(TEMPLATE.contains(&format!("- \"{a}\"")), "{a}");
            }
        }
    }
    for (a, _) in NEVER {
        assert!(TEMPLATE.contains(&format!("- \"{a}\"")), "{a} is denied");
    }
    // The names in [`params`] are the template's.
    for (k, _) in super::params(&Access::default(), ROLE) {
        assert!(params.contains_key(k.as_str()), "{k}");
    }
}

#[test]
fn the_templates_patterns_take_reads_and_refuse_the_rest() {
    // CloudFormation's own engine takes the pattern as it is; Rust's
    // needs room for its bounded repetition.
    let actions = regex::RegexBuilder::new(ACTIONS_PATTERN)
        .size_limit(1 << 28)
        .build()
        .unwrap();
    for ok in [
        "",
        "sqs:ListQueues",
        "ec2:Describe*",
        "apigateway:GET",
        "sqs:ListQueues,sqs:GetQueueAttributes",
        "secretsmanager:ListSecrets",
    ] {
        assert!(actions.is_match(ok), "{ok}");
    }
    for bad in [
        "*",
        "ec2:*",
        "iam:CreateRole",
        "s3:GetObject",
        "s3express:GetObject",
        "s3-object-lambda:GetObject",
        "sqs:ReceiveMessage",
        "sqs:ListQueues,iam:PassRole",
        "sqs:List*Queue",
    ] {
        assert!(!actions.is_match(bad), "{bad}");
    }
    let resources = regex::RegexBuilder::new(RESOURCES_PATTERN)
        .size_limit(1 << 28)
        .build()
        .unwrap();
    assert!(resources.is_match("*"));
    assert!(resources.is_match(
        "arn:aws:sqs:us-east-1:123456789012:orders,arn:aws:sqs:us-east-1:123456789012:jobs"
    ));
    assert!(!resources.is_match("arn:aws:sqs:us-east-1:123456789012:o'x"));
    assert!(!resources.is_match("orders"));
    let role =
        regex::Regex::new("^(CoderHelmLogReader|CoderhelmReadOnly[A-Za-z0-9+=,.@_-]{0,47})$")
            .unwrap();
    assert!(role.is_match("CoderhelmReadOnly") && role.is_match(ROLE));
    assert!(!role.is_match("OrganizationAccountAccessRole"));
}

#[test]
fn a_refused_read_is_the_scope_that_grants_it() {
    let (action, resource) = refused_in(
        "User: arn:aws:sts::123456789012:assumed-role/CoderHelmLogReader/coderhelm-x is not authorized to perform: apigateway:GET on resource: arn:aws:apigateway:us-east-1::/apis because no identity-based policy allows the apigateway:GET action",
    )
    .unwrap();
    assert_eq!(action, "apigateway:GET");
    assert_eq!(resource, "arn:aws:apigateway:us-east-1::/apis");
    let n = need_for(ACCOUNT, &action, &resource).unwrap();
    assert_eq!(n.scope, "apigateway");
    assert_eq!(
        n.question(),
        "To fix this, CoderHelm needs to read API Gateway in account 123456789012."
    );
    assert_eq!(n.grant_option(), "Grant API Gateway read");
    assert_eq!(
        n.grant_path(),
        "/settings/integrations/aws/access/?account=123456789012&grant=apigateway"
    );
    let sh = need_for(ACCOUNT, "securityhub:GetFindings", "").unwrap();
    assert_eq!(sh.scope, "securityhub");
    assert_eq!(sh.grant_option(), "Grant Security Hub findings read");
    // No scope has it: the one statement that would, plain-worded.
    let q = need_for(
        ACCOUNT,
        "sqs:ListQueues",
        "arn:aws:sqs:us-east-1:123456789012:*",
    )
    .unwrap();
    assert!(q.scope.is_empty());
    let c = q.custom.clone().unwrap();
    assert_eq!(c.actions, vec!["sqs:ListQueues"]);
    assert!(q
        .question()
        .contains(": list queues in account 123456789012."));
    assert!(q.grant_path().contains("&add="));
    // What CoderHelm never reads is never asked for.
    assert!(need_for(ACCOUNT, "secretsmanager:GetSecretValue", "").is_none());
    assert!(need_for(
        ACCOUNT,
        "apigateway:GET",
        "arn:aws:apigateway:us-east-1::/apikeys/abc"
    )
    .is_none());
    assert!(need_for(ACCOUNT, "iam:CreateRole", "").is_none());
    // Granting it covers it.
    let before = Access::default();
    assert!(!covers(&before, &n));
    let after = with_need(&before, &n);
    assert!(covers(&after, &n));
    assert_eq!(after.scopes, vec!["apigateway"]);
    let after_q = with_need(&after, &q);
    assert!(covers(&after_q, &q) && covers(&after_q, &n));
}

#[test]
fn the_diff_shows_exactly_what_the_update_changes() {
    let before = scopes(&["cloudwatch"]);
    let after = scopes(&["cloudwatch", "apigateway"]);
    let d = diff(Some(&before), &after, ACCOUNT, ROLE);
    let added: Vec<&str> = d
        .iter()
        .filter(|l| l.op == '+')
        .map(|l| l.text.as_str())
        .collect();
    let removed: Vec<&DiffLine> = d.iter().filter(|l| l.op == '-').collect();
    assert!(
        added.iter().any(|l| l.contains("\"apigateway:GET\"")),
        "{added:?}"
    );
    assert!(added.iter().any(|l| l.contains("ReadApiGateway")));
    assert!(removed.is_empty(), "{removed:?}");
    assert!(d
        .iter()
        .any(|l| l.op == ' ' && l.text.contains("logs:StartQuery")));
    let back = diff(Some(&after), &before, ACCOUNT, ROLE);
    assert!(back
        .iter()
        .any(|l| l.op == '-' && l.text.contains("ReadApiGateway")));
    // No stack yet: every line is new.
    assert!(diff(None, &before, ACCOUNT, ROLE)
        .iter()
        .all(|l| l.op == '+'));
    assert_eq!(
        changes(Some(&before), &after),
        vec!["Adds API Gateway (APIs and routes)"]
    );
    assert_eq!(
        changes(Some(&after), &before),
        vec!["Removes API Gateway (APIs and routes)"]
    );
}

#[test]
fn plain_words_for_an_action() {
    let sqs = service("sqs").unwrap().name.clone();
    assert_eq!(
        action_words("sqs:ListQueues"),
        format!("{sqs}: list queues")
    );
    assert!(action_words("ec2:Describe*").ends_with("describe (all)"));
    assert!(action_matches("ec2:Describe*", "EC2:DescribeInstances"));
    assert!(!action_matches("ec2:Describe*", "ec2:RunInstances"));
    assert!(resource_matches(
        "arn:aws:apigateway:*::/apis/*",
        "arn:aws:apigateway:us-east-1::/apis/abc/routes"
    ));
    assert!(!resource_matches(
        "arn:aws:apigateway:*::/apis/*",
        "arn:aws:apigateway:us-east-1::/apikeys"
    ));
}

#[test]
fn a_run_asks_in_one_plain_line_and_waits_for_a_person() {
    let needs = vec![
        need_for(
            ACCOUNT,
            "apigateway:GET",
            "arn:aws:apigateway:us-east-1::/apis",
        )
        .unwrap(),
        need_for(ACCOUNT, "securityhub:GetFindings", "").unwrap(),
        need_for(ACCOUNT, "securityhub:GetInsights", "").unwrap(),
    ];
    let g = Grant::of(&needs).unwrap();
    assert_eq!(g.needs.len(), 2, "one grant per scope");
    let q = crate::stop_judge::aws_access_ask(g.clone());
    assert_eq!(
        q.question,
        "To fix this, CoderHelm needs to read API Gateway and Security Hub findings in account 123456789012."
    );
    assert_eq!(
        q.options,
        vec![
            "Grant API Gateway and Security Hub findings read",
            EXPORT_OPTION
        ]
    );
    assert!(!q.has_default(), "access is only granted by a person");
    assert!(q.unanswered().contains("carries on by itself"));
    assert!(!q.question.contains(':'), "no IAM action in the question");
    assert_eq!(
        g.path(),
        "/settings/integrations/aws/access/?account=123456789012&grant=apigateway%2Csecurityhub"
    );
    let h = crate::handback::HandBack::aws_access(&q.question);
    assert_eq!(h.why(), crate::handback::HumanOnly::MissingAccess);
    // The run's stored question keeps the grant, for the wake.
    let run_q = crate::run_questions::Question {
        aws_grant: q.aws_grant.clone(),
        ..Default::default()
    };
    assert_eq!(run_q.aws_grant.as_ref().unwrap().account, ACCOUNT);
}

/// Text for a pull request loses the account's number and the names of
/// what AWS refused, and keeps the rest of the sentence.
#[test]
fn a_public_text_names_no_account_and_no_resource() {
    let need = |resource: &str| Need {
        account: "123456789012".into(),
        action: "logs:FilterLogEvents".into(),
        resource: resource.into(),
        ..Default::default()
    };
    let needs = [
        need("arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/checkout-total:*"),
        need("arn:aws:dynamodb:us-east-1:123456789012:table/fernway-carts"),
        need("arn:aws:s3:::fernway-exports/2026/totals.csv"),
        need("arn:aws:apigateway:us-east-1::/apis/a1b2c3d4e5/routes"),
        need("arn:aws:dynamodb:us-east-1:123456789012:table/data/index/by-fernway-day"),
        need("arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/fernway-front/50dc6c495c0c9188"),
        need("arn:aws:s3:::fernway-exports/at/09:30-carts.csv"),
        need("arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/fernway-key-AbC123"),
        need("*"),
    ];
    let said = |t: &str| without_names(t, &needs);
    assert_eq!(
        said("the total is summed in code, not read from Lambda in account 123456789012"),
        "the total is summed in code, not read from Lambda in the AWS account"
    );
    for t in [
        "read arn:aws:sqs:eu-west-1:210987654321:other-queue first",
        "the log group /aws/lambda/checkout-total",
        "what checkout-total writes",
        "the table fernway-carts",
        "s3://fernway-exports/2026/totals.csv",
        "the API a1b2c3d4e5",
        "the index by-fernway-day",
        "the load balancer fernway-front",
        "its id 50dc6c495c0c9188",
        "the key 09:30-carts.csv",
        "the secret fernway-key",
        "the table data",
        "account number 1234 5678 9012",
    ] {
        let out = said(t);
        assert!(out.contains("left out)"), "{out}");
        for private in [
            "arn:",
            "210987654321",
            "total",
            "carts",
            "exports",
            "a1b2c3d4e5",
            "5678",
            "fernway",
            "50dc6c",
            "09:30",
            "table data",
        ] {
            assert!(!out.to_lowercase().contains(private), "{private} in {out}");
        }
    }
    let plain = "the routes, the table and the log group are named in the code (1735400000)";
    assert_eq!(said(plain), plain);
    let inside = "the database, its index and metadata_table are described in the code";
    assert_eq!(said(inside), inside);
}
