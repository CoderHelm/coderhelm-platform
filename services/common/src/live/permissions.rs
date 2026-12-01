//! Whether a team's CoderHelmLogReader role has every permission this
//! release uses ([`crate::log_reader::ABILITIES`]), checked live.
//!
//! The exact way is IAM's policy simulator on the role itself
//! (`iam:SimulatePrincipalPolicy`, which the current template allows on
//! that one role): it answers per action, and says when a permissions
//! boundary or an organization policy (SCP) is what blocks it. A role made
//! before that permission falls back to the cheapest real read per ability
//! (one list call each), where a refusal marks the ability's actions
//! missing. Nothing is changed in the account.
//!
//! After someone presses Update, the check also looks for this release's
//! update stack (when the role may describe stacks), so a failure comes
//! back as one sentence and a fix: the stack failed, it isn't in the role's
//! account, a boundary or an SCP blocks the permissions.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::aws::{assume, AwsTarget, Session, TeamSession};
use crate::log_reader::{self, ABILITIES};

/// What the simulator said about one action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Simulated {
    pub action: String,
    pub allowed: bool,
    /// `Some(false)`: a permissions boundary on the role blocks it.
    pub boundary_allows: Option<bool>,
    /// `Some(false)`: an organization policy (SCP) blocks it.
    pub org_allows: Option<bool>,
}

/// This release's update stack, as CloudFormation describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum UpdateStack {
    /// The role may not describe stacks (roles made before it could).
    Unknown,
    NotFound,
    Found {
        status: String,
        reason: String,
    },
}

/// One live check of a role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionCheck {
    pub account: String,
    pub region: String,
    pub permissions_id: String,
    pub checked_at: String,
    /// The role could be taken on.
    pub works: bool,
    /// `simulate` or `probe` (empty when the role couldn't be taken on).
    pub method: String,
    /// Actions of this release the role lacks.
    pub missing: Vec<String>,
    /// Missing actions a boundary blocks, and ones an SCP blocks.
    pub boundary_blocks: Vec<String>,
    pub scp_blocks: Vec<String>,
    pub update_stack: UpdateStack,
    pub error: String,
    /// The account is the self-hosted install's own: its read-only
    /// permissions arrive with the install's version updates, never from a
    /// stack a person launches.
    #[serde(default)]
    /// Set only where the install keeps that account's CoderHelmLogReader
    /// current with each release ([`super::aws::reader_updates_with_release`]),
    /// so nobody is asked to update it and no update stack is offered.
    pub install_account: bool,
    /// Checked on the install's own read role (its stack keeps it current).
    #[serde(default)]
    pub install_role: bool,
    /// Actions of optional abilities ([`log_reader::OPTIONAL`]) the role
    /// lacks. They never make the role need an update by themselves.
    #[serde(default)]
    pub optional_missing: Vec<String>,
    /// The optional abilities were checked (the simulator answered).
    #[serde(default)]
    pub optional_checked: bool,
    /// Optional actions the role lacks because a permissions boundary blocks
    /// them (whatever its own policy says): on a self-hosted install, its
    /// permission limit, which only an AWS admin's access stack widens.
    #[serde(default)]
    pub optional_boundary_blocks: Vec<String>,
    /// The role checked (its name), so a missing permission is named on the role that lacks it.
    #[serde(default)]
    pub role: String,
}

/// What the page shows for one account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Problem {
    pub code: &'static str,
    pub message: String,
    pub fix: String,
}

impl PermissionCheck {
    /// A check of `target`'s role in this process: whether its account is
    /// the install's own, with a reader the release keeps current
    /// ([`super::aws::updates_with_release`]), is decided here, once.
    pub fn new(target: &AwsTarget, now: &str) -> Self {
        Self::for_install(
            target,
            now,
            super::aws::install_read_role().as_deref(),
            super::aws::reader_kept_by_release(),
        )
    }

    /// [`Self::new`] with the install's read role (`own`) and whether the
    /// install keeps its own account's reader current (`kept`) given.
    pub fn for_install(target: &AwsTarget, now: &str, own: Option<&str>, kept: bool) -> Self {
        PermissionCheck {
            account: target.account().to_string(),
            region: target.region.clone(),
            permissions_id: log_reader::permissions_id(),
            checked_at: now.to_string(),
            works: false,
            method: String::new(),
            missing: Vec::new(),
            boundary_blocks: Vec::new(),
            scp_blocks: Vec::new(),
            update_stack: UpdateStack::Unknown,
            error: String::new(),
            install_account: super::aws::reader_updates_with_release(&target.role_arn, own, kept),
            install_role: false,
            optional_missing: Vec::new(),
            optional_checked: false,
            optional_boundary_blocks: Vec::new(),
            role: target
                .role_arn
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_string(),
        }
    }

    /// Whether the role can do optional ability `key`: `None` when it
    /// wasn't checked (an older role answered with probes).
    pub fn optional_ability(&self, key: &str) -> Option<bool> {
        if !self.works || !self.optional_checked {
            return None;
        }
        let a = log_reader::ability(key)?;
        Some(
            !a.actions
                .iter()
                .any(|x| self.optional_missing.iter().any(|m| m == x)),
        )
    }

    /// The optional ability's actions the role lacks.
    pub fn optional_missing_for(&self, key: &str) -> Vec<&str> {
        log_reader::ability(key)
            .map(|a| {
                a.actions
                    .iter()
                    .copied()
                    .filter(|x| self.optional_missing.iter().any(|m| m == x))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// `up_to_date`, `update_needed` or `error`.
    pub fn status(&self) -> &'static str {
        if !self.works {
            "error"
        } else if self.missing.is_empty() {
            "up_to_date"
        } else {
            "update_needed"
        }
    }

    /// The abilities that lack at least one action, in page order.
    pub fn missing_abilities(&self) -> Vec<&'static str> {
        ABILITIES
            .iter()
            .filter(|a| {
                a.actions
                    .iter()
                    .any(|x| self.missing.iter().any(|m| m == x))
            })
            .map(|a| a.key)
            .collect()
    }

    /// Why an update can't fix it, or why it hasn't worked yet, in one
    /// sentence and a fix. `pressed` says someone pressed Update for this
    /// account, so a missing stack is worth naming.
    pub fn problem(&self, pressed: bool) -> Option<Problem> {
        let a = &self.account;
        if !self.works {
            return Some(Problem {
                code: "role",
                message: if self.error.is_empty() {
                    format!("CoderHelm couldn't take on the role in account {a}.")
                } else {
                    self.error.clone()
                },
                fix: format!("Check that the CoderHelmLogReader role still exists in account {a} and trusts this CoderHelm install with your External ID."),
            });
        }
        if self.missing.is_empty() {
            return None;
        }
        if self.install_account && self.scp_blocks.is_empty() && !self.boundary_blocks.is_empty() {
            // The install's own permission limit: no version update widens it,
            // only the access stack an AWS admin applies (Settings, System).
            return Some(Problem {
                code: "install_boundary",
                message: format!(
                    "This install's permission limit doesn't allow {} of these read-only permission{} yet.",
                    self.boundary_blocks.len(),
                    if self.boundary_blocks.len() == 1 { "" } else { "s" },
                ),
                fix: "An AWS admin applies the install's access update once (Settings, System, Version, Permissions: one link to the AWS console). No version update can change the limit.".into(),
            });
        }
        if self.install_account && self.scp_blocks.is_empty() {
            // What IAM said, on which role: nothing about why. Whether the
            // stack grants it was not read here, so it is never claimed.
            let role = if self.role.is_empty() {
                "this install's read role".to_string()
            } else {
                self.role.clone()
            };
            return Some(Problem {
                code: "install_update",
                message: format!(
                    "IAM's policy simulator says {role} isn't allowed {}.",
                    self.missing.join(", "),
                ),
                fix: "Nothing to do: the release brings its read-only permissions to this role in the install's own account (the reader update in the access stack, run after each version update).".into(),
            });
        }
        if !self.scp_blocks.is_empty() {
            return Some(Problem {
                code: "scp",
                message: format!(
                    "An organization policy (SCP) blocks {} of these permissions in account {a}.",
                    self.scp_blocks.len()
                ),
                fix: "Ask your AWS organization's admin to allow these read-only actions for the CoderHelmLogReader role, then check again.".into(),
            });
        }
        if !self.boundary_blocks.is_empty() {
            return Some(Problem {
                code: "boundary",
                message: format!(
                    "A permissions boundary on CoderHelmLogReader blocks {} of these permissions.",
                    self.boundary_blocks.len()
                ),
                fix: "Remove the boundary from the role, or add these read-only actions to it, then check again.".into(),
            });
        }
        let stack = log_reader::update_stack_name();
        match &self.update_stack {
            UpdateStack::Found { status, reason } if failed(status) => Some(Problem {
                code: "stack_failed",
                message: if reason.is_empty() {
                    format!("The update stack {stack} failed in AWS ({status}).")
                } else {
                    format!("The update stack {stack} failed in AWS ({status}: {reason}).")
                },
                // CoderHelm's role in the account only reads: it can't delete
                // or create a stack there, so one AWS admin action is named.
                fix: stack_failed_fix(status, &stack, a, &self.region),
            }),
            UpdateStack::Found { status, .. } if status.ends_with("_IN_PROGRESS") => Some(Problem {
                code: "stack_in_progress",
                message: format!("The update stack {stack} is still being created ({status})."),
                fix: "Wait for CREATE_COMPLETE; this page checks again by itself.".into(),
            }),
            UpdateStack::NotFound if pressed => Some(Problem {
                code: "stack_not_found",
                message: format!("There's no stack named {stack} in account {a}, region {}.", self.region),
                fix: format!("Sign in to AWS account {a}, the role's account, and press Update again: the stack must be created there."),
            }),
            UpdateStack::Unknown if pressed => Some(Problem {
                code: "not_yet",
                message: "The new permissions aren't on the role yet.".into(),
                fix: format!("Make sure you created the stack while signed in to account {a} and that it reached CREATE_COMPLETE, then check again."),
            }),
            _ => None,
        }
    }
}

impl PermissionCheck {
    /// Checked against this release's permissions (an older check is run
    /// again before it is shown as current).
    pub fn is_current(&self) -> bool {
        self.permissions_id == log_reader::permissions_id()
    }

    /// What the dashboard shows for the account: the state, every
    /// permission of this release grouped by what it reads (and which are
    /// missing), the one-click update and any problem. `template_url` is
    /// the install's role template ([`crate::public_urls::log_reader_template_url`]).
    pub fn view(&self, pressed: bool, template_url: &str) -> Value {
        self.view_with(pressed, template_url, &log_reader::Chosen::default())
    }

    /// [`Self::view`], with what the team chose in this account (its
    /// connected knowledge bases and its import buckets): the update keeps
    /// the role able to search and read them.
    pub fn view_with(
        &self,
        pressed: bool,
        template_url: &str,
        chosen: &log_reader::Chosen,
    ) -> Value {
        let missing: Vec<Value> = self
            .missing
            .iter()
            .map(|a| {
                let ab = log_reader::ability_of(a);
                json!({
                    "action": a,
                    "ability": ab.map(|x| x.key),
                    "ability_name": ab.map(|x| x.name),
                })
            })
            .collect();
        let abilities: Vec<Value> = ABILITIES
            .iter()
            .map(|a| {
                let optional = log_reader::OPTIONAL.contains(&a.key);
                let gone: Vec<&str> = a
                    .actions
                    .iter()
                    .copied()
                    .filter(|x| {
                        self.missing.iter().any(|m| m == x)
                            || (optional && self.optional_missing.iter().any(|m| m == x))
                    })
                    .collect();
                let blocked: Vec<&str> = gone
                    .iter()
                    .copied()
                    .filter(|x| {
                        self.boundary_blocks.iter().any(|m| m == x)
                            || self.optional_boundary_blocks.iter().any(|m| m == x)
                    })
                    .collect();
                // Another account's role: an optional read is turned on with the
                // role's one-click update stack, that read included.
                let turn_on_url = (optional && !gone.is_empty() && !self.install_account)
                    .then(|| log_reader::update_template_url(template_url))
                    .flatten()
                    .map(|t| {
                        let with = match a.key {
                            "infra" => chosen.with_infrastructure(true),
                            "inspector" => chosen.with_optin(true, chosen.health),
                            _ => chosen.with_optin(chosen.inspector, true),
                        };
                        log_reader::update_url(&t, &self.region, &with)
                    });
                json!({
                    "key": a.key,
                    "name": a.name,
                    "why": a.why,
                    "actions": a.actions,
                    "missing": gone,
                    "optional": optional,
                    "boundary_blocked": blocked,
                    "turn_on_url": turn_on_url,
                })
            })
            .collect();
        let update = (self.status() == "update_needed" && !self.install_account)
            .then(|| log_reader::update_template_url(template_url))
            .flatten()
            .map(|t| {
                json!({
                    "url": log_reader::update_url(&t, &self.region, chosen),
                    "stack_name": log_reader::update_stack_name_for(chosen),
                    "template_url": t,
                    "sign_in_account": self.account,
                    "stacks_url": log_reader::stack_list_url(&self.region),
                })
            });
        json!({
            "account": self.account,
            "region": self.region,
            "status": self.status(),
            "method": self.method,
            "checked_at": self.checked_at,
            "permissions_id": self.permissions_id,
            "current": self.is_current(),
            "missing_count": self.missing.len(),
            "missing": missing,
            "missing_abilities": self.missing_abilities(),
            "abilities": abilities,
            "update": update,
            "install_account": self.install_account,
            "role": self.role,
            "optional_missing": self.optional_missing,
            "problem": self.problem(pressed),
        })
    }
}

fn failed(status: &str) -> bool {
    status.contains("FAILED") || status.contains("ROLLBACK")
}

/// The one thing an AWS admin does for an update stack left failed in
/// account `account`: a stack that never finished creating
/// (`ROLLBACK_COMPLETE`, `CREATE_FAILED`) is deleted and created again; one
/// whose update rolled back still works and is updated again. CoderHelm's
/// read-only role there can't do either, and this page checks again by
/// itself once the stack is done.
pub fn stack_failed_fix(status: &str, stack: &str, account: &str, region: &str) -> String {
    let at = if region.is_empty() {
        format!("account {account}")
    } else {
        format!("account {account} ({region})")
    };
    if status.ends_with("_IN_PROGRESS") {
        // A rollback still running takes no update or delete yet.
        format!(
            "AWS is still rolling back the stack {stack} in {at} ({status}); nothing to do until \
             it finishes. This page checks again by itself."
        )
    } else if status == "UPDATE_ROLLBACK_FAILED" {
        format!(
            "An AWS admin in {at} continues the rollback of the stack {stack} (CloudFormation, \
             Stack actions, Continue update rollback). This page checks again by itself once the \
             stack is back."
        )
    } else if status.starts_with("UPDATE_") {
        format!(
            "An AWS admin in {at} runs this page's one-click update again on the stack {stack}; its \
             Events tab names what failed the last time. This page checks again by itself once \
             the stack reaches UPDATE_COMPLETE."
        )
    } else {
        format!(
            "An AWS admin in {at} deletes the stack {stack} in CloudFormation (its Events tab names \
             what failed) and creates it again with this page's one-click update. This page checks \
             again by itself once the stack reaches CREATE_COMPLETE."
        )
    }
}

/// Pure: the simulator's answers folded into a check.
pub fn apply_simulation(c: &mut PermissionCheck, results: &[Simulated]) {
    c.method = "simulate".into();
    c.optional_checked = true;
    for r in results {
        if !r.allowed && log_reader::is_optional(&r.action) {
            if !c.optional_missing.contains(&r.action) {
                c.optional_missing.push(r.action.clone());
                if r.boundary_allows == Some(false) {
                    c.optional_boundary_blocks.push(r.action.clone());
                }
            }
            continue;
        }
        if r.allowed || c.missing.contains(&r.action) {
            continue;
        }
        c.missing.push(r.action.clone());
        if r.org_allows == Some(false) {
            c.scp_blocks.push(r.action.clone());
        } else if r.boundary_allows == Some(false) {
            c.boundary_blocks.push(r.action.clone());
        }
    }
    order(&mut c.missing);
}

/// Pure: per-ability probe answers (`Some(false)`: refused) folded into a
/// check. The simulator itself was refused, so its action is missing too.
pub fn apply_probes(c: &mut PermissionCheck, probes: &[(&str, Option<bool>)]) {
    c.method = "probe".into();
    let mut missing: Vec<String> = vec!["iam:SimulatePrincipalPolicy".into()];
    for (key, ok) in probes {
        if *ok == Some(false) {
            if let Some(a) = log_reader::ability(key) {
                missing.extend(a.actions.iter().map(|s| s.to_string()));
            }
        }
    }
    missing.dedup();
    c.missing = missing;
    order(&mut c.missing);
}

/// Template order, once each.
fn order(v: &mut Vec<String>) {
    let all = log_reader::all_actions();
    v.sort_by_key(|a| all.iter().position(|x| x == a).unwrap_or(usize::MAX));
    v.dedup();
}

/// The resource each action is simulated on: one that the template's
/// statement for it covers, and of a type the action applies to. An action
/// without resource-level permissions (`logs:StopQuery`, `logs:DescribeLogGroups`)
/// is simulated on `*`: on any other ARN IAM's simulator answers implicitDeny
/// even when the role's policy allows it on `*` (iam_resource_types.json).
pub fn simulated_resource(action: &str, role_arn: &str, region: &str, account: &str) -> String {
    match action {
        "logs:StartQuery"
        | "logs:GetQueryResults"
        | "logs:FilterLogEvents"
        | "logs:GetLogEvents" => {
            format!("arn:aws:logs:{region}:{account}:log-group:coderhelm-permission-check")
        }
        "airflow:InvokeRestApi" => {
            format!("arn:aws:airflow:{region}:{account}:role/coderhelm-permission-check/Viewer")
        }
        "iam:SimulatePrincipalPolicy" => role_arn.to_string(),
        // Public parameters only.
        "ssm:GetParameters" => format!(
            "arn:aws:ssm:{region}::parameter/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
        ),
        // Allowed on CoderHelm's own update stacks only.
        "cloudformation:DescribeStacks" => format!(
            "arn:aws:cloudformation:{region}:{account}:stack/{}/coderhelm-permission-check",
            log_reader::update_stack_name()
        ),
        _ => "*".to_string(),
    }
}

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

use aws_sdk_sts::error::ProvideErrorMetadata;

fn refused(e: &impl ProvideErrorMetadata) -> bool {
    if e.code() == Some("ClientException") {
        return e
            .message()
            .is_some_and(|m| m.contains("not authorized") || m.contains("AccessDenied"));
    }
    crate::log_repo::live::is_refusal(e.code())
}

/// The simulator's answers, or `None` when the role may not ask it.
async fn simulate(s: &Session, target: &AwsTarget) -> Result<Vec<Simulated>, bool> {
    let iam = client!(aws_sdk_iam, s, "us-east-1".to_string());
    let account = target.account();
    let mut groups: Vec<(String, Vec<String>)> = Vec::new();
    for a in log_reader::simulated_actions() {
        let r = simulated_resource(a, &target.role_arn, &target.region, account);
        match groups.iter_mut().find(|(res, _)| *res == r) {
            Some((_, v)) => v.push(a.to_string()),
            None => groups.push((r, vec![a.to_string()])),
        }
    }
    let mut out = Vec::new();
    for (resource, actions) in groups {
        let r = iam
            .simulate_principal_policy()
            .policy_source_arn(&target.role_arn)
            .set_action_names(Some(actions))
            .resource_arns(resource)
            .send()
            .await;
        match r {
            Ok(o) => {
                for e in o.evaluation_results() {
                    use aws_sdk_iam::types::PolicyEvaluationDecisionType as D;
                    out.push(Simulated {
                        action: e.eval_action_name().to_string(),
                        allowed: matches!(e.eval_decision(), D::Allowed),
                        boundary_allows: e
                            .permissions_boundary_decision_detail()
                            .map(|d| d.allowed_by_permissions_boundary()),
                        org_allows: e
                            .organizations_decision_detail()
                            .map(|d| d.allowed_by_organizations()),
                    });
                }
            }
            // Refused: the role predates the permission. Anything else:
            // the simulator didn't answer; fall back the same way.
            Err(e) => return Err(refused(&e)),
        }
    }
    Ok(out)
}

/// The cheapest real read per ability: `Some(false)` when refused.
async fn probes(s: &TeamSession) -> Vec<(&'static str, Option<bool>)> {
    let ok = |r: Result<(), bool>| match r {
        Ok(()) => Some(true),
        Err(true) => Some(false),
        Err(false) => None,
    };
    let logs = super::aws::logs_client(s)
        .describe_log_groups()
        .limit(1)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| refused(&e));
    let metrics = super::metrics::probe(s).await.ok();
    let airflow = match super::airflow::list_environments(s).await {
        Ok(Some(_)) => Some(true),
        Ok(None) => Some(false),
        Err(_) => None,
    };
    let ecs = client!(aws_sdk_ecs, s, s.region.clone())
        .list_clusters()
        .max_results(1)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| refused(&e));
    // The role's own stack: a refusal means the ability is missing.
    let code = client!(aws_sdk_cloudformation, s, s.region.clone())
        .list_stack_resources()
        .stack_name(log_reader::ROLE_STACK)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| refused(&e));
    vec![
        ("logs", ok(logs)),
        ("metrics", metrics),
        ("airflow", airflow),
        ("ecs", ok(ecs)),
        ("code", ok(code)),
    ]
}

async fn update_stack(s: &Session) -> UpdateStack {
    let cfn = client!(aws_sdk_cloudformation, s, s.region.clone());
    match cfn
        .describe_stacks()
        .stack_name(log_reader::update_stack_name())
        .send()
        .await
    {
        Ok(o) => match o.stacks().first() {
            Some(st) => UpdateStack::Found {
                status: st
                    .stack_status()
                    .map(|x| x.as_str().to_string())
                    .unwrap_or_default(),
                reason: crate::truncate_str(st.stack_status_reason().unwrap_or(""), 300)
                    .to_string(),
            },
            None => UpdateStack::NotFound,
        },
        Err(e) if refused(&e) => UpdateStack::Unknown,
        Err(e) => {
            let not_found = e.code() == Some("ValidationError")
                && e.message().is_some_and(|m| m.contains("does not exist"));
            if not_found {
                UpdateStack::NotFound
            } else {
                UpdateStack::Unknown
            }
        }
    }
}

/// Takes on the role and checks every permission of this release.
pub async fn check(
    sts: &aws_sdk_sts::Client,
    target: &AwsTarget,
    actor: &str,
    now: &str,
) -> PermissionCheck {
    // The role every read of the account is made with ([`assume`]), also in
    // a self-hosted install's own account: the check and the reads can't
    // disagree about which role lacks what.
    check_for(sts, target, actor, PermissionCheck::new(target, now)).await
}

/// [`check`] filling in `c`, made for `target` ([`PermissionCheck::new`] or
/// [`PermissionCheck::for_install`]): what it says about the account (the
/// install's own or not) is kept whatever the role answers.
pub async fn check_for(
    sts: &aws_sdk_sts::Client,
    target: &AwsTarget,
    actor: &str,
    mut c: PermissionCheck,
) -> PermissionCheck {
    let session = match assume(sts, target, actor).await {
        Ok(s) => s,
        Err(e) => {
            c.error = e.message;
            return c;
        }
    };
    check_with(session, target, c).await
}

/// [`check`] with a session on `target`'s role.
async fn check_with(
    session: TeamSession,
    target: &AwsTarget,
    mut c: PermissionCheck,
) -> PermissionCheck {
    c.works = true;
    match simulate(&session, target).await {
        Ok(results) => apply_simulation(&mut c, &results),
        Err(_) => {
            let p = probes(&session).await;
            apply_probes(&mut c, &p);
        }
    }
    if !c.missing.is_empty() {
        c.update_stack = update_stack(&session).await;
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target() -> AwsTarget {
        AwsTarget {
            role_arn: "arn:aws:iam::111122223333:role/CoderHelmLogReader".into(),
            external_id: "x".into(),
            region: "eu-west-1".into(),
            ..Default::default()
        }
    }

    fn sim(action: &str, allowed: bool) -> Simulated {
        Simulated {
            action: action.into(),
            allowed,
            boundary_allows: None,
            org_allows: None,
        }
    }

    fn checked() -> PermissionCheck {
        let mut c = PermissionCheck::new(&target(), "2026-10-26T00:00:00Z");
        c.works = true;
        c
    }

    #[test]
    fn everything_allowed_is_up_to_date() {
        let mut c = checked();
        let all: Vec<Simulated> = log_reader::all_actions()
            .iter()
            .map(|a| sim(a, true))
            .collect();
        apply_simulation(&mut c, &all);
        assert_eq!(c.status(), "up_to_date");
        assert!(c.problem(true).is_none());
        assert_eq!(c.method, "simulate");
    }

    #[test]
    fn the_install_account_is_never_offered_an_update_stack() {
        let mut c = checked();
        c.install_account = true;
        apply_simulation(&mut c, &[sim("ecs:DescribeTasks", false)]);
        assert_eq!(c.status(), "update_needed");
        let v = c.view(
            true,
            "https://example.com/launch/v1.2.3/coderhelm-log-reader.yaml",
        );
        assert!(v["update"].is_null(), "no stack to launch: {v}");
        assert_eq!(v["install_account"], true);
        let p = c.problem(true).expect("says what happens");
        assert_eq!(p.code, "install_update");
        assert!(p.fix.starts_with("Nothing to do"));
        assert!(p.fix.contains("the release brings"));
        assert!(!p.fix.contains("Update in AWS"));
    }

    #[test]
    fn the_install_account_names_its_permission_limit_when_that_is_what_blocks() {
        let mut c = checked();
        c.install_account = true;
        apply_simulation(
            &mut c,
            &[Simulated {
                boundary_allows: Some(false),
                ..sim("logs:StopQuery", false)
            }],
        );
        let p = c.problem(false).expect("says why");
        assert_eq!(p.code, "install_boundary");
        assert!(p.fix.contains("AWS admin"));
        assert!(!p.fix.contains("next version update"));
    }

    #[test]
    fn optional_reads_say_whether_the_limit_blocks_them_and_how_another_account_turns_them_on() {
        let inspector = log_reader::ability("inspector").unwrap();
        let mut c = checked();
        let results: Vec<Simulated> = inspector
            .actions
            .iter()
            .map(|a| Simulated {
                boundary_allows: Some(false),
                ..sim(a, false)
            })
            .collect();
        apply_simulation(&mut c, &results);
        assert_eq!(c.status(), "up_to_date");
        assert_eq!(c.optional_boundary_blocks.len(), inspector.actions.len());
        let tpl = "https://b.s3.amazonaws.com/launch/v1.2.3/coderhelm-log-reader.yaml";
        let v = c.view(false, tpl);
        let row = |v: &Value, k: &str| {
            v["abilities"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["key"] == k)
                .unwrap()
                .clone()
        };
        let r = row(&v, "inspector");
        assert_eq!(
            r["boundary_blocked"].as_array().unwrap().len(),
            inspector.actions.len()
        );
        let url = r["turn_on_url"]
            .as_str()
            .expect("another account: the update stack link");
        assert!(url.contains("param_InspectorFindings=on"));
        assert!(!url.contains("param_HealthEvents=on"));
        // A read the role already has, or a required one, has no such link.
        assert!(row(&v, "logs")["turn_on_url"].is_null());
        // The install's own account switches it on its own stack instead.
        c.install_account = true;
        assert!(row(&c.view(false, tpl), "inspector")["turn_on_url"].is_null());
        // A check saved before the field still reads.
        let mut old = serde_json::to_value(checked()).unwrap();
        old.as_object_mut()
            .unwrap()
            .remove("optional_boundary_blocks");
        let back: PermissionCheck = serde_json::from_value(old).unwrap();
        assert!(back.optional_boundary_blocks.is_empty());
    }

    #[test]
    fn another_account_still_gets_the_update_stack() {
        let mut c = checked();
        apply_simulation(&mut c, &[sim("ecs:DescribeTasks", false)]);
        let v = c.view(
            false,
            "https://example.com/launch/v1.2.3/coderhelm-log-reader.yaml",
        );
        assert_eq!(v["install_account"], false);
        assert_eq!(v["status"], "update_needed");
    }

    #[test]
    fn a_check_saved_before_the_install_fields_still_reads() {
        let mut v = serde_json::to_value(checked()).unwrap();
        let o = v.as_object_mut().unwrap();
        o.remove("install_account");
        o.remove("install_role");
        let c: PermissionCheck = serde_json::from_value(v).unwrap();
        assert!(!c.install_account && !c.install_role);
    }

    #[test]
    fn missing_actions_are_listed_in_template_order() {
        let mut c = checked();
        apply_simulation(
            &mut c,
            &[
                sim("ecs:DescribeTasks", false),
                sim("ecs:ListTasks", false),
                sim("logs:GetLogEvents", true),
            ],
        );
        assert_eq!(c.status(), "update_needed");
        assert_eq!(c.missing, vec!["ecs:ListTasks", "ecs:DescribeTasks"]);
        assert_eq!(c.missing_abilities(), vec!["ecs"]);
        // Nothing pressed yet: no problem to show, just the update.
        assert!(c.problem(false).is_none());
    }

    #[test]
    fn a_boundary_or_an_scp_is_named() {
        let mut c = checked();
        apply_simulation(
            &mut c,
            &[
                Simulated {
                    boundary_allows: Some(false),
                    ..sim("ecs:ListTasks", false)
                },
                Simulated {
                    org_allows: Some(false),
                    ..sim("ecs:DescribeTasks", false)
                },
            ],
        );
        assert_eq!(c.problem(false).unwrap().code, "scp");
        let mut b = checked();
        apply_simulation(
            &mut b,
            &[Simulated {
                boundary_allows: Some(false),
                ..sim("ecs:ListTasks", false)
            }],
        );
        let p = b.problem(false).unwrap();
        assert_eq!(p.code, "boundary");
        assert!(p.message.contains("permissions boundary"));
    }

    #[test]
    fn missing_infrastructure_reads_never_need_an_update_by_themselves() {
        let mut c = checked();
        let infra = log_reader::ability("infra").unwrap();
        let mut results: Vec<Simulated> = log_reader::checked_actions()
            .iter()
            .map(|a| sim(a, true))
            .collect();
        results.extend(infra.actions.iter().map(|a| sim(a, false)));
        apply_simulation(&mut c, &results);
        assert_eq!(c.status(), "up_to_date");
        assert_eq!(c.optional_ability("infra"), Some(false));
        assert_eq!(c.optional_missing_for("infra").len(), infra.actions.len());
        let v = c.view(false, "https://b/launch/v1/coderhelm-log-reader.yaml");
        let row = v["abilities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["key"] == "infra")
            .unwrap();
        assert_eq!(row["optional"], true);
        assert_eq!(
            row["missing"].as_array().unwrap().len(),
            infra.actions.len()
        );
        // Granted: the ability is there.
        let mut ok = checked();
        apply_simulation(&mut ok, &[sim("ec2:DescribeInstances", true)]);
        assert_eq!(ok.optional_ability("infra"), Some(true));
        // Probes can't tell.
        let mut p = checked();
        apply_probes(&mut p, &[("logs", Some(true))]);
        assert_eq!(p.optional_ability("infra"), None);
        // A check saved before optional abilities still reads.
        let mut old = serde_json::to_value(checked()).unwrap();
        old.as_object_mut().unwrap().remove("optional_missing");
        old.as_object_mut().unwrap().remove("optional_checked");
        let back: PermissionCheck = serde_json::from_value(old).unwrap();
        assert_eq!(back.optional_ability("infra"), None);
        assert!(
            simulated_resource("ssm:GetParameters", "r", "eu-west-1", "a")
                .starts_with("arn:aws:ssm:eu-west-1::parameter/aws/service/")
        );
    }

    #[test]
    fn an_old_role_falls_back_to_probes() {
        let mut c = checked();
        apply_probes(
            &mut c,
            &[
                ("logs", Some(true)),
                ("metrics", Some(true)),
                ("airflow", None),
                ("ecs", Some(false)),
                ("code", Some(false)),
            ],
        );
        assert_eq!(c.method, "probe");
        assert!(c
            .missing
            .contains(&"iam:SimulatePrincipalPolicy".to_string()));
        assert!(c.missing.contains(&"ecs:DescribeTasks".to_string()));
        assert!(c.missing.contains(&"lambda:ListTags".to_string()));
        assert!(!c.missing.iter().any(|m| m.starts_with("airflow:")));
        assert_eq!(c.missing_abilities(), vec!["check", "ecs", "code"]);
    }

    #[test]
    fn after_update_the_stack_says_what_went_wrong() {
        let mut c = checked();
        c.missing = vec!["ecs:ListTasks".into()];
        c.update_stack = UpdateStack::Found {
            status: "ROLLBACK_COMPLETE".into(),
            reason: "The role with name CoderHelmLogReader cannot be found.".into(),
        };
        let p = c.problem(true).unwrap();
        assert_eq!(p.code, "stack_failed");
        assert!(p.message.contains("cannot be found"));
        // One action for an AWS admin, never "press Update again".
        assert!(
            p.fix.starts_with("An AWS admin in account 111122223333"),
            "{}",
            p.fix
        );
        assert!(p.fix.contains("deletes the stack"), "{}", p.fix);
        assert!(!p.fix.to_lowercase().contains("press update"), "{}", p.fix);
        assert_eq!(crate::rendered::person_text(&p.fix), None, "{}", p.fix);
        for status in ["UPDATE_ROLLBACK_COMPLETE", "UPDATE_ROLLBACK_FAILED"] {
            let f = stack_failed_fix(
                status,
                "CoderHelmLogReaderUpdate",
                "111122223333",
                "us-east-1",
            );
            assert!(!f.contains("deletes"), "{f}");
            assert_eq!(crate::rendered::person_text(&f), None, "{f}");
        }
        // A rollback still running: no update, no delete, only a wait.
        for status in [
            "UPDATE_ROLLBACK_IN_PROGRESS",
            "ROLLBACK_IN_PROGRESS",
            "UPDATE_ROLLBACK_COMPLETE_CLEANUP_IN_PROGRESS",
        ] {
            let f = stack_failed_fix(
                status,
                "CoderHelmLogReaderUpdate",
                "111122223333",
                "us-east-1",
            );
            assert!(!f.contains("deletes") && !f.contains("update again"), "{f}");
            assert!(f.contains("checks again by itself"), "{f}");
            assert_eq!(crate::rendered::person_text(&f), None, "{f}");
        }
        c.update_stack = UpdateStack::NotFound;
        assert!(c.problem(false).is_none());
        let p = c.problem(true).unwrap();
        assert_eq!(p.code, "stack_not_found");
        assert!(p.fix.contains("111122223333"));
        c.update_stack = UpdateStack::Unknown;
        assert_eq!(c.problem(true).unwrap().code, "not_yet");
        c.update_stack = UpdateStack::Found {
            status: "CREATE_IN_PROGRESS".into(),
            reason: String::new(),
        };
        assert_eq!(c.problem(true).unwrap().code, "stack_in_progress");
    }

    #[test]
    fn the_view_offers_the_update_for_this_release() {
        let mut c = checked();
        c.missing = vec!["ecs:ListTasks".into(), "ecs:DescribeTasks".into()];
        let v = c.view(
            false,
            "https://b.s3.amazonaws.com/launch/v1.2.3/coderhelm-log-reader.yaml",
        );
        assert_eq!(v["status"], "update_needed");
        assert_eq!(v["missing_count"], 2);
        assert_eq!(v["missing"][0]["ability"], "ecs");
        assert_eq!(v["update"]["sign_in_account"], "111122223333");
        assert!(v["update"]["url"]
            .as_str()
            .unwrap()
            .contains("region=eu-west-1"));
        assert!(v["update"]["template_url"]
            .as_str()
            .unwrap()
            .ends_with("/coderhelm-log-reader-update.yaml"));
        let ecs = v["abilities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["key"] == "ecs")
            .unwrap();
        assert_eq!(ecs["missing"].as_array().unwrap().len(), 2);
        assert!(v["problem"].is_null());
        // A template URL with no update template next to it: no link.
        assert!(c.view(false, "https://b.s3.amazonaws.com/mine.yaml")["update"].is_null());
        // Round trip through storage.
        let back: PermissionCheck =
            serde_json::from_value(serde_json::to_value(&c).unwrap()).unwrap();
        assert_eq!(back, c);
        assert!(back.is_current());
    }

    #[test]
    fn a_role_that_cannot_be_taken_on_is_an_error() {
        let mut c = PermissionCheck::new(&target(), "t");
        c.error = "CoderHelm couldn't use the role in your AWS account (AccessDenied).".into();
        assert_eq!(c.status(), "error");
        assert_eq!(c.problem(false).unwrap().code, "role");
    }

    #[test]
    fn an_action_without_resource_level_permissions_is_simulated_on_star() {
        // On any other ARN the simulator answers implicitDeny for such an
        // action whatever the policy says: logs:StopQuery read as missing on
        // every install whose role allows it on "*".
        let types: Value = serde_json::from_str(include_str!("iam_resource_types.json")).unwrap();
        let types = types["actions"].as_object().unwrap();
        let t = target();
        for a in log_reader::simulated_actions() {
            let kinds: Vec<&str> = types
                .get(a)
                .unwrap_or_else(|| panic!("{a}: add it to iam_resource_types.json"))
                .as_array()
                .unwrap()
                .iter()
                .map(|k| k.as_str().unwrap())
                .collect();
            let r = simulated_resource(a, &t.role_arn, "eu-west-1", "111122223333");
            if kinds == [""] {
                assert_eq!(r, "*", "{a} has no resource-level permissions");
            }
        }
        assert_eq!(
            simulated_resource("logs:StopQuery", &t.role_arn, "eu-west-1", "111122223333"),
            "*"
        );
    }

    #[test]
    fn the_install_problem_names_the_role_and_never_claims_the_stack_grants_it() {
        let mut c = checked();
        c.install_account = true;
        apply_simulation(&mut c, &[sim("logs:StopQuery", false)]);
        assert_eq!(c.role, "CoderHelmLogReader");
        let p = c.problem(false).unwrap();
        assert_eq!(p.code, "install_update");
        assert!(
            p.message
                .contains("CoderHelmLogReader isn't allowed logs:StopQuery"),
            "{}",
            p.message
        );
        for claim in ["drift", "grants it, yet", "changed in AWS"] {
            assert!(!p.message.contains(claim) && !p.fix.contains(claim));
        }
        assert_eq!(
            c.view(false, "https://b/launch/v1/coderhelm-log-reader.yaml")["role"],
            "CoderHelmLogReader"
        );
    }

    #[test]
    fn each_action_is_simulated_on_a_resource_its_statement_covers() {
        let t = target();
        assert_eq!(
            simulated_resource("logs:StartQuery", &t.role_arn, "eu-west-1", "111122223333"),
            "arn:aws:logs:eu-west-1:111122223333:log-group:coderhelm-permission-check"
        );
        assert!(simulated_resource(
            "airflow:InvokeRestApi",
            &t.role_arn,
            "eu-west-1",
            "111122223333"
        )
        .ends_with("/Viewer"));
        assert_eq!(
            simulated_resource("iam:SimulatePrincipalPolicy", &t.role_arn, "r", "a"),
            t.role_arn
        );
        assert_eq!(
            simulated_resource("ecs:ListTasks", &t.role_arn, "r", "a"),
            "*"
        );
        // The stack read is allowed on CoderHelm's update stacks only.
        assert!(simulated_resource(
            "cloudformation:DescribeStacks",
            &t.role_arn,
            "eu-west-1",
            "111122223333"
        )
        .starts_with(
            "arn:aws:cloudformation:eu-west-1:111122223333:stack/CoderHelmLogReaderUpdate-"
        ));
    }
}
