//! Deploys CoderHelm started, read from what really ran on GitHub.
//!
//! A deploy is a GitHub Actions run of a deploy workflow. CoderHelm started
//! it when its own app is the run's triggering actor: a deploy label it
//! added, a push to its own PR, a merge it made (merge gate, auto-merge), a
//! tag or release it created. A run a person starts or re-runs is theirs and
//! is never counted, even on a commit CoderHelm made.
//!
//! The environment comes from the run, not from any label: the `environment:`
//! of the workflow's jobs that ran, else the workflow's own name when it says
//! it deploys, else the repository's deploy workflows setting.
//!
//! Each deploy is one record per run and environment, keyed by the run's
//! start time, so a period is one range query and writing it twice (webhook
//! and backfill) is the same record.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use serde_json::Value;

pub const PREFIX: &str = "DRUN#";
/// Set on a team once every repository's earlier deploys were read.
pub const BACKFILL_MARKER_SK: &str = "ANALYTICS#deploy-runs-backfilled#v1";
/// Set per repository once its earlier deploys were read, so a backfill cut
/// short continues where it stopped (`{BACKFILL_REPO_PREFIX}{owner/name}`).
pub const BACKFILL_REPO_PREFIX: &str = "ANALYTICS#deploy-runs-backfilled#v1#repo#";
/// Set when the backfill was last asked for, so a page load asks at most hourly.
pub const BACKFILL_QUEUED_SK: &str = "ANALYTICS#deploy-runs-backfill-queued";
/// While the backfill runs: how many repositories it has read of how many
/// (`repos_read`, `repos_total`), and the lease of the one pass reading
/// (`lease`, `lease_until`), so a page load never starts a second chain.
pub const BACKFILL_PROGRESS_SK: &str = "ANALYTICS#deploy-runs-backfill-progress";
/// `INDEX#DEPLOY_STATS` ([`crate::settings_index`]): the teams with a
/// backfill progress item or a deploy health item, so the 15-minute sweep
/// reads those items by key instead of scanning the settings table (a
/// capped scan of it stopped before reaching them). Writers add the team
/// when they write either item; the daily rebuild finds the rest.
pub const INDEX: &str = "DEPLOY_STATS";

/// The team an item stands for in [`INDEX`]: its partition key, when the
/// item is a backfill progress or a deploy health item.
pub fn index_member(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> Option<String> {
    let sk = item.get("sk")?.as_s().ok()?;
    if sk != BACKFILL_PROGRESS_SK && sk != health::SK {
        return None;
    }
    let pk = item.get("pk")?.as_s().ok()?;
    (!pk.is_empty() && !pk.starts_with("INDEX#")).then(|| pk.clone())
}

/// How the index's rebuild finds the items.
pub fn index_spec() -> crate::settings_index::Spec<'static> {
    use aws_sdk_dynamodb::types::AttributeValue;
    crate::settings_index::Spec {
        name: INDEX,
        filter: "sk = :sk OR sk = :h",
        values: vec![
            (":sk", AttributeValue::S(BACKFILL_PROGRESS_SK.to_string())),
            (":h", AttributeValue::S(health::SK.to_string())),
        ],
        member_of: index_member,
    }
}

/// How far back the backfill reads: the longest period the page shows (90
/// days) and the one before it.
pub const BACKFILL_DAYS: i64 = 182;
/// Records outlive the analytics window.
const KEEP_DAYS: i64 = 400;

/// Where a deploy went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Env {
    Preview,
    Staging,
    Production,
    Other,
}

impl Env {
    pub fn as_str(self) -> &'static str {
        match self {
            Env::Preview => "preview",
            Env::Staging => "staging",
            Env::Production => "production",
            Env::Other => "other",
        }
    }
}

fn words(s: &str) -> Vec<String> {
    s.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

/// Which environment a name (an environment, a workflow, a job) names, when
/// it names one. Whole words, so "product-api" is not production.
pub fn env_of(name: &str) -> Option<Env> {
    let w = words(name);
    let has = |list: &[&str]| w.iter().any(|x| list.contains(&x.as_str()));
    let joined = w.join("-");
    if has(&["preprod", "staging", "stage", "stg", "uat"]) || joined.contains("pre-prod") {
        Some(Env::Staging)
    } else if has(&["prod", "production", "prd", "live"]) {
        Some(Env::Production)
    } else if has(&["preview", "previews", "review", "ephemeral", "pr"])
        || w.iter().any(|x| {
            x.strip_prefix("pr")
                .is_some_and(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()))
        })
    {
        Some(Env::Preview)
    } else {
        None
    }
}

/// An environment name's environment, `Other` when it names none of the three.
pub fn env_or_other(name: &str) -> Env {
    env_of(name).unwrap_or(Env::Other)
}

/// Whether a name says it deploys.
pub fn says_deploy(name: &str) -> bool {
    words(name)
        .iter()
        .any(|w| w.starts_with("deploy") || w == "cd")
}

/// How CoderHelm caused a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// A push to its own PR or a label it added (`pull_request` events).
    PullRequest,
    /// A merge it made into the default branch.
    Merge,
    /// A tag it created.
    Tag,
    /// A release it published.
    Release,
    /// A push to another branch, or a run chained from one of its runs.
    Other,
}

impl Cause {
    pub fn as_str(self) -> &'static str {
        match self {
            Cause::PullRequest => "pull_request",
            Cause::Merge => "merge",
            Cause::Tag => "tag",
            Cause::Release => "release",
            Cause::Other => "other",
        }
    }
}

/// The login that started a run: whoever triggered this attempt (a re-run's
/// person), else the actor of the event.
pub fn trigger(run: &Value) -> (&str, &str) {
    let t = &run["triggering_actor"];
    let a = if t["login"].is_string() {
        t
    } else {
        &run["actor"]
    };
    (
        a["login"].as_str().unwrap_or(""),
        a["type"].as_str().unwrap_or(""),
    )
}

/// What a run's event says CoderHelm did. `is_tag`: the pushed ref is a tag.
pub fn cause_of(run: &Value, default_branch: &str, is_tag: bool) -> Cause {
    let branch = run["head_branch"].as_str().unwrap_or("");
    match run["event"].as_str().unwrap_or("") {
        "pull_request" | "pull_request_target" => Cause::PullRequest,
        "push" if is_tag => Cause::Tag,
        "push" if !default_branch.is_empty() && branch == default_branch => Cause::Merge,
        "create" => Cause::Tag,
        "release" => Cause::Release,
        _ => Cause::Other,
    }
}

/// Whether CoderHelm started a run: its app triggered it. A person who
/// triggers or re-runs is never CoderHelm, whatever the commit.
pub fn started_by_coderhelm(run: &Value, bot_login: &str) -> bool {
    let (login, kind) = trigger(run);
    !bot_login.is_empty() && kind != "User" && login.eq_ignore_ascii_case(bot_login)
}

/// Whether an app or bot triggered a run (CoderHelm's own app, a merge
/// queue, any other bot), never a person.
pub fn triggered_by_a_bot(run: &Value) -> bool {
    let (login, kind) = trigger(run);
    kind != "User" && (kind == "Bot" || login.to_ascii_lowercase().ends_with("[bot]"))
}

/// Whether a completed workflow run from a webhook goes to the worker to be
/// read as a deploy CoderHelm may have started. With the app's bot login
/// known: its app triggered the run, or another bot pushed (a merge queue
/// merging a PR CoderHelm merged). Without it (the gateway of a hybrid
/// install has no GitHub App key of its own to ask GitHub with): every run a
/// bot triggered, since the worker knows its bot and decides. A person's run
/// never goes, and neither does a run that deployed nothing.
pub fn worth_reading(run: &Value, bot_login: Option<&str>) -> bool {
    let concluded = matches!(
        run["conclusion"].as_str(),
        Some("success" | "failure" | "timed_out" | "startup_failure" | "action_required")
    );
    if !concluded {
        return false;
    }
    match bot_login.filter(|b| !b.is_empty()) {
        Some(bot) => {
            started_by_coderhelm(run, bot) || (trigger(run).1 == "Bot" && run["event"] == "push")
        }
        None => triggered_by_a_bot(run),
    }
}

/// Whether a run the worker was sent may be CoderHelm's, before anything is
/// asked of GitHub: its app triggered it, or another bot pushed.
pub fn may_be_ours(run: &Value, bot_login: &str) -> bool {
    started_by_coderhelm(run, bot_login) || (trigger(run).1 == "Bot" && run["event"] == "push")
}

/// A run pushed to the default branch by another bot (a merge queue): it is
/// CoderHelm's when CoderHelm merged the PR the commit came from. `pulls` is
/// GitHub's list of PRs for the commit.
pub fn merged_by_coderhelm(pulls: &[Value], bot_login: &str) -> bool {
    !bot_login.is_empty()
        && pulls.iter().any(|p| {
            p["merged_by"]["login"]
                .as_str()
                .is_some_and(|l| l.eq_ignore_ascii_case(bot_login))
        })
}

/// One job of a workflow file: its key, display name, and `environment:` as
/// written (a name, or an expression).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct JobDef {
    pub key: String,
    pub name: String,
    pub environment: String,
}

/// The jobs of a workflow file. `None` when it isn't YAML.
pub fn parse_workflow(yaml: &str) -> Option<Vec<JobDef>> {
    let doc: serde_yaml::Value = serde_yaml::from_str(yaml).ok()?;
    let jobs = doc.get("jobs")?.as_mapping()?;
    Some(
        jobs.iter()
            .filter_map(|(k, v)| {
                let key = k.as_str()?.to_string();
                let name = v
                    .get("name")
                    .and_then(|n| n.as_str())
                    .unwrap_or(&key)
                    .to_string();
                let env = v.get("environment");
                let environment = env
                    .and_then(|e| e.as_str())
                    .or_else(|| env.and_then(|e| e.get("name")).and_then(|n| n.as_str()))
                    .unwrap_or("")
                    .trim()
                    .to_string();
                Some(JobDef {
                    key,
                    name,
                    environment,
                })
            })
            .collect(),
    )
}

/// An `environment:` written as an expression names its choices in quotes
/// (`${{ github.event_name == 'push' && 'production' || 'preview' }}`): the
/// one this run used, by its event.
fn resolve_expression(raw: &str, run: &Value) -> Option<String> {
    if !raw.contains("${{") {
        return Some(raw.to_string());
    }
    let literals: Vec<&str> = raw
        .split('\'')
        .enumerate()
        .filter(|(i, _)| i % 2 == 1)
        .map(|(_, s)| s)
        .filter(|s| env_of(s).is_some())
        .collect();
    let on_pr = matches!(
        run["event"].as_str(),
        Some("pull_request" | "pull_request_target")
    );
    match literals.as_slice() {
        [] => None,
        [one] => Some(one.to_string()),
        many => many
            .iter()
            .find(|s| (env_of(s) == Some(Env::Preview)) == on_pr)
            .map(|s| s.to_string()),
    }
}

/// Whether a job GitHub lists (`ran`) is the workflow's job `def`, by its
/// name (a matrix job is "name (value)").
fn is_job(def: &JobDef, ran: &str) -> bool {
    ran == def.name
        || ran == def.key
        || ran.starts_with(&format!("{} (", def.name))
        || ran.starts_with(&format!("{} / ", def.name))
}

/// The job of a run that is the workflow's job `def`.
fn job_ran<'a>(def: &JobDef, ran: &'a [Value]) -> Option<&'a Value> {
    ran.iter()
        .find(|j| is_job(def, j["name"].as_str().unwrap_or("")))
}

/// Where running a run's failed jobs again could deploy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reach {
    /// Every job that would run is known to stay out of production.
    NotProduction,
    /// This job deploys to production.
    Production(String),
    /// Where this job deploys can't be told.
    Unknown(String),
}

/// Where a name says a deploy goes. A name that holds production beside
/// another environment ("Deploy staging and production") is production.
pub fn strictest_env(name: &str) -> Option<Env> {
    let w = words(name);
    let production = w.iter().enumerate().any(|(i, x)| {
        matches!(x.as_str(), "prod" | "production" | "prd" | "live")
            && !(i > 0 && w[i - 1] == "pre")
    });
    if production {
        Some(Env::Production)
    } else {
        env_of(name)
    }
}

/// The strictest of several places: production, then one that isn't known,
/// then the rest.
fn strictest(envs: impl IntoIterator<Item = Option<Env>>) -> Option<Env> {
    let known = |e: &Option<Env>| matches!(e, Some(Env::Staging | Env::Preview));
    let all: Vec<Option<Env>> = envs.into_iter().collect();
    all.iter()
        .find(|e| **e == Some(Env::Production))
        .or_else(|| all.iter().find(|e| !known(e)))
        .or(all.first())
        .copied()
        .flatten()
}

/// Where an `environment:` goes. In an expression every value it can take
/// must be a quoted word: `a && 'staging' || 'preview'` says where it goes,
/// `inputs.where || 'staging'` and `staging-${{ github.ref }}` don't.
fn written_env(raw: &str) -> Option<Env> {
    if !raw.contains("${{") {
        return strictest_env(raw);
    }
    let inside = raw
        .trim()
        .strip_prefix("${{")
        .and_then(|r| r.strip_suffix("}}"))
        .filter(|r| !r.contains("${{"))?;
    let picks: Vec<&str> = inside.split("||").collect();
    let last = picks.len() - 1;
    strictest(picks.iter().enumerate().map(|(i, pick)| {
        let mut parts = pick.rsplit("&&");
        let value = parts.next().unwrap_or("").trim();
        // With its condition not met, the last pick has no value.
        let settles = i < last || parts.next().is_none();
        let word = value.strip_prefix('\'')?.strip_suffix('\'')?;
        let env = strictest_env(word).filter(|_| !word.contains('\''))?;
        (settles || env == Env::Production).then_some(env)
    }))
}

/// Words beside an environment's name that only say which one it is
/// ("staging-eu", "stg-us-east-1").
const REGIONS: &[&str] = &[
    "env",
    "environment",
    "eu",
    "us",
    "uk",
    "ca",
    "ap",
    "sa",
    "me",
    "af",
    "au",
    "asia",
    "europe",
    "emea",
    "apac",
    "east",
    "west",
    "north",
    "south",
    "central",
    "northeast",
    "northwest",
    "southeast",
    "southwest",
];

/// Whether a name counts a pipeline's stages ("stage-2") and names no place.
fn numbered_stage(name: &str) -> bool {
    words(name)
        .windows(2)
        .any(|w| w[0] == "stage" && w[1].chars().all(|c| c.is_ascii_digit()))
}

/// Where a workflow's name or file name says it goes.
fn workflow_place(name: &str) -> Option<Env> {
    strictest_env(name).filter(|e| *e == Env::Production || !numbered_stage(name))
}

/// Where a job goes by a name of its own that puts it outside production:
/// one that says it deploys there ("deploy-staging"), or that is nothing but
/// the place ("staging-eu"). "promote-staging" may promote what staging
/// holds, so it says nothing.
fn named_place(name: &str) -> Option<Env> {
    if numbered_stage(name) {
        return None;
    }
    let only_the_place = || {
        words(name).iter().all(|w| {
            let bare = w.trim_end_matches(|c: char| c.is_ascii_digit());
            bare.is_empty() || env_of(w).is_some() || w == "pre" || REGIONS.contains(&bare)
        })
    };
    strictest_env(name)
        .filter(|e| matches!(e, Env::Staging | Env::Preview))
        .filter(|_| says_deploy(name) || only_the_place())
}

/// The workflow file in this repository each job runs instead of steps of
/// its own (`uses:`), as its path; empty for one of another repository.
fn called_files(yaml: &str) -> HashMap<String, String> {
    let doc: serde_yaml::Value = serde_yaml::from_str(yaml).unwrap_or_default();
    let jobs = doc.get("jobs").and_then(|j| j.as_mapping());
    jobs.into_iter()
        .flatten()
        .filter_map(|(k, v)| {
            let path = v.get("uses")?.as_str().unwrap_or("").strip_prefix("./");
            Some((k.as_str()?.to_string(), path.unwrap_or("").to_string()))
        })
        .collect()
}

/// The `name:` a workflow file gives itself.
fn workflow_name(yaml: &str) -> Option<String> {
    let doc: serde_yaml::Value = serde_yaml::from_str(yaml).ok()?;
    Some(doc.get("name")?.as_str()?.to_string())
}

/// The workflow files of this repository that a workflow file's jobs run:
/// what [`rerun_reach`] needs beside the file itself, each file's own too.
pub fn calls(yaml: &str) -> Vec<String> {
    let mut out: Vec<String> = called_files(yaml).into_values().collect();
    out.retain(|p| !p.is_empty());
    out.sort();
    out.dedup();
    out
}

/// How deep called workflows are followed; GitHub allows no more.
const CALLS_DEEP: usize = 10;

/// One job that runs steps: a job of the workflow file, or one of a workflow
/// it calls.
#[derive(Debug, Clone, Default)]
struct InnerJob {
    /// Its display name and key, and those of the jobs that call it.
    own: Vec<String>,
    callers: Vec<String>,
    environment: String,
    /// It says it deploys, or its file has no other job and neither has a
    /// file that calls it.
    speaks: bool,
    /// The workflow it stands for can't be read.
    unread: bool,
    /// It is known to release nothing ([`Checked::harmless`]); read only
    /// when a check is asked about.
    checks: bool,
}

/// Words that say something is released, in a name, a command or an action;
/// so does one that starts with `deploy` or `publish`.
const RELEASES: &[&str] = &[
    "promote",
    "redeploy",
    "ship",
    "rollout",
    "rollback",
    "provision",
    "apply",
    "destroy",
];
/// Commands that reach a place outside the run whatever their words say.
#[rustfmt::skip]
const REACHES: &[&str] = &[
    "amplify", "ansible", "argocd", "aws", "az", "cap", "capistrano", "cdk", "copilot", "doctl",
    "eas", "eb", "ecs", "fastlane", "firebase", "fly", "flyctl", "gcloud", "goreleaser", "gsutil",
    "helm", "helmfile", "heroku", "kamal", "kubectl", "netlify", "nomad", "opentofu", "pulumi",
    "push", "railway", "rsync", "sam", "scp", "serverless", "sftp", "skaffold", "skopeo", "sls",
    "ssh", "sst", "surge", "terraform", "terragrunt", "tofu", "twine", "vercel", "wrangler",
];
/// What a job's token may write without being able to release, or to start
/// what does. Any other write grant may.
const HARMLESS_GRANTS: &[&str] = &[
    "checks",
    "discussions",
    "issues",
    "pull-requests",
    "security-events",
    "statuses",
];

fn releases(text: &str) -> bool {
    words(text).iter().any(|w| {
        let starts = ["deploy", "publish"].iter().any(|r| w.starts_with(r));
        starts || RELEASES.contains(&w.as_str())
    })
}

/// Whether a name says its job releases something.
fn says_release(name: &str) -> bool {
    releases(name)
        || words(name)
            .iter()
            .any(|w| matches!(w.as_str(), "cd" | "release" | "releases"))
}

/// Whether a step's commands may release something. An optimized build's
/// `--release` is none.
fn command_releases(run: &str) -> bool {
    let run = run.replace("--release", " ").replace("target/release", " ");
    releases(&run)
        || words(&run)
            .iter()
            .any(|w| w == "release" || REACHES.contains(&w.as_str()))
}

/// The actions of this repository a list of steps uses, as their folders.
fn own_actions(steps: Option<&serde_yaml::Value>) -> Vec<String> {
    let steps = steps.and_then(|s| s.as_sequence());
    steps
        .into_iter()
        .flatten()
        .filter_map(|s| s.get("uses")?.as_str()?.strip_prefix("./"))
        .map(|p| p.trim_end_matches('/').to_string())
        .collect()
}

/// The folders of this repository's own actions a workflow file or an
/// action's file uses: what [`check_reach`] needs beside [`calls`].
pub fn actions(yaml: &str) -> Vec<String> {
    let doc: serde_yaml::Value = serde_yaml::from_str(yaml).unwrap_or_default();
    let jobs = doc.get("jobs").and_then(|j| j.as_mapping());
    let mut out: Vec<String> = jobs
        .into_iter()
        .flatten()
        .flat_map(|(_, j)| own_actions(j.get("steps")))
        .chain(own_actions(doc.get("runs").and_then(|r| r.get("steps"))))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Every text in `v`, keys too.
fn texts(v: &serde_yaml::Value, out: &mut Vec<String>) {
    match v {
        serde_yaml::Value::String(t) => out.push(t.clone()),
        serde_yaml::Value::Sequence(l) => l.iter().for_each(|x| texts(x, out)),
        serde_yaml::Value::Mapping(m) => m.iter().for_each(|(k, x)| {
            texts(k, out);
            texts(x, out);
        }),
        serde_yaml::Value::Tagged(t) => texts(&t.value, out),
        _ => {}
    }
}

/// The expressions (`${{ }}`) in `v`, lowercased, the run's own token
/// always as `github.token`.
fn expressions(v: &serde_yaml::Value) -> Vec<String> {
    let mut all = Vec::new();
    texts(v, &mut all);
    all.iter()
        .flat_map(|t| t.split("${{").skip(1))
        .map(|e| e.split("}}").next().unwrap_or(e).to_ascii_lowercase())
        .map(|e| {
            e.replace("secrets.github_token", "github.token")
                .replace("secrets['github_token']", "github.token")
        })
        .collect()
}

/// Whether `v` reads a secret. The run's own token is none: what it may do
/// is in the permissions.
fn reads_a_secret(v: &serde_yaml::Value) -> bool {
    expressions(v)
        .iter()
        .any(|e| words(e).iter().any(|w| w == "secrets"))
}

/// Whether `v` reads the run's own token, or all of `github` with it.
fn reads_the_token(v: &serde_yaml::Value) -> bool {
    expressions(v).iter().any(|e| {
        let e: String = e.chars().filter(|c| !c.is_whitespace()).collect();
        ["github.token", "github[", "(github)"]
            .iter()
            .any(|t| e.contains(t))
    })
}

/// Whether `v` names production or a release: each text with its key, so
/// `push: true` and `RAILS_ENV: production` say it, and a switch that is off
/// says nothing. Conditions and references to other files aren't read.
fn names_a_release(v: &serde_yaml::Value) -> bool {
    fn says(t: &str) -> bool {
        command_releases(t) || strictest_env(t) == Some(Env::Production)
    }
    match v {
        serde_yaml::Value::String(t) => says(t),
        serde_yaml::Value::Sequence(l) => l.iter().any(names_a_release),
        serde_yaml::Value::Tagged(t) => names_a_release(&t.value),
        serde_yaml::Value::Mapping(m) => m.iter().any(|(k, x)| {
            let key = k.as_str().unwrap_or("");
            if matches!(key, "if" | "id" | "uses" | "needs" | "permissions") {
                return false;
            }
            let off = match x {
                serde_yaml::Value::Null => true,
                serde_yaml::Value::Bool(b) => !b,
                serde_yaml::Value::String(t) => matches!(t.trim(), "" | "false"),
                _ => false,
            };
            !off && (says(key) || names_a_release(x))
        }),
        _ => false,
    }
}

/// Whether a secret it reads is named for a release or for production.
fn names_a_release_secret(v: &serde_yaml::Value) -> bool {
    let text = serde_yaml::to_string(v).unwrap_or_default();
    text.split("secrets.").skip(1).any(|rest| {
        let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'));
        let name = &rest[..end.unwrap_or(rest.len())];
        says_release(name) || strictest_env(name) == Some(Env::Production)
    })
}

/// What a job's token may do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Token {
    /// No `permissions:` says it: the repository's default, which may be
    /// everything.
    #[default]
    Unsaid,
    /// Nothing that releases.
    Harmless,
    /// It can release, or start what does.
    Releases,
}

impl Token {
    fn of(permissions: &serde_yaml::Value) -> Token {
        let harmless = match permissions {
            serde_yaml::Value::Mapping(m) => m.iter().all(|(k, v)| {
                matches!(v.as_str(), Some("read" | "none"))
                    || k.as_str().is_some_and(|k| HARMLESS_GRANTS.contains(&k))
            }),
            v => v.as_str() == Some("read-all"),
        };
        match harmless {
            true => Token::Harmless,
            false => Token::Releases,
        }
    }
}

/// Whether a job runs on a machine of GitHub's own, and on no other. One of
/// the team's may reach anything from where it stands.
fn hosted(job: &serde_yaml::Value) -> bool {
    let label = |l: &str| {
        let mut parts = l.split('-');
        let known = matches!(parts.next(), Some("ubuntu" | "windows" | "macos"));
        let version = parts.next().is_some_and(|v| {
            v == "latest" || (!v.is_empty() && v.chars().all(|c| c.is_ascii_digit() || c == '.'))
        });
        known && version && parts.all(|p| matches!(p, "arm" | "intel" | "large" | "xlarge"))
    };
    // `${{ matrix.os }}`: every value it can take.
    let each = |name: &str| {
        let matrix = job.get("strategy").and_then(|s| s.get("matrix"));
        let list = matrix
            .and_then(|m| m.get(name))
            .and_then(|l| l.as_sequence());
        let more = matrix
            .and_then(|m| m.get("include"))
            .and_then(|l| l.as_sequence());
        let more = more.into_iter().flatten().filter_map(|i| i.get(name));
        let all: Vec<&serde_yaml::Value> = list.into_iter().flatten().chain(more).collect();
        !all.is_empty() && all.iter().all(|v| v.as_str().is_some_and(label))
    };
    let one = |l: &str| match l.strip_prefix("${{").and_then(|e| e.strip_suffix("}}")) {
        Some(e) => e.trim().strip_prefix("matrix.").is_some_and(each),
        None => label(l),
    };
    match job.get("runs-on") {
        Some(serde_yaml::Value::String(l)) => one(l.trim()),
        Some(serde_yaml::Value::Sequence(l)) => {
            l.len() == 1 && l[0].as_str().is_some_and(|l| one(l.trim()))
        }
        _ => false,
    }
}

/// The steps a job runs, those of this repository's own actions with them,
/// and those actions' files. `None` when one can't be read.
fn every_step(
    steps: Option<&serde_yaml::Value>,
    files: &HashMap<String, String>,
    deep: usize,
) -> Option<(Vec<serde_yaml::Value>, Vec<serde_yaml::Value>)> {
    let (mut all, mut docs) = (Vec::new(), Vec::new());
    for s in steps?.as_sequence()? {
        all.push(s.clone());
        let own = s.get("uses").and_then(|u| u.as_str());
        let Some(own) = own.and_then(|u| u.strip_prefix("./")) else {
            continue;
        };
        let file = files
            .get(own.trim_end_matches('/'))
            .filter(|_| deep < CALLS_DEEP)?;
        let doc: serde_yaml::Value = serde_yaml::from_str(file).ok()?;
        let runs = doc.get("runs")?;
        if runs.get("steps").is_some() {
            let (more, deeper) = every_step(runs.get("steps"), files, deep + 1)?;
            all.extend(more);
            docs.extend(deeper);
        }
        docs.push(doc);
    }
    Some((all, docs))
}

/// The action a step uses, without its version: "" for one of this
/// repository, which is read by its own steps, and for a step that uses none.
fn action_of(step: &serde_yaml::Value) -> &str {
    let uses = step.get("uses").and_then(|u| u.as_str()).unwrap_or("");
    match uses.starts_with("./") {
        true => "",
        false => uses.split('@').next().unwrap_or(""),
    }
}

/// Whether an action signs in somewhere, or releases by its own name.
fn action_releases(action: &str) -> bool {
    let signs_in = ["credentials", "login", "auth"];
    says_release(action)
        || words(action).iter().any(|w| {
            signs_in.contains(&w.as_str()) || (w != "push" && REACHES.contains(&w.as_str()))
        })
}

/// What a job has from the jobs that call its workflow.
#[derive(Debug, Clone, Default)]
struct Above {
    token: Token,
    /// They give it secrets.
    secrets: bool,
    /// They name production or a release, in what they hand over.
    named: bool,
}

/// One job of a workflow file, read for a check's re-run.
struct Checked<'a> {
    key: &'a str,
    job: serde_yaml::Value,
    /// What the workflow file sets for every job.
    env: serde_yaml::Value,
    token: Token,
    above: &'a Above,
    files: &'a HashMap<String, String>,
}

impl<'a> Checked<'a> {
    fn of(
        yaml: &str,
        key: &'a str,
        above: &'a Above,
        files: &'a HashMap<String, String>,
    ) -> Option<Checked<'a>> {
        let doc: serde_yaml::Value = serde_yaml::from_str(yaml).ok()?;
        let job = doc.get("jobs")?.get(key)?.clone();
        let said = job.get("permissions").or_else(|| doc.get("permissions"));
        Some(Checked {
            key,
            token: said.map_or(above.token, Token::of),
            env: doc.get("env").cloned().unwrap_or_default(),
            job,
            above,
            files,
        })
    }

    /// What the jobs of a workflow it calls have from it.
    fn below(&self) -> Above {
        let handed = self.job.get("with");
        Above {
            token: self.token,
            secrets: self.above.secrets || self.job.get("secrets").is_some(),
            named: self.above.named
                || self.job.get("secrets").is_some_and(names_a_release)
                || handed.is_some_and(names_a_release),
        }
    }

    /// Whether it is known to release nothing. A job that didn't run before
    /// (`failed` is false) must have no power to. The failed ones start with
    /// every push to the pull request anyway, so for them it is enough that
    /// nothing in them names production or a release.
    fn harmless(&self, failed: bool) -> bool {
        let Some((steps, docs)) = every_step(self.job.get("steps"), self.files, 0) else {
            return false;
        };
        self.without_power(&steps, &docs) || (failed && self.names_nothing(&steps, &docs))
    }

    /// No secret, no place, no grant that releases, and a machine of
    /// GitHub's. Where no `permissions:` says what its token may do, nothing
    /// in it gets that token but GitHub's own actions, and no command of it
    /// releases: a checkout leaves the token where git finds it.
    fn without_power(&self, steps: &[serde_yaml::Value], docs: &[serde_yaml::Value]) -> bool {
        let all = || [&self.job, &self.env].into_iter().chain(docs);
        let token = match self.token {
            Token::Releases => false,
            Token::Harmless => true,
            Token::Unsaid => {
                let given = |s: &serde_yaml::Value| {
                    let action = action_of(s);
                    !action.is_empty()
                        && (!action.starts_with("actions/")
                            || action == "actions/github-script"
                            || says_release(action))
                };
                let runs = |s: &serde_yaml::Value| {
                    let run = s.get("run").and_then(|r| r.as_str());
                    run.is_some_and(command_releases)
                };
                !all().any(reads_the_token) && !steps.iter().any(|s| given(s) || runs(s))
            }
        };
        token
            && hosted(&self.job)
            && self.job.get("environment").is_none()
            && !self.above.secrets
            && !all().any(reads_a_secret)
    }

    /// Nothing in it names production or a release, it has no grant that
    /// releases, and no action nobody here knows gets a secret.
    fn names_nothing(&self, steps: &[serde_yaml::Value], docs: &[serde_yaml::Value]) -> bool {
        let name = self.job.get("name").and_then(|n| n.as_str()).unwrap_or("");
        let secret = reads_a_secret(&self.env)
            || self.job.get("env").is_some_and(reads_a_secret)
            || self.above.secrets;
        // An action that is a program of its own is not read.
        let program = |d: &serde_yaml::Value| d.get("runs").and_then(|r| r.get("steps")).is_none();
        let unknown = |s: &serde_yaml::Value| {
            let action = action_of(s);
            let known = ["", "actions", "github"].contains(&action.split('/').next().unwrap_or(""));
            let own = s.get("uses").is_some() && action.is_empty() && docs.iter().any(program);
            (!known || own) && (secret || reads_a_secret(s))
        };
        let own = |s: &serde_yaml::Value| {
            let uses = s.get("uses").and_then(|u| u.as_str()).unwrap_or("");
            uses.starts_with("./") && says_release(uses)
        };
        self.token != Token::Releases
            && !self.above.named
            && !says_release(name)
            && !says_release(self.key)
            && ![&self.job, &self.env]
                .into_iter()
                .any(|v| names_a_release(v) || names_a_release_secret(v))
            && !docs
                .iter()
                .any(|d| names_a_release_secret(d) || d.get("runs").is_some_and(names_a_release))
            && !steps
                .iter()
                .any(|s| own(s) || action_releases(action_of(s)) || unknown(s))
    }
}

/// Whether GitHub's name for a job is `def`'s own with its expressions
/// filled in (`Test ${{ matrix.os }}`).
fn filled_in(def: &JobDef, ran: &str) -> bool {
    if !def.name.contains("${{") {
        return false;
    }
    let mut parts = def.name.split("${{");
    let mut re = format!("^{}", regex::escape(parts.next().unwrap_or("")));
    for p in parts {
        let after = p.split_once("}}").map_or("", |(_, a)| a);
        re.push_str(&format!(".*{}", regex::escape(after)));
    }
    re.push_str(r"( / .*| \(.*)?$");
    regex::Regex::new(&re).is_ok_and(|re| re.is_match(ran))
}

/// What is asked of a workflow file's jobs.
struct Asked<'a> {
    yaml: &'a str,
    /// For a check, each job's steps are read too ([`Checked`]).
    check: bool,
    /// The jobs of the file that failed, as GitHub names them.
    failed: Vec<String>,
    above: Above,
}

/// The jobs that run when `def`, a job of `of.yaml`, does.
fn steps_of(
    of: &Asked<'_>,
    def: &JobDef,
    only: bool,
    called: &HashMap<String, String>,
    files: &HashMap<String, String>,
    callers: &[String],
) -> Vec<InnerJob> {
    let own = vec![def.name.clone(), def.key.clone()];
    let failed: Vec<&String> = of
        .failed
        .iter()
        .filter(|n| is_job(def, n) || (of.check && filled_in(def, n)))
        .collect();
    let read = match of.check {
        true => Checked::of(of.yaml, &def.key, &of.above, files),
        false => None,
    };
    let step = InnerJob {
        speaks: only || own.iter().any(|n| says_deploy(n)),
        checks: read
            .as_ref()
            .is_some_and(|r| r.harmless(!failed.is_empty())),
        own,
        callers: callers.to_vec(),
        environment: def.environment.clone(),
        unread: false,
    };
    let Some(path) = called.get(&def.key) else {
        return vec![step];
    };
    // A called file that names production goes there, whatever its jobs say.
    let title = files.get(path).and_then(|y| workflow_name(y));
    let says = [Some(path.clone()), title];
    let live = |n: &String| strictest_env(n) == Some(Env::Production);
    if says.iter().flatten().any(live) {
        return vec![InnerJob {
            callers: says.into_iter().flatten().collect(),
            ..step
        }];
    }
    let inner = files
        .get(path)
        .filter(|_| callers.len() < 2 * CALLS_DEEP)
        .and_then(|y| Some((y, parse_workflow(y).filter(|j| !j.is_empty())?)));
    let Some((yaml, jobs)) = inner else {
        return vec![InnerJob {
            unread: true,
            ..step
        }];
    };
    let callers = [callers, &step.own].concat();
    let deeper = called_files(yaml);
    let alone = jobs.len() == 1 && step.speaks;
    let of = Asked {
        yaml,
        check: of.check,
        // GitHub names a called job after the one that calls it.
        failed: failed
            .iter()
            .filter_map(|n| Some(n.split_once(" / ")?.1.to_string()))
            .collect(),
        above: read.map(|r| r.below()).unwrap_or_default(),
    };
    jobs.iter()
        .flat_map(|d| steps_of(&of, d, alone, &deeper, files, &callers))
        .collect()
}

/// Where the workflow a job is in says it goes.
#[derive(Clone, Copy)]
struct Place {
    env: Option<Env>,
    /// A person's setting says it, which holds for every job.
    set: bool,
}

/// Where one job goes.
#[derive(Clone, Copy, Default)]
struct Goes {
    /// `None` when that isn't known: a job that says nothing of it may
    /// release, promote or publish.
    env: Option<Env>,
    /// Only the name of its workflow, or of the job that calls it, says so.
    by_name: bool,
    /// It has a place that can't be read.
    hidden: bool,
}

fn step_env(step: &InnerJob, place: Place) -> Goes {
    let to = |env| Goes {
        env,
        ..Goes::default()
    };
    let hidden = Goes {
        hidden: true,
        ..Goes::default()
    };
    if step.unread {
        return hidden;
    }
    let mut names = step.own.iter().chain(&step.callers);
    if names.any(|n| strictest_env(n) == Some(Env::Production)) {
        return to(Some(Env::Production));
    }
    if !step.environment.is_empty() {
        return written_env(&step.environment).map_or(hidden, |e| to(Some(e)));
    }
    if place.env == Some(Env::Production) {
        return to(place.env);
    }
    if step.checks {
        return to(Some(Env::Preview));
    }
    // A name filled in when it runs can name any place.
    if step
        .own
        .iter()
        .chain(&step.callers)
        .any(|n| n.contains("${{"))
    {
        return to(place.env.filter(|_| place.set));
    }
    if let Some(e) = step.own.iter().find_map(|n| named_place(n)) {
        return to(Some(e));
    }
    if place.set {
        return to(place.env);
    }
    let caller = step.callers.iter().rev().find_map(|n| named_place(n));
    match caller.or(place.env).filter(|_| step.speaks) {
        Some(e) => Goes {
            by_name: true,
            ..to(Some(e))
        },
        None => to(None),
    }
}

/// Each job of a workflow file with the jobs it waits on.
fn waits_on(yaml: &str) -> HashMap<String, Vec<String>> {
    let doc: serde_yaml::Value = serde_yaml::from_str(yaml).unwrap_or_default();
    let jobs = doc.get("jobs").and_then(|j| j.as_mapping());
    jobs.into_iter()
        .flatten()
        .filter_map(|(k, v)| {
            let needs = match v.get("needs") {
                Some(serde_yaml::Value::Sequence(l)) => l
                    .iter()
                    .filter_map(|n| n.as_str().map(str::to_string))
                    .collect(),
                Some(n) => n.as_str().map(str::to_string).into_iter().collect(),
                None => Vec::new(),
            };
            Some((k.as_str()?.to_string(), needs))
        })
        .collect()
}

/// Where a run's failed jobs, run again, could deploy, and where the failed
/// ones themselves do (`None`: at least one of them isn't known). GitHub
/// runs the jobs that wait on a failed one too, also those that ran the
/// first time, so a staging job run again can go on to production: every
/// job of the workflow file (`yaml`) that would run is looked at, and one
/// that doesn't say where it goes is not known to be harmless.
///
/// A job that calls another workflow goes wherever that one's jobs go
/// (`files`: the called files by path; one that isn't there can't be read),
/// and a production in any name GitHub lists for it counts, whatever its own
/// name says. The workflow's name or file name speaks for a job that doesn't
/// say where it goes only when that job says it deploys or is the file's
/// only one, every other job that would run says where it goes, and no job
/// of the file names production or hides its place; a name that says
/// production always counts.
///
/// `ran`: GitHub's jobs of the run; empty for a workflow that would start
/// from the beginning. `setting`: the repository's deploy workflows.
pub fn rerun_reach(
    run: &Value,
    yaml: &str,
    ran: &[Value],
    files: &HashMap<String, String>,
    setting: &HashMap<String, String>,
) -> (Option<Env>, Reach) {
    reach_of(run, yaml, ran, files, setting, false)
}

/// [`rerun_reach`] for a check of an open pull request. A job that says
/// nothing of where it goes is most often a test there, so it is read: one
/// that is known to release nothing ([`Checked::harmless`]) stays out of
/// production. That asks more of the jobs that wait on a failed one, and of
/// a workflow that starts after (`ran` empty), than of the failed ones,
/// which every push to the pull request starts. Everything else is read the
/// same way, and what isn't known to be harmless is not. `files` holds this
/// repository's own actions too, by folder ([`actions`]).
pub fn check_reach(
    run: &Value,
    yaml: &str,
    ran: &[Value],
    files: &HashMap<String, String>,
    setting: &HashMap<String, String>,
) -> (Option<Env>, Reach) {
    reach_of(run, yaml, ran, files, setting, true)
}

fn reach_of(
    run: &Value,
    yaml: &str,
    ran: &[Value],
    files: &HashMap<String, String>,
    setting: &HashMap<String, String>,
    check: bool,
) -> (Option<Env>, Reach) {
    let is_job = |def: &JobDef, ran: &str| is_job(def, ran) || (check && filled_in(def, ran));
    let unknown = |what: &str| (None, Reach::Unknown(what.to_string()));
    let Some(jobs) = parse_workflow(yaml).filter(|j| !j.is_empty()) else {
        return unknown("its workflow file");
    };
    let path = run["path"].as_str().unwrap_or("");
    let file = path.split('@').next().unwrap_or("");
    let file = file.rsplit('/').next().unwrap_or("").to_ascii_lowercase();
    let set = setting.get(&file).filter(|e| !e.is_empty());
    let place = Place {
        env: match set {
            Some(e) => strictest_env(e),
            None => {
                let said = [run["name"].as_str().unwrap_or(""), &file].map(workflow_place);
                let production = said.contains(&Some(Env::Production));
                production
                    .then_some(Env::Production)
                    .or(said.into_iter().flatten().next())
            }
        },
        set: set.is_some(),
    };
    let name = |j: &Value| j["name"].as_str().unwrap_or("").to_string();
    let ended = |j: &Value| j["conclusion"].as_str().unwrap_or("").to_string();
    // A job of the run the file doesn't show: nothing is known of it.
    if let Some(j) = ran
        .iter()
        .find(|j| ended(j) != "success" && !jobs.iter().any(|d| is_job(d, &name(j))))
    {
        return unknown(&name(j));
    }
    let conclusions = |def: &JobDef| -> Vec<String> {
        let of_def = ran.iter().filter(|j| is_job(def, &name(j)));
        of_def.map(ended).collect()
    };
    let mut again: Vec<&str> = jobs
        .iter()
        .filter(|d| {
            let c = conclusions(d);
            c.is_empty() || c.iter().any(|c| c != "success")
        })
        .map(|d| d.key.as_str())
        .collect();
    let waits = waits_on(yaml);
    let mut more = true;
    while more {
        more = false;
        for def in &jobs {
            let waits_on_one = waits
                .get(&def.key)
                .is_some_and(|n| n.iter().any(|n| again.contains(&n.as_str())));
            if waits_on_one && !again.contains(&def.key.as_str()) {
                again.push(&def.key);
                more = true;
            }
        }
    }
    let failed_first = |def: &JobDef| {
        let c = conclusions(def);
        c.iter().any(|c| outcome(c) == Some("failed"))
    };
    // Each job of the file with where the ones it stands for go.
    let called = called_files(yaml);
    let of = Asked {
        yaml,
        check,
        failed: ran
            .iter()
            .filter(|j| outcome(&ended(j)) == Some("failed"))
            .map(name)
            .collect(),
        above: Above::default(),
    };
    let goes: Vec<(&JobDef, Vec<Goes>)> = jobs
        .iter()
        .map(|def| {
            let listed = |j: &Value| {
                is_job(def, &name(j)) && strictest_env(&name(j)) == Some(Env::Production)
            };
            if ran.iter().any(listed) {
                let env = Some(Env::Production);
                let there = Goes {
                    env,
                    ..Goes::default()
                };
                return (def, vec![there]);
            }
            let steps = steps_of(&of, def, jobs.len() == 1, &called, files, &[]);
            (def, steps.iter().map(|s| step_env(s, place)).collect())
        })
        .collect();
    let runs_again = |def: &JobDef| again.contains(&def.key.as_str());
    // The workflow's name may leave a job out: it speaks for none while one
    // that would run doesn't say where it goes, or any of the file names
    // production or hides its place.
    let silent = goes.iter().any(|(def, steps)| {
        steps.iter().any(|g| {
            g.hidden || g.env == Some(Env::Production) || (g.env.is_none() && runs_again(def))
        })
    });
    let mut own: Vec<Option<Env>> = Vec::new();
    let mut all: Vec<Option<Env>> = Vec::new();
    let mut production = None;
    // The job that isn't known, before one the name can't speak for then.
    let (mut hidden, mut unsaid) = (None, None);
    for (def, steps) in goes.iter().filter(|(d, _)| runs_again(d)) {
        let env = strictest(
            steps
                .iter()
                .map(|g| g.env.filter(|_| !(g.by_name && silent))),
        );
        all.push(env);
        if failed_first(def) {
            own.push(env);
        }
        match env {
            Some(Env::Staging | Env::Preview) => {}
            Some(Env::Production) => production = production.or(Some(&def.name)),
            Some(Env::Other) | None if steps.iter().any(|g| g.env.is_none()) => {
                hidden = hidden.or(Some(&def.name))
            }
            Some(Env::Other) | None => unsaid = unsaid.or(Some(&def.name)),
        }
    }
    let reach = match (production, hidden.or(unsaid)) {
        (Some(job), _) => Reach::Production(job.clone()),
        (None, Some(job)) => Reach::Unknown(job.clone()),
        (None, None) => Reach::NotProduction,
    };
    // Which job failed isn't known: any of them may have.
    let own = if own.is_empty() { all } else { own };
    (strictest(own), reach)
}

/// Whether a workflow file starts when another finishes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Starts {
    No,
    /// It does; its own name (empty when it has none).
    Yes(String),
    /// The file can't be read, so it may.
    Unread,
}

/// Whether a workflow file starts when workflow `name` finishes
/// (`on: workflow_run`).
pub fn started_by(yaml: &str, name: &str) -> Starts {
    let Ok(doc) = serde_yaml::from_str::<serde_yaml::Value>(yaml) else {
        return Starts::Unread;
    };
    let Some(on) = doc
        .get("on")
        .or_else(|| doc.get(serde_yaml::Value::Bool(true)))
    else {
        return Starts::Unread;
    };
    let on_run = match on {
        serde_yaml::Value::Mapping(_) => match on.get("workflow_run") {
            Some(w) => w,
            None => return Starts::No,
        },
        _ => return Starts::No,
    };
    let names: Option<Vec<&str>> = match on_run.get("workflows") {
        Some(serde_yaml::Value::Sequence(l)) => l.iter().map(|n| n.as_str()).collect(),
        Some(v) => v.as_str().map(|n| vec![n]),
        None => None,
    };
    let Some(names) = names else {
        return Starts::Unread;
    };
    // A pattern may name it too.
    if names.iter().any(|n| *n == name || n.contains('*')) {
        let own = doc.get("name").and_then(|n| n.as_str());
        Starts::Yes(own.unwrap_or("").to_string())
    } else {
        Starts::No
    }
}

fn outcome(conclusion: &str) -> Option<&'static str> {
    match conclusion {
        "success" => Some("succeeded"),
        "failure" | "timed_out" | "startup_failure" | "action_required" => Some("failed"),
        _ => None,
    }
}

/// One deploy a run made: the environment as named, where it went, and
/// whether it worked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub name: String,
    pub env: Env,
    pub outcome: &'static str,
}

/// The repository's deploy workflows setting: `file.yml=environment`, comma
/// separated; a file without `=` is a deploy whose environment comes from the
/// run. Keys are file names without folders, lowercased.
pub fn parse_deploy_workflows(setting: &str) -> HashMap<String, String> {
    setting
        .split(',')
        .filter_map(|p| {
            let (file, env) = p.split_once('=').unwrap_or((p, ""));
            let file = file.trim().rsplit('/').next()?.trim().to_ascii_lowercase();
            (!file.is_empty()).then(|| (file, env.trim().to_string()))
        })
        .collect()
}

/// What one completed run deployed, if it is a deploy. `jobs`: the workflow
/// file's jobs (None when it couldn't be read). `ran`: GitHub's jobs of this
/// run (None when not read: every job counts as run). `setting`: the
/// repository's deploy workflows.
pub fn run_targets(
    run: &Value,
    jobs: Option<&[JobDef]>,
    ran: Option<&[Value]>,
    setting: &HashMap<String, String>,
) -> Vec<Target> {
    let run_outcome = outcome(run["conclusion"].as_str().unwrap_or(""));
    let workflow = run["name"].as_str().unwrap_or("");
    let path = run["path"].as_str().unwrap_or("");
    let file = path.rsplit('/').next().unwrap_or("").to_ascii_lowercase();
    let mut out: Vec<Target> = Vec::new();
    fn push(out: &mut Vec<Target>, name: String, env: Env, outcome: &'static str) {
        if !out.iter().any(|t| t.name.eq_ignore_ascii_case(&name)) {
            out.push(Target { name, env, outcome });
        }
    }
    let set = setting.get(&file);
    if let Some(env) = set.filter(|e| !e.is_empty()) {
        if let Some(o) = run_outcome {
            push(&mut out, env.clone(), env_or_other(env), o);
        }
        return out;
    }
    let named_deploy = set.is_some() || says_deploy(workflow) || says_deploy(&file);
    // Jobs that declare an environment and ran.
    let mut declared = false;
    for def in jobs.unwrap_or(&[]) {
        if def.environment.is_empty() {
            continue;
        }
        let Some(name) = resolve_expression(&def.environment, run) else {
            continue;
        };
        // An environment used for secrets by a test job isn't a deploy.
        if env_of(&name).is_none() && !(named_deploy || says_deploy(&def.name)) {
            continue;
        }
        declared = true;
        let job = ran.and_then(|r| job_ran(def, r));
        if ran.is_some() && job.is_none() {
            continue;
        }
        let job_outcome = match job {
            Some(j) => outcome(j["conclusion"].as_str().unwrap_or("")),
            None => run_outcome,
        };
        let Some(o) = job_outcome else { continue };
        push(&mut out, name.clone(), env_or_other(&name), o);
    }
    // Deploy jobs that declare where they go decide: none ran, none deployed.
    if declared {
        return out;
    }
    // No environment: the workflow or a job that ran says it deploys.
    let ran_names: Vec<&str> = ran
        .unwrap_or(&[])
        .iter()
        .filter(|j| outcome(j["conclusion"].as_str().unwrap_or("")).is_some())
        .filter_map(|j| j["name"].as_str())
        .collect();
    let deploy_job = ran_names.iter().find(|n| says_deploy(n));
    if !named_deploy && deploy_job.is_none() {
        return out;
    }
    let Some(o) = run_outcome else { return out };
    let env = [workflow, file.as_str()]
        .into_iter()
        .chain(deploy_job.copied())
        .find_map(env_of)
        .unwrap_or(Env::Other);
    push(&mut out, env.as_str().to_string(), env, o);
    out
}

/// Whether a deployment status links to workflow run `run_id` (an Actions
/// job that names an `environment:` records its run in `log_url` or
/// `target_url`).
fn status_links_run(status: &Value, run_id: u64) -> bool {
    let needle = format!("/actions/runs/{run_id}");
    ["log_url", "target_url"].iter().any(|k| {
        status[*k].as_str().is_some_and(|u| {
            u.match_indices(&needle).any(|(i, m)| {
                u[i + m.len()..]
                    .chars()
                    .next()
                    .is_none_or(|c| !c.is_ascii_digit())
            })
        })
    })
}

/// A deployment status's state as a deploy outcome. `inactive` is a deploy
/// that succeeded and was later replaced; still running is no outcome yet.
fn deployment_outcome(state: &str) -> Option<&'static str> {
    match state {
        "success" | "inactive" => Some("succeeded"),
        "failure" | "error" => Some("failed"),
        _ => None,
    }
}

/// What workflow run `run_id` deployed, read from GitHub's deployments of
/// its commit (each with its statuses, newest first): every deployment one
/// of whose statuses links to the run went to that deployment's
/// environment, with the newest status's outcome. This is GitHub's own
/// record, so it names environments a workflow picks at run time and deploys
/// made by reusable workflows, which the workflow file can't show. Empty
/// when no deployment links to the run: the caller reads the workflow.
pub fn deployment_targets(run_id: u64, deployments: &[(Value, Vec<Value>)]) -> Vec<Target> {
    let mut out: Vec<Target> = Vec::new();
    for (d, statuses) in deployments {
        if run_id == 0 || !statuses.iter().any(|s| status_links_run(s, run_id)) {
            continue;
        }
        let name = d["environment"].as_str().unwrap_or("").trim();
        if name.is_empty() {
            continue;
        }
        let newest = statuses.first().and_then(|s| s["state"].as_str());
        let Some(o) = newest.and_then(deployment_outcome) else {
            continue;
        };
        match out.iter_mut().find(|t| t.name.eq_ignore_ascii_case(name)) {
            // Two deployments to one environment: a failure in either is
            // the run's outcome there.
            Some(t) if o == "failed" => t.outcome = o,
            Some(_) => {}
            None => out.push(Target {
                name: name.to_string(),
                env: env_or_other(name),
                outcome: o,
            }),
        }
    }
    out
}

/// Whether the workflow file alone settles a run's deploy targets, so
/// [`run_targets`] gives the same answer whatever jobs ran and reading them
/// would cost a request for nothing: the repository's setting names the
/// environment, or no job declares an environment and the workflow is a
/// named deploy whose name or file says where it goes.
pub fn jobs_settle(
    run: &Value,
    jobs: Option<&[JobDef]>,
    setting: &HashMap<String, String>,
) -> bool {
    let workflow = run["name"].as_str().unwrap_or("");
    let path = run["path"].as_str().unwrap_or("");
    let file = path.rsplit('/').next().unwrap_or("").to_ascii_lowercase();
    let set = setting.get(&file);
    if set.is_some_and(|e| !e.is_empty()) {
        return true;
    }
    // No jobs read (the file is gone): no job declares an environment.
    let named_deploy = set.is_some() || says_deploy(workflow) || says_deploy(&file);
    named_deploy
        && jobs.unwrap_or(&[]).iter().all(|j| j.environment.is_empty())
        && (env_of(workflow).is_some() || env_of(&file).is_some())
}

/// Whether a pushed ref is certainly a branch, from the run alone: GitHub
/// lists the pull requests of a branch push, and a tag has none.
pub fn pushed_a_branch(run: &Value) -> bool {
    run["pull_requests"]
        .as_array()
        .is_some_and(|a| !a.is_empty())
}

pub fn stat_sk(created_at: &str, repo: &str, run_id: u64, env_name: &str) -> String {
    format!(
        "{PREFIX}{created_at}#{}#{run_id}#{}",
        repo.to_ascii_lowercase(),
        env_name.to_ascii_lowercase()
    )
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The record of one deploy. Written again (webhook, then backfill) it is
/// the same item.
pub fn stat_item(
    team_id: &str,
    repo: &str,
    run: &Value,
    cause: Cause,
    target: &Target,
) -> HashMap<String, AttributeValue> {
    let created_at = run["created_at"].as_str().unwrap_or("").to_string();
    let run_id = run["id"].as_u64().unwrap_or(0);
    let ttl = chrono::DateTime::parse_from_rfc3339(&created_at)
        .map(|d| d.timestamp())
        .unwrap_or_else(|_| chrono::Utc::now().timestamp())
        + KEEP_DAYS * 86_400;
    HashMap::from([
        ("pk".to_string(), s(team_id)),
        (
            "sk".to_string(),
            s(&stat_sk(&created_at, repo, run_id, &target.name)),
        ),
        ("record_type".to_string(), s("deploy_run")),
        ("created_at".to_string(), s(&created_at)),
        ("repo".to_string(), s(repo)),
        ("run_id".to_string(), AttributeValue::N(run_id.to_string())),
        (
            "workflow".to_string(),
            s(run["name"].as_str().unwrap_or("")),
        ),
        ("event".to_string(), s(run["event"].as_str().unwrap_or(""))),
        (
            "head_sha".to_string(),
            s(run["head_sha"].as_str().unwrap_or("")),
        ),
        ("cause".to_string(), s(cause.as_str())),
        ("environment".to_string(), s(target.env.as_str())),
        ("environment_name".to_string(), s(&target.name)),
        ("outcome".to_string(), s(target.outcome)),
        ("ttl".to_string(), AttributeValue::N(ttl.to_string())),
    ])
}

/// How a deploy record's environment was known (`source` on the record).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Known {
    /// GitHub's deployments named it.
    Deployments,
    /// The workflow (its jobs' environments, names, the setting) said, and
    /// the repository's deployments were read and named none for the run.
    Workflow,
    /// The workflow said, because CoderHelm can't read deployments here.
    WorkflowNoAccess,
}

impl Known {
    pub fn as_str(self) -> &'static str {
        match self {
            Known::Deployments => "deployments",
            Known::Workflow => "workflow",
            Known::WorkflowNoAccess => "workflow_no_deployments_access",
        }
    }
}

/// [`stat_item`] with how its environment was known.
pub fn stat_item_from(
    team_id: &str,
    repo: &str,
    run: &Value,
    cause: Cause,
    target: &Target,
    known: Known,
) -> HashMap<String, AttributeValue> {
    let mut item = stat_item(team_id, repo, run, cause, target);
    item.insert("source".to_string(), s(known.as_str()));
    item
}

/// Whether deploys are still being recorded, and the holes in the record.
///
/// A team that records deploys most days and then records none for
/// [`STALL_HOURS`](health::STALL_HOURS) while runs its bots triggered keep
/// arriving is `stalled`: the Learning health page turns red, the worker's
/// log carries `deploy_records_stalled` (an alarm), and the hole is read back
/// from GitHub's run history. A hole is any stretch of
/// [`STALL_HOURS`](health::STALL_HOURS) with no record after a busy stretch,
/// whatever stopped the recording; it is read once, from each repository's
/// newest record before it, and reading it again writes the same records.
pub mod health {
    use std::collections::{BTreeMap, BTreeSet};

    use chrono::{DateTime, Duration, Utc};

    use crate::rewards::health::{Loop, State};

    /// One item per team. The gateway counts the completed runs bots
    /// triggered (`bot_runs`, `bot_run_seen_at`); the worker's check writes
    /// its reading (`state`, `newest_at`, `checked_at`, ...).
    pub const SK: &str = "ANALYTICS#deploy-runs-health";
    /// Hours with no record before a busy team is stalled.
    pub const STALL_HOURS: i64 = 48;
    /// The days before a hole that say whether the team was busy.
    pub const BUSY_DAYS_BEFORE: i64 = 14;
    /// Days with a deploy, of [`BUSY_DAYS_BEFORE`], for "most days".
    pub const BUSY_MIN_DAYS: usize = 8;
    /// Runs bots triggered since the newest record before a quiet stretch
    /// counts as stalled: work went on, deploys stopped being recorded.
    pub const STALL_MIN_BOT_RUNS: u64 = 10;
    /// How far back holes are looked for.
    pub const LOOKBACK_DAYS: i64 = 45;
    /// How often the worker checks a team.
    pub const CHECK_EVERY_SECS: i64 = 3600;

    /// When a deploy record's run started and its repository (lowercase),
    /// from its key (`DRUN#{created_at}#{repo}#{run_id}#{env}`).
    pub fn of_sk(sk: &str) -> Option<(DateTime<Utc>, String)> {
        let rest = sk.strip_prefix(super::PREFIX)?;
        let mut parts = rest.splitn(3, '#');
        let at = DateTime::parse_from_rfc3339(parts.next()?).ok()?;
        let repo = parts.next()?.to_string();
        (!repo.is_empty()).then(|| (at.with_timezone(&Utc), repo))
    }

    /// Days with a deploy in the [`BUSY_DAYS_BEFORE`] days up to `at`.
    pub fn busy_days(times: &[DateTime<Utc>], at: DateTime<Utc>) -> usize {
        let from = at - Duration::days(BUSY_DAYS_BEFORE);
        times
            .iter()
            .filter(|t| **t > from && **t <= at)
            .map(|t| t.date_naive())
            .collect::<BTreeSet<_>>()
            .len()
    }

    /// What the check reads for a team.
    #[derive(Debug, Clone, PartialEq)]
    pub enum Reading {
        /// No deploy recorded in the window.
        Idle,
        /// Deploys are being recorded (or the team is quiet, its bots too).
        Recording { newest: DateTime<Utc> },
        /// A team that records deploys most days recorded none since
        /// `since`, for [`STALL_HOURS`] or more, while its bots kept working.
        Stalled {
            since: DateTime<Utc>,
            busy_days: usize,
            bot_runs: u64,
        },
    }

    impl Reading {
        pub fn as_str(&self) -> &'static str {
            match self {
                Reading::Idle => "idle",
                Reading::Recording { .. } => "recording",
                Reading::Stalled { .. } => "stalled",
            }
        }
    }

    /// `times`: the records' start times, oldest first. `bot_runs`: runs
    /// bots triggered since the newest record.
    pub fn read(times: &[DateTime<Utc>], bot_runs: u64, now: DateTime<Utc>) -> Reading {
        let Some(newest) = times.last().copied() else {
            return Reading::Idle;
        };
        let busy = busy_days(times, newest);
        if now - newest >= Duration::hours(STALL_HOURS)
            && busy >= BUSY_MIN_DAYS
            && bot_runs >= STALL_MIN_BOT_RUNS
        {
            Reading::Stalled {
                since: newest,
                busy_days: busy,
                bot_runs,
            }
        } else {
            Reading::Recording { newest }
        }
    }

    /// The first hole to read back: a record after which none came for
    /// [`STALL_HOURS`] (to the next record, or to now), though the team
    /// recorded deploys most days before it. Holes from `filled_from` or
    /// earlier were read already and are left. `times` oldest first.
    pub fn first_gap(
        times: &[DateTime<Utc>],
        now: DateTime<Utc>,
        filled_from: Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        let stall = Duration::hours(STALL_HOURS);
        let oldest = now - Duration::days(LOOKBACK_DAYS);
        times.iter().enumerate().find_map(|(i, t)| {
            if *t < oldest || filled_from.is_some_and(|f| *t <= f) {
                return None;
            }
            let next = times.get(i + 1).copied().unwrap_or(now);
            (next - *t >= stall && busy_days(&times[..=i], *t) >= BUSY_MIN_DAYS).then_some(*t)
        })
    }

    /// Where each repository's read of a hole from `gap_from` starts: its
    /// newest record at or before the hole, else the hole itself, and never
    /// before `floor` (the backfill's window). Keyed by lowercase name.
    pub fn repo_starts(
        records: &[(DateTime<Utc>, String)],
        repos: &[String],
        gap_from: DateTime<Utc>,
        floor: DateTime<Utc>,
    ) -> BTreeMap<String, DateTime<Utc>> {
        let mut newest: BTreeMap<String, DateTime<Utc>> = BTreeMap::new();
        for (at, repo) in records.iter().filter(|(at, _)| *at <= gap_from) {
            let e = newest.entry(repo.to_ascii_lowercase()).or_insert(*at);
            if *at > *e {
                *e = *at;
            }
        }
        repos
            .iter()
            .map(|r| {
                let key = r.to_ascii_lowercase();
                let start = newest.get(&key).copied().unwrap_or(gap_from).max(floor);
                (key, start)
            })
            .collect()
    }

    /// The Learning health page's loop for deploy records, from the check's
    /// item (`state`, `newest_at`, `checked_at`, `bot_runs_since`) and
    /// whether a hole is being read back now.
    pub fn loop_of(
        state: &str,
        newest_at: &str,
        checked_at: &str,
        bot_runs_since: u64,
        filling_from: Option<&str>,
    ) -> Loop {
        let newest = if newest_at.is_empty() {
            "none recorded yet".to_string()
        } else {
            format!("newest deploy recorded {newest_at}")
        };
        let checked = if checked_at.is_empty() {
            String::new()
        } else {
            format!(", checked {checked_at}")
        };
        let (state, detail, check) = match (state, filling_from) {
            ("stalled", _) => (
                State::Quiet,
                format!(
                    "No deploy recorded in {STALL_HOURS} hours though {bot_runs_since} runs CoderHelm's \
                     app or other bots triggered arrived since; {newest}{checked}"
                ),
                "Deploys stopped being recorded. CoderHelm is reading the missed ones back from \
                 GitHub's run history by itself; look in the gateway's log for the workflow run \
                 events and in the worker's log for \"deploy_records_stalled\"."
                    .to_string(),
            ),
            (_, Some(from)) => (
                State::Retrying,
                format!("Reading back deploys missed since {from}; {newest}{checked}"),
                String::new(),
            ),
            ("recording", None) => (State::Ok, format!("Recording; {newest}{checked}"), String::new()),
            _ => (State::Idle, format!("{newest}{checked}"), String::new()),
        };
        Loop {
            key: "deploy_records",
            label: "Deploys CoderHelm started, recorded from GitHub",
            state,
            last_signal_at: newest_at.to_string(),
            count: 0,
            expected: None,
            detail,
            check,
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_sweep_index_names_teams_with_a_progress_or_health_item() {
        use aws_sdk_dynamodb::types::AttributeValue;
        let it = |pk: &str, sk: &str| {
            std::collections::HashMap::from([
                ("pk".to_string(), AttributeValue::S(pk.into())),
                ("sk".to_string(), AttributeValue::S(sk.into())),
            ])
        };
        assert_eq!(
            index_member(&it("TEAM#a", BACKFILL_PROGRESS_SK)).as_deref(),
            Some("TEAM#a")
        );
        assert_eq!(
            index_member(&it("TEAM#b", health::SK)).as_deref(),
            Some("TEAM#b")
        );
        assert_eq!(index_member(&it("TEAM#a", BACKFILL_QUEUED_SK)), None);
        assert_eq!(index_member(&it("INDEX#DEPLOY_STATS", health::SK)), None);
        assert_eq!(index_member(&it("", health::SK)), None);
        assert_eq!(
            crate::settings_index::partition(index_spec().name),
            "INDEX#DEPLOY_STATS"
        );
    }

    use super::*;
    use serde_json::json;

    const BOT: &str = "coderhelm[bot]";

    fn dep(env: &str, states: &[(&str, &str)]) -> (Value, Vec<Value>) {
        (
            json!({"environment": env}),
            states
                .iter()
                .map(|(st, log)| json!({"state": st, "log_url": log}))
                .collect(),
        )
    }

    #[test]
    fn deployments_name_where_a_run_went() {
        let run_log = "https://github.com/o/r/actions/runs/77/job/5";
        let deps = vec![
            dep("prod-eu", &[("success", run_log), ("in_progress", run_log)]),
            dep("qa-7", &[("failure", run_log)]),
            // Another run (770 shares the prefix) and a deploy still going.
            dep(
                "staging",
                &[("success", "https://github.com/o/r/actions/runs/770/job/1")],
            ),
            dep("preview", &[("in_progress", run_log)]),
        ];
        let t = deployment_targets(77, &deps);
        assert_eq!(
            t,
            vec![
                Target {
                    name: "prod-eu".into(),
                    env: Env::Production,
                    outcome: "succeeded"
                },
                Target {
                    name: "qa-7".into(),
                    env: Env::Other,
                    outcome: "failed"
                },
            ]
        );
    }

    #[test]
    fn a_replaced_deploy_still_counts_and_a_failure_in_either_wins() {
        let log = "https://github.com/o/r/actions/runs/9";
        let deps = vec![
            dep("production", &[("inactive", log), ("success", log)]),
            dep("Production", &[("error", log)]),
        ];
        let t = deployment_targets(9, &deps);
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].outcome, "failed");
    }

    #[test]
    fn no_deployment_for_the_run_leaves_the_workflow_to_say() {
        assert!(deployment_targets(5, &[]).is_empty());
        assert!(deployment_targets(5, &[dep("production", &[("success", "")])]).is_empty());
    }

    #[test]
    fn a_record_says_how_its_environment_was_known() {
        let r = run(
            "push",
            "main",
            (BOT, "Bot"),
            "Deploy",
            ".github/workflows/deploy.yml",
        );
        let t = Target {
            name: "production".into(),
            env: Env::Production,
            outcome: "succeeded",
        };
        let item = stat_item_from("t", "o/r", &r, Cause::Merge, &t, Known::WorkflowNoAccess);
        assert_eq!(
            item["source"].as_s().unwrap(),
            "workflow_no_deployments_access"
        );
    }

    fn run(event: &str, branch: &str, by: (&str, &str), name: &str, path: &str) -> Value {
        json!({
            "id": 77, "event": event, "head_branch": branch, "name": name,
            "path": path, "conclusion": "success", "head_sha": "abc",
            "created_at": "2026-10-30T01:02:03Z",
            "actor": {"login": BOT, "type": "Bot"},
            "triggering_actor": {"login": by.0, "type": by.1},
        })
    }

    fn jobs(names: &[(&str, &str)]) -> Vec<Value> {
        names
            .iter()
            .map(|(n, c)| json!({"name": n, "conclusion": c}))
            .collect()
    }

    #[test]
    fn environments_from_names() {
        assert_eq!(env_of("Production"), Some(Env::Production));
        assert_eq!(env_of("prod-us-east"), Some(Env::Production));
        assert_eq!(env_of("pre-prod"), Some(Env::Staging));
        assert_eq!(env_of("staging"), Some(Env::Staging));
        assert_eq!(env_of("pr-1234"), Some(Env::Preview));
        assert_eq!(env_of("pr1234"), Some(Env::Preview));
        assert_eq!(env_of("Preview"), Some(Env::Preview));
        assert_eq!(env_of("product-api"), None);
        assert_eq!(env_of("e2e"), None);
        assert_eq!(env_or_other("sandbox"), Env::Other);
        assert!(says_deploy("Deploy web"));
        assert!(says_deploy("deploy-infra.yml"));
        assert!(!says_deploy("CI"));
    }

    #[test]
    fn only_coderhelm_triggered_runs_are_its_own() {
        let ours = run("push", "main", (BOT, "Bot"), "Deploy", "d.yml");
        assert!(started_by_coderhelm(&ours, BOT));
        // A person re-running CoderHelm's run: theirs.
        let rerun = run("push", "main", ("someone", "User"), "Deploy", "d.yml");
        assert!(!started_by_coderhelm(&rerun, BOT));
        // Another app.
        let other = run(
            "push",
            "main",
            ("dependabot[bot]", "Bot"),
            "Deploy",
            "d.yml",
        );
        assert!(!started_by_coderhelm(&other, BOT));
        // Older payloads have no triggering actor: the actor decides.
        let mut old = ours.clone();
        old.as_object_mut().unwrap().remove("triggering_actor");
        assert!(started_by_coderhelm(&old, BOT));
        assert!(!started_by_coderhelm(&ours, ""));
        let pulls = [json!({"merged_by": {"login": "Coderhelm[bot]"}})];
        assert!(merged_by_coderhelm(&pulls, BOT));
        assert!(!merged_by_coderhelm(
            &[json!({"merged_by": {"login": "someone"}})],
            BOT
        ));
    }

    #[test]
    fn causes_from_the_event() {
        let c = |e: &str, b: &str, tag: bool| {
            cause_of(&run(e, b, (BOT, "Bot"), "x", "x.yml"), "main", tag)
        };
        assert_eq!(c("pull_request", "fix", false), Cause::PullRequest);
        assert_eq!(c("push", "main", false), Cause::Merge);
        assert_eq!(c("push", "v1.2.3", true), Cause::Tag);
        assert_eq!(c("release", "v1.2.3", false), Cause::Release);
        assert_eq!(c("push", "feature", false), Cause::Other);
        assert_eq!(c("workflow_run", "main", false), Cause::Other);
    }

    const ENVIRONMENTS: &str = r#"
name: Deploy
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    environment: e2e
  preview:
    name: Deploy preview
    environment:
      name: preview
      url: https://x
  release:
    environment: ${{ github.event_name == 'push' && 'production' || 'preview' }}
"#;

    #[test]
    fn workflow_jobs_and_environments_are_read() {
        let j = parse_workflow(ENVIRONMENTS).unwrap();
        assert_eq!(j.len(), 3);
        assert_eq!(j[0].environment, "e2e");
        assert_eq!(j[1].name, "Deploy preview");
        assert_eq!(j[1].environment, "preview");
        assert!(j[2].environment.contains("${{"));
        assert!(parse_workflow("::: not yaml").is_none());
    }

    #[test]
    fn preview_on_every_push_to_its_pr() {
        let defs = parse_workflow(ENVIRONMENTS).unwrap();
        let r = run("pull_request", "fix", (BOT, "Bot"), "CI", "ci.yml");
        let ran = jobs(&[
            ("test", "success"),
            ("Deploy preview", "success"),
            ("release", "success"),
        ]);
        let t = run_targets(&r, Some(&defs), Some(&ran), &HashMap::new());
        // The test job's environment isn't a deploy; the expression picks
        // preview on a PR; one preview is one deploy.
        assert_eq!(
            t,
            vec![Target {
                name: "preview".into(),
                env: Env::Preview,
                outcome: "succeeded"
            }]
        );
    }

    #[test]
    fn production_on_merge_from_an_expression() {
        let defs = parse_workflow(ENVIRONMENTS).unwrap();
        let r = run("push", "main", (BOT, "Bot"), "CI", "ci.yml");
        let ran = jobs(&[
            ("test", "success"),
            ("Deploy preview", "skipped"),
            ("release", "failure"),
        ]);
        let t = run_targets(&r, Some(&defs), Some(&ran), &HashMap::new());
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].env, Env::Production);
        assert_eq!(t[0].outcome, "failed");
    }

    #[test]
    fn production_on_tag_from_the_workflow_name() {
        // No environments: the workflow's name says deploy and production.
        let r = run(
            "push",
            "v2.4.0",
            (BOT, "Bot"),
            "Deploy production",
            ".github/workflows/release.yml",
        );
        let t = run_targets(&r, Some(&[]), None, &HashMap::new());
        assert_eq!(t[0].env, Env::Production);
        assert_eq!(
            cause_of(&r, "main", true),
            Cause::Tag,
            "a tag CoderHelm pushed"
        );
    }

    #[test]
    fn staging_by_label_from_the_job_environment() {
        let yaml = "jobs:\n  ship:\n    if: contains(github.event.pull_request.labels.*.name, 'deploy-staging')\n    environment: Staging\n";
        let defs = parse_workflow(yaml).unwrap();
        let r = run("pull_request", "fix", (BOT, "Bot"), "Label deploy", "l.yml");
        let ran = jobs(&[("ship", "success")]);
        let t = run_targets(&r, Some(&defs), Some(&ran), &HashMap::new());
        assert_eq!(t[0].env, Env::Staging);
        assert_eq!(t[0].name, "Staging");
        // The label's push without the label: the job is skipped, no deploy.
        let skipped = jobs(&[("ship", "skipped")]);
        assert!(run_targets(&r, Some(&defs), Some(&skipped), &HashMap::new()).is_empty());
    }

    #[test]
    fn a_workflow_that_does_not_deploy_is_not_counted() {
        let r = run("pull_request", "fix", (BOT, "Bot"), "CI", "ci.yml");
        let defs = parse_workflow("jobs:\n  test:\n    runs-on: x\n").unwrap();
        let ran = jobs(&[("test", "success")]);
        assert!(run_targets(&r, Some(&defs), Some(&ran), &HashMap::new()).is_empty());
        // Cancelled: nothing deployed.
        let mut c = run("push", "main", (BOT, "Bot"), "Deploy", "deploy.yml");
        c["conclusion"] = json!("cancelled");
        assert!(run_targets(&c, None, None, &HashMap::new()).is_empty());
    }

    #[test]
    fn the_setting_names_workflows_the_names_do_not() {
        let set = parse_deploy_workflows(" .github/workflows/Apply.yml = production, plan.yml ");
        assert_eq!(set.get("apply.yml").unwrap(), "production");
        assert_eq!(set.get("plan.yml").unwrap(), "");
        let r = run(
            "push",
            "main",
            (BOT, "Bot"),
            "Terraform",
            ".github/workflows/apply.yml",
        );
        assert!(run_targets(&r, None, None, &HashMap::new()).is_empty());
        let t = run_targets(&r, None, None, &set);
        assert_eq!(t[0].env, Env::Production);
        // Listed without an environment: a deploy, environment from the run.
        let p = run(
            "push",
            "main",
            (BOT, "Bot"),
            "Plan",
            ".github/workflows/plan.yml",
        );
        assert_eq!(run_targets(&p, None, None, &set)[0].env, Env::Other);
    }

    #[test]
    fn the_record_is_the_same_item_written_twice() {
        let r = run("push", "main", (BOT, "Bot"), "Deploy", "deploy.yml");
        let t = Target {
            name: "Production".into(),
            env: Env::Production,
            outcome: "succeeded",
        };
        let a = stat_item("TEAM#t", "Acme/Web", &r, Cause::Merge, &t);
        let b = stat_item("TEAM#t", "acme/web", &r, Cause::Merge, &t);
        assert_eq!(a["sk"], b["sk"]);
        assert_eq!(
            a["sk"].as_s().unwrap(),
            "DRUN#2026-10-30T01:02:03Z#acme/web#77#production"
        );
        assert_eq!(a["environment"].as_s().unwrap(), "production");
        assert_eq!(a["cause"].as_s().unwrap(), "merge");
        assert_eq!(a["outcome"].as_s().unwrap(), "succeeded");
    }

    /// Skipping the jobs read must never change what is counted: whenever
    /// the file alone settles a run, every set of jobs that ran gives the
    /// same targets as reading none.
    #[test]
    fn a_run_the_file_settles_counts_the_same_whatever_ran() {
        let jobs = vec![
            JobDef {
                key: "build".into(),
                name: "build".into(),
                environment: String::new(),
            },
            JobDef {
                key: "deploy_preview_web".into(),
                name: "deploy_preview_web".into(),
                environment: String::new(),
            },
        ];
        let setting = HashMap::new();
        let ran_sets = [
            serde_json::json!([]),
            serde_json::json!([{"name": "build", "conclusion": "success"}]),
            serde_json::json!([{"name": "deploy_preview_web", "conclusion": "skipped"}]),
            serde_json::json!([{"name": "deploy to production", "conclusion": "failure"}]),
        ];
        for (name, path, conclusion) in [
            (
                "Deploy Preview",
                ".github/workflows/deploy-preview.yml",
                "success",
            ),
            (
                "Deploy Staging",
                ".github/workflows/deploy-staging.yml",
                "failure",
            ),
            (
                "Deploy Production",
                ".github/workflows/deploy-production.yml",
                "cancelled",
            ),
            ("Ship", ".github/workflows/deploy-prod.yml", "success"),
        ] {
            let run = serde_json::json!({"name": name, "path": path, "conclusion": conclusion});
            assert!(jobs_settle(&run, Some(&jobs), &setting), "{name}");
            let none = run_targets(&run, Some(&jobs), None, &setting);
            for ran in &ran_sets {
                let r = ran.as_array().unwrap().clone();
                assert_eq!(
                    run_targets(&run, Some(&jobs), Some(&r), &setting),
                    none,
                    "{name} {ran}"
                );
            }
        }
        // Not settled: a job declares an environment, the name says nothing
        // about where, or the workflow isn't a deploy.
        let with_env = vec![JobDef {
            key: "ship".into(),
            name: "ship".into(),
            environment: "prod".into(),
        }];
        let run =
            serde_json::json!({"name": "Deploy Production", "path": ".github/workflows/x.yml"});
        assert!(!jobs_settle(&run, Some(&with_env), &setting));
        let run = serde_json::json!({"name": "Deploy", "path": ".github/workflows/deploy.yml"});
        assert!(!jobs_settle(&run, Some(&jobs), &setting));
        let run = serde_json::json!({"name": "CI", "path": ".github/workflows/ci.yml"});
        assert!(!jobs_settle(&run, Some(&jobs), &setting));
        // The repository's setting names the environment: settled.
        let set = HashMap::from([("ci.yml".to_string(), "staging".to_string())]);
        assert!(jobs_settle(&run, Some(&with_env), &set));
    }

    #[test]
    fn a_push_with_pull_requests_is_a_branch() {
        assert!(pushed_a_branch(
            &serde_json::json!({"pull_requests": [{"number": 3}]})
        ));
        assert!(!pushed_a_branch(&serde_json::json!({"pull_requests": []})));
        assert!(!pushed_a_branch(&serde_json::json!({})));
    }

    fn run_by(login: &str, kind: &str, event: &str, conclusion: &str) -> Value {
        json!({
            "id": 1, "event": event, "conclusion": conclusion, "status": "completed",
            "triggering_actor": {"login": login, "type": kind},
            "actor": {"login": login, "type": kind},
        })
    }

    #[test]
    fn with_the_bot_known_only_its_runs_and_bot_pushes_go_to_the_worker() {
        let bot = Some(BOT);
        assert!(worth_reading(
            &run_by(BOT, "Bot", "pull_request", "success"),
            bot
        ));
        assert!(worth_reading(&run_by(BOT, "Bot", "push", "failure"), bot));
        // A merge queue's push: the worker checks who merged.
        assert!(worth_reading(
            &run_by("github-merge-queue[bot]", "Bot", "push", "success"),
            bot
        ));
        assert!(!worth_reading(
            &run_by("someone", "User", "push", "success"),
            bot
        ));
        assert!(!worth_reading(
            &run_by("dependabot[bot]", "Bot", "pull_request", "success"),
            bot
        ));
        assert!(!worth_reading(
            &run_by(BOT, "Bot", "push", "cancelled"),
            bot
        ));
    }

    #[test]
    fn with_the_bot_unknown_every_bots_run_still_goes_to_the_worker() {
        // A hybrid install's gateway has no app key to ask GitHub for its
        // bot: dropping the run there recorded nothing at all.
        for bot in [None, Some("")] {
            assert!(worth_reading(
                &run_by(BOT, "Bot", "pull_request", "success"),
                bot
            ));
            assert!(worth_reading(&run_by(BOT, "Bot", "push", "success"), bot));
            assert!(worth_reading(
                &run_by("dependabot[bot]", "Bot", "pull_request", "success"),
                bot
            ));
            assert!(!worth_reading(
                &run_by("someone", "User", "push", "success"),
                bot
            ));
            assert!(!worth_reading(&run_by(BOT, "Bot", "push", "skipped"), bot));
        }
        // The worker decides with its own bot, before any request.
        assert!(may_be_ours(
            &run_by(BOT, "Bot", "pull_request", "success"),
            BOT
        ));
        assert!(!may_be_ours(
            &run_by("dependabot[bot]", "Bot", "pull_request", "success"),
            BOT
        ));
        assert!(may_be_ours(
            &run_by("github-merge-queue[bot]", "Bot", "push", "success"),
            BOT
        ));
    }

    mod deploy_health {
        use super::super::health::*;
        use chrono::{DateTime, Duration, TimeZone, Utc};

        fn at(d: u32, h: u32) -> DateTime<Utc> {
            Utc.with_ymd_and_hms(2026, 11, d, h, 0, 0).unwrap()
        }

        /// A deploy every five hours for the twenty days up to the `d`th at
        /// 21:00, the last one then.
        fn busy_until(d: u32) -> Vec<DateTime<Utc>> {
            let start = at(d, 21) - Duration::days(20);
            let mut out = Vec::new();
            let mut t = start;
            while t <= at(d, 21) {
                out.push(t);
                t += Duration::hours(5);
            }
            out
        }

        #[test]
        fn a_record_key_gives_its_time_and_repository() {
            let (t, repo) =
                of_sk("DRUN#2026-11-06T21:26:48Z#acme/web#42296784769#production").unwrap();
            assert_eq!(t, Utc.with_ymd_and_hms(2026, 11, 6, 21, 26, 48).unwrap());
            assert_eq!(repo, "acme/web");
            assert!(of_sk("ANALYTICS#deploy-runs-health").is_none());
            assert!(of_sk("DRUN#not-a-time#acme/web#1#prod").is_none());
        }

        #[test]
        fn a_busy_team_with_no_record_for_two_days_while_its_bots_work_is_stalled() {
            let times = busy_until(6);
            let now = at(23, 12);
            match read(&times, 40, now) {
                Reading::Stalled {
                    since, busy_days, ..
                } => {
                    assert_eq!(since, at(6, 21));
                    assert!(busy_days >= BUSY_MIN_DAYS, "{busy_days}");
                }
                r => panic!("{r:?}"),
            }
            // The bots went quiet too: a quiet team, not a broken record.
            assert!(matches!(read(&times, 2, now), Reading::Recording { .. }));
            // Under two days: not yet.
            assert!(matches!(
                read(&times, 40, at(8, 12)),
                Reading::Recording { .. }
            ));
            assert_eq!(read(&[], 40, now), Reading::Idle);
        }

        #[test]
        fn a_team_that_rarely_deploys_is_never_stalled() {
            let times = vec![at(1, 10), at(4, 10), at(9, 10)];
            assert!(matches!(
                read(&times, 100, at(23, 0)),
                Reading::Recording { .. }
            ));
            assert_eq!(first_gap(&times, at(23, 0), None), None);
        }

        #[test]
        fn the_first_hole_is_read_once_from_where_it_started() {
            let mut times = busy_until(6);
            // Recording came back on the 24th.
            times.push(at(24, 9));
            times.push(at(24, 11));
            let now = at(24, 12);
            assert_eq!(first_gap(&times, now, None), Some(at(6, 21)));
            // Once read, it is left; a later hole still counts.
            assert_eq!(first_gap(&times, now, Some(at(6, 21))), None);
            // Still nothing since: the hole runs to now.
            let still = busy_until(6);
            assert_eq!(first_gap(&still, at(23, 0), None), Some(at(6, 21)));
            // A hole older than the lookback is left.
            assert_eq!(
                first_gap(&still, at(6, 21) + Duration::days(LOOKBACK_DAYS + 1), None),
                None
            );
        }

        #[test]
        fn each_repository_reads_from_its_own_newest_record() {
            let gap = at(6, 21);
            let records = vec![
                (at(6, 21), "acme/web".to_string()),
                (at(2, 8), "acme/api".to_string()),
                (at(5, 8), "acme/api".to_string()),
                (at(24, 9), "acme/api".to_string()),
            ];
            let repos = vec![
                "Acme/Web".to_string(),
                "acme/api".to_string(),
                "acme/new".to_string(),
            ];
            let s = repo_starts(&records, &repos, gap, at(1, 0));
            assert_eq!(s["acme/web"], at(6, 21));
            // Its newest before the hole, not the one after it.
            assert_eq!(s["acme/api"], at(5, 8));
            assert_eq!(s["acme/new"], gap);
            // Never before the backfill's window.
            let s = repo_starts(&records, &repos, gap, at(6, 0));
            assert_eq!(s["acme/api"], at(6, 0));
        }

        #[test]
        fn the_health_loop_is_red_while_stalled_and_retrying_while_it_reads_back() {
            use crate::rewards::health::State;
            let l = loop_of(
                "stalled",
                "2026-11-06T21:26:48Z",
                "2026-11-23T12:00:00Z",
                40,
                None,
            );
            assert_eq!(l.state, State::Quiet);
            assert!(l.detail.contains("40 runs"), "{}", l.detail);
            assert!(!l.check.is_empty());
            let l = loop_of(
                "recording",
                "2026-11-24T09:00:00Z",
                "",
                0,
                Some("2026-11-06T21:26:48Z"),
            );
            assert_eq!(l.state, State::Retrying);
            assert!(l.detail.contains("since 2026-11-06T21:26:48Z"));
            assert_eq!(loop_of("recording", "x", "", 0, None).state, State::Ok);
            assert_eq!(loop_of("", "", "", 0, None).state, State::Idle);
        }
    }

    const STAGING_THEN: &str = "name: Deploy\non: push\njobs:\n  build:\n    steps: []\n  staging:\n    needs: build\n    environment: staging\n    steps: []\n";

    #[test]
    fn a_failed_job_run_again_can_go_on_to_production() {
        let run =
            json!({"name": "Deploy", "path": ".github/workflows/deploy.yml", "event": "push"});
        let ran = |after: &str| {
            let mut v = vec![
                json!({"name": "build", "conclusion": "success"}),
                json!({"name": "staging", "conclusion": "failure"}),
            ];
            if !after.is_empty() {
                v.push(json!({"name": after, "conclusion": "skipped"}));
            }
            v
        };
        let (none, no_files) = (HashMap::new(), HashMap::new());
        let reach = |yaml: &str, ran: &[Value]| rerun_reach(&run, yaml, ran, &no_files, &none);
        assert_eq!(
            reach(STAGING_THEN, &ran("")),
            (Some(Env::Staging), Reach::NotProduction)
        );
        // The job after it, by its environment, its name, or a choice.
        for next in [
            "  live-site:\n    needs: staging\n    environment: production\n    steps: []\n",
            "  prod:\n    needs: staging\n    steps: []\n",
            "  pick:\n    needs: staging\n    environment: ${{ inputs.live && 'production' || 'staging' }}\n    steps: []\n",
        ] {
            let (own, r) = reach(&format!("{STAGING_THEN}{next}"), &ran(""));
            assert_eq!(own, Some(Env::Staging));
            assert!(matches!(r, Reach::Production(_)), "{next}: {r:?}");
        }
        // A deploy that doesn't say where, a file it can't see into.
        for next in [
            "  deploy-it:\n    needs: staging\n    steps: []\n",
            "  rest:\n    needs: staging\n    uses: ./.github/workflows/rest.yml\n",
        ] {
            let (_, r) = reach(&format!("{STAGING_THEN}{next}"), &ran(""));
            assert!(matches!(r, Reach::Unknown(_)), "{next}: {r:?}");
        }
        // A job that says nothing of where it goes is not known to be
        // harmless, also one that ran the first time and would run again.
        for (next, ended) in [("promote", "skipped"), ("release", "success")] {
            let yaml = format!("{STAGING_THEN}  {next}:\n    needs: [staging]\n    steps: []\n");
            let mut jobs = ran("");
            jobs.push(json!({"name": next, "conclusion": ended}));
            assert_eq!(
                reach(&yaml, &jobs),
                (Some(Env::Staging), Reach::Unknown(next.into()))
            );
        }
        // Two failed jobs: the one that isn't known decides.
        let two = format!("{STAGING_THEN}  other:\n    steps: []\n");
        let mut jobs = ran("");
        jobs.insert(0, json!({"name": "other", "conclusion": "failure"}));
        assert_eq!(reach(&two, &jobs).0, None);
        // One the file doesn't show.
        jobs[0]["name"] = json!("elsewhere");
        assert_eq!(reach(&two, &jobs).1, Reach::Unknown("elsewhere".into()));
        // The failed job itself, with nothing that says where it goes.
        let bare = "name: Ship\njobs:\n  ship:\n    steps: []\n";
        let shipped = [json!({"name": "ship", "conclusion": "failure"})];
        let (own, r) = rerun_reach(&json!({"name": "Ship"}), bare, &shipped, &no_files, &none);
        assert_eq!(own, None);
        assert!(matches!(r, Reach::Unknown(_)));
        // The workflow's name says it only while no other job is unsaid; a
        // name that says production always counts.
        let named = |name: &str, yaml: &str| {
            rerun_reach(&json!({"name": name}), yaml, &shipped, &no_files, &none)
        };
        assert_eq!(
            named("Ship to staging", bare),
            (Some(Env::Staging), Reach::NotProduction)
        );
        let beside = format!("{bare}  pack:\n    steps: []\n");
        let (own, r) = named("Ship to staging", &beside);
        assert_eq!(own, None);
        assert!(matches!(r, Reach::Unknown(_)), "{r:?}");
        assert_eq!(
            named("Ship to production", &beside).0,
            Some(Env::Production)
        );
        // The repository's own setting says it.
        let set = parse_deploy_workflows("ship.yml=staging");
        let at = json!({"name": "Ship", "path": ".github/workflows/ship.yml"});
        assert_eq!(
            rerun_reach(&at, bare, &shipped, &no_files, &set),
            (Some(Env::Staging), Reach::NotProduction)
        );
        assert!(matches!(reach("not: [yaml", &[]).1, Reach::Unknown(_)));
    }

    #[test]
    fn a_check_runs_again_only_when_nothing_it_runs_releases() {
        let run = json!({"name": "Checks", "path": ".github/workflows/checks.yml"});
        let (none, mut files) = (HashMap::new(), HashMap::new());
        files.insert(
            ".github/actions/setup".to_string(),
            "runs:\n  using: composite\n  steps:\n    - run: npm ci\n".to_string(),
        );
        files.insert(
            ".github/actions/out".to_string(),
            "runs:\n  using: composite\n  steps:\n    - run: kubectl get pods\n".to_string(),
        );
        let file = |job: &str| format!("name: Checks\non: pull_request\njobs:\n{job}");
        let reach = |yaml: &str, ran: &[(&str, &str)]| {
            check_reach(&run, yaml, &listed(ran), &files, &none).1
        };
        let job = |more: &str| file(&format!("  unit:\n{more}"));
        let failed = [("unit", "failure")];
        for plain in [
            "    steps:\n      - uses: actions/checkout@v4\n      - run: npm test\n",
            "    steps:\n      - run: cargo test --release\n        env:\n          NODE_ENV: test\n          DEPLOY: false\n",
            "    steps:\n      - uses: acme/report@v1\n        with:\n          path: out\n",
            "    steps:\n      - uses: ./.github/actions/setup\n      - run: npm test\n",
            "    permissions:\n      contents: read\n    steps:\n      - run: npm test\n        env:\n          KEY: ${{ secrets.NPM_TOKEN }}\n",
            "    steps:\n      - uses: docker/build-push-action@v6\n        with:\n          push: false\n",
        ] {
            assert_eq!(reach(&job(plain), &failed), Reach::NotProduction, "{plain}");
            // The same job of a deploy that failed is not known.
            let strict = rerun_reach(&run, &job(plain), &listed(&failed), &files, &none).1;
            assert!(matches!(strict, Reach::Unknown(_)), "{plain}");
        }
        for not in [
            "    steps:\n      - run: ./scripts/deploy.sh\n",
            "    steps:\n      - run: npm publish\n",
            "    steps:\n      - run: gh release create v1\n",
            "    steps:\n      - run: docker push acme/web\n",
            "    steps:\n      - name: Promote the build\n        run: make it\n",
            "    steps:\n      - uses: ./.github/actions/out\n",
            "    steps:\n      - uses: ./.github/actions/gone\n",
            "    steps:\n      - uses: acme/configure-credentials@v1\n",
            "    steps:\n      - uses: docker/build-push-action@v6\n        with:\n          push: true\n",
            "    steps:\n      - run: make it\n        env:\n          KEY: ${{ secrets.PROD_KEY }}\n",
            "    permissions:\n      id-token: write\n    steps:\n      - run: make it\n",
            "    permissions: write-all\n    steps:\n      - run: make it\n",
            "    permissions:\n      models: write\n    steps:\n      - run: make it\n",
            "    steps:\n      - uses: cloudflare/wrangler-action@v3\n",
            "    steps:\n      - run: npx serverless invoke\n",
            "    steps:\n      - run: make prod\n",
            "    steps:\n      - run: ./migrate.sh production\n",
            "    steps:\n      - run: bin/rails db:migrate\n        env:\n          RAILS_ENV: production\n",
            "    env:\n      TARGET: production\n    steps:\n      - run: make it\n",
            "    steps:\n      - uses: acme/run@v1\n        with:\n          stack: web-prod\n",
            "    steps:\n      - uses: acme/run@v1\n        with:\n          command: terraform plan\n",
            "    steps:\n      - uses: acme/run@v1\n        with:\n          key: ${{ secrets.ACME_KEY }}\n",
            "    env:\n      KEY: ${{ secrets.ACME_KEY }}\n    steps:\n      - uses: acme/run@v1\n",
            "    runs-on: [self-hosted, production]\n    steps:\n      - run: make it\n",
            "    environment: ${{ inputs.where }}\n    steps:\n      - run: npm test\n",
            "    uses: acme/shared/.github/workflows/test.yml@v1\n",
        ] {
            let r = reach(&job(not), &failed);
            assert!(matches!(r, Reach::Unknown(_)), "{not}: {r:?}");
        }
        // What waits on it counts, and production in a name always does.
        let unit = "  unit:\n    steps:\n      - run: npm test\n";
        let then = file(&format!(
            "{unit}  out:\n    needs: unit\n    environment: production\n    steps: []\n"
        ));
        assert_eq!(reach(&then, &failed), Reach::Production("out".into()));
        let live = json!({"name": "Checks on production"});
        let r = check_reach(&live, &file(unit), &listed(&failed), &files, &none).1;
        assert!(matches!(r, Reach::Production(_)));
        // A name GitHub filled in is the file's own job.
        let each = file(
            "  unit:\n    name: Unit on ${{ matrix.os }}\n    steps:\n      - run: npm test\n",
        );
        assert_eq!(
            reach(&each, &[("Unit on linux", "failure")]),
            Reach::NotProduction
        );
        assert!(matches!(
            reach(&each, &[("Ship on linux", "failure")]),
            Reach::Unknown(_)
        ));
        assert!(matches!(reach("jobs: [", &failed), Reach::Unknown(_)));
        assert_eq!(
            actions(&job("    steps:\n      - uses: ./.github/actions/setup\n")),
            [".github/actions/setup"]
        );
    }

    /// A job that didn't run before starts only when it has no power to
    /// release, whatever its words say or leave out.
    #[test]
    fn what_did_not_run_before_needs_to_have_no_power() {
        let run = json!({"name": "Checks", "path": ".github/workflows/checks.yml"});
        let mut files = HashMap::new();
        for (name, steps) in [
            ("plain", "    - run: npm ci\n"),
            (
                "keyed",
                "    - run: ./x\n      env:\n        K: ${{ secrets.K }}\n",
            ),
            ("away", "    - uses: acme/run@v1\n"),
        ] {
            let yaml = format!("runs:\n  using: composite\n  steps:\n{steps}");
            files.insert(format!(".github/actions/{name}"), yaml);
        }
        let none = HashMap::new();
        let unit = "jobs:\n  unit:\n    steps:\n      - run: npm test\n";
        let reach = |top: &str, after: &str| {
            let yaml = format!("{top}{unit}  after:\n    needs: unit\n{after}");
            check_reach(&run, &yaml, &listed(&[("unit", "failure")]), &files, &none).1
        };
        let on = "    runs-on: ubuntu-latest\n";
        let read = "    permissions:\n      contents: read\n      checks: write\n";
        let steps = "    steps:\n      - run: make it\n";
        for ok in [
            // All checks passed.
            format!("{on}    if: always()\n    steps:\n      - run: test \"${{{{ needs.unit.result }}}}\" = success\n"),
            format!("{on}    steps:\n      - uses: actions/checkout@v4\n      - run: npm test\n"),
            format!("{on}    steps:\n      - uses: ./.github/actions/plain\n"),
            format!("{on}{read}    steps:\n      - uses: acme/run@v1\n        with:\n          token: ${{{{ secrets.GITHUB_TOKEN }}}}\n"),
            format!("    runs-on: ${{{{ matrix.os }}}}\n    strategy:\n      matrix:\n        os: [ubuntu-24.04, macos-latest]\n{steps}"),
            // The strict reading knows where it goes.
            format!("    environment: staging\n{steps}"),
        ] {
            assert_eq!(reach("", &ok), Reach::NotProduction, "{ok}");
        }
        for not in [
            // Nothing says where it runs, or it is a machine of the team's.
            steps.to_string(),
            format!("    runs-on: self-hosted\n{steps}"),
            format!("    runs-on: [ubuntu-latest, big]\n{steps}"),
            format!("    runs-on: ${{{{ matrix.os }}}}\n    strategy:\n      matrix:\n        os: [ubuntu-latest, vault]\n{steps}"),
            // A secret, in any place it can see.
            format!("{on}    steps:\n      - run: make it\n        env:\n          K: ${{{{ secrets.K }}}}\n"),
            format!("{on}    steps:\n      - run: make it\n        env:\n          K: ${{{{ toJSON(secrets) }}}}\n"),
            format!("{on}{read}    steps:\n      - uses: ./.github/actions/keyed\n"),
            format!("{on}    steps:\n      - uses: ./.github/actions/gone\n"),
            // A grant that releases, or the repository's default.
            format!("{on}    permissions:\n      contents: write\n{steps}"),
            format!("{on}    permissions: write-all\n{steps}"),
            format!("{on}    steps:\n      - uses: acme/run@v1\n"),
            format!("{on}    steps:\n      - uses: ./.github/actions/away\n"),
            format!("{on}    steps:\n      - uses: actions/github-script@v7\n"),
            format!("{on}    steps:\n      - run: gh api x\n        env:\n          GH_TOKEN: ${{{{ github.token }}}}\n"),
            format!("{on}    steps:\n      - uses: actions/checkout@v4\n      - run: git push --tags\n"),
        ] {
            let r = reach("", &not);
            assert_eq!(r, Reach::Unknown("after".into()), "{not}");
        }
        // What the whole file sets counts for each job of it.
        let plain = format!("{on}{steps}");
        assert_eq!(reach("env:\n  A: b\n", &plain), Reach::NotProduction);
        let keyed = reach("env:\n  K: ${{ secrets.K }}\n", &plain);
        assert_eq!(keyed, Reach::Unknown("after".into()));
        let wide = reach("permissions: write-all\n", &plain);
        assert!(matches!(wide, Reach::Unknown(_)), "{wide:?}");
        // The same file starting from the beginning: no job of it ran.
        let after = format!("jobs:\n  after:\n    steps:\n      - run: make it\n        env:\n          K: ${{{{ secrets.K }}}}\n{on}");
        let chained = check_reach(&run, &after, &[], &files, &none).1;
        assert!(matches!(chained, Reach::Unknown(_)), "{chained:?}");
        let failed = listed(&[("after", "failure")]);
        let own = check_reach(&run, &after, &failed, &files, &none).1;
        assert_eq!(own, Reach::NotProduction);
    }

    /// A called workflow's jobs have what the calling job gives them, and
    /// only the one of them that failed counts as such.
    #[test]
    fn a_called_check_has_what_its_caller_gives_it() {
        let run = json!({"name": "Checks", "path": ".github/workflows/checks.yml"});
        let none = HashMap::new();
        let reach = |caller: &str, inner: &str, ran: &[(&str, &str)]| {
            let yaml = format!("jobs:\n  call:\n    uses: ./{CALLED}\n{caller}");
            let files = HashMap::from([(CALLED.to_string(), format!("jobs:\n{inner}"))]);
            check_reach(&run, &yaml, &listed(ran), &files, &none).1
        };
        const CALLED: &str = ".github/workflows/unit.yml";
        let unit = "  unit:\n    steps:\n      - run: npm test\n";
        let ran = [("call / unit", "failure")];
        assert_eq!(reach("", unit, &ran), Reach::NotProduction);
        let then = |more: &str| {
            format!("{unit}  sum:\n    needs: unit\n{more}    steps:\n      - run: npm run sum\n")
        };
        let hosted = then("    runs-on: ubuntu-latest\n");
        assert_eq!(reach("", &hosted, &ran), Reach::NotProduction);
        for (caller, inner) in [
            ("    secrets: inherit\n", hosted.as_str()),
            ("    permissions: write-all\n", hosted.as_str()),
            ("    with:\n      target: production\n", unit),
            ("", &then("")),
        ] {
            let r = reach(caller, inner, &ran);
            assert!(matches!(r, Reach::Unknown(_)), "{caller}{inner}: {r:?}");
        }
    }

    const CALLS: &str = "name: Deploy\non: push\njobs:\n  deploy-staging:\n    uses: ./.github/workflows/release.yml\n";
    const RELEASE: &str = ".github/workflows/release.yml";

    /// GitHub's jobs of a run, each with how it ended.
    fn listed(jobs: &[(&str, &str)]) -> Vec<Value> {
        jobs.iter()
            .map(|(n, c)| json!({"name": n, "conclusion": c}))
            .collect()
    }

    /// Where a run of `yaml` goes, its workflow of this name in this file.
    fn goes(
        (name, file): (&str, &str),
        yaml: &str,
        jobs: &[(&str, &str)],
        called: &[(&str, &str)],
    ) -> (Option<Env>, Reach) {
        let run = json!({"name": name, "path": format!(".github/workflows/{file}")});
        let files = called
            .iter()
            .map(|(p, y)| (p.to_string(), y.to_string()))
            .collect();
        rerun_reach(&run, yaml, &listed(jobs), &files, &HashMap::new())
    }

    const SAFE: (Option<Env>, Reach) = (Some(Env::Staging), Reach::NotProduction);

    #[test]
    fn a_production_among_the_listed_names_wins() {
        let inner =
            "on: workflow_call\njobs:\n  staging:\n    environment: staging\n    steps: []\n";
        let at = ("Deploy", "deploy.yml");
        let one = ("deploy-staging / staging", "failure");
        assert_eq!(goes(at, CALLS, &[one], &[(RELEASE, inner)]), SAFE);
        // The file as it was read doesn't show the second one.
        let two = [one, ("deploy-staging / production", "skipped")];
        let (own, reach) = goes(at, CALLS, &two, &[(RELEASE, inner)]);
        assert_eq!(own, Some(Env::Production));
        assert_eq!(reach, Reach::Production("deploy-staging".into()));
        // The same of a job that runs once for each place.
        let each =
            "jobs:\n  staging:\n    strategy:\n      matrix:\n        to: [a, b]\n    steps: []\n";
        let ran = [
            ("staging (a)", "failure"),
            ("staging (production)", "cancelled"),
        ];
        assert!(matches!(goes(at, each, &ran, &[]).1, Reach::Production(_)));
    }

    #[test]
    fn a_job_that_calls_a_workflow_goes_where_its_jobs_go() {
        let at = ("Deploy", "deploy.yml");
        let job = |key: &str, more: &str| format!("  {key}:\n{more}    steps: []\n");
        let file = |jobs: &[String]| format!("on: workflow_call\njobs:\n{}", jobs.concat());
        // Nothing is listed of the second job.
        let ran = [("deploy-staging / staging", "failure")];
        let staging = job("staging", "    environment: staging\n");
        let live = job("ship", "    needs: staging\n    environment: production\n");
        let both = file(&[staging.clone(), live.clone()]);
        let r = goes(at, CALLS, &ran, &[(RELEASE, &both)]);
        assert_eq!(r.1, Reach::Production("deploy-staging".into()));
        // One that says nothing, a file that can't be read, one that isn't
        // there, and one of another repository.
        let plain = file(&[staging.clone(), job("ship", "")]);
        let away = CALLS.replace("./.github", "fernway/flows/.github");
        for (yaml, called) in [
            (CALLS, vec![(RELEASE, plain.as_str())]),
            (CALLS, vec![(RELEASE, "jobs: [")]),
            (CALLS, vec![]),
            (away.as_str(), vec![(RELEASE, staging.as_str())]),
        ] {
            let r = goes(at, yaml, &ran, &called);
            let not_known = (None, Reach::Unknown("deploy-staging".into()));
            assert_eq!(r, not_known, "{yaml} {called:?}");
        }
        // The caller's name speaks for the only job of the file it calls.
        let run = file(&[job("run", "")]);
        assert_eq!(goes(at, CALLS, &ran, &[(RELEASE, &run)]), SAFE);
        // A called file that calls on, and one that calls itself.
        let on = "jobs:\n  go:\n    uses: ./.github/workflows/last.yml\n";
        let last = file(&[staging, live]);
        let called = [(RELEASE, on), (".github/workflows/last.yml", last.as_str())];
        let r = goes(at, CALLS, &ran, &called);
        assert!(matches!(r.1, Reach::Production(_)), "{r:?}");
        let r = goes(at, CALLS, &ran, &[(RELEASE, CALLS)]);
        assert!(matches!(r.1, Reach::Unknown(_)), "{r:?}");
        // One whose file or own name says production.
        let named = format!("name: Production release\n{run}");
        let far = CALLS.replace("release.yml", "deploy-production.yml");
        let far_file = ".github/workflows/deploy-production.yml";
        for (yaml, called) in [
            (CALLS, [(RELEASE, named.as_str())]),
            (far.as_str(), [(far_file, run.as_str())]),
        ] {
            let r = goes(at, yaml, &ran, &called);
            assert_eq!(r.1, Reach::Production("deploy-staging".into()), "{yaml}");
        }
        assert_eq!(calls(CALLS), [RELEASE]);
        assert!(calls(&away).is_empty());
    }

    #[test]
    fn a_name_is_a_place_only_when_it_deploys_or_says_nothing_else() {
        for n in [
            "staging",
            "staging-eu",
            "stg-us-east-1",
            "Deploy to staging",
            "preview",
            "pr-12",
        ] {
            assert!(named_place(n).is_some(), "{n}");
        }
        for n in [
            "promote-staging",
            "staging-release",
            "publish preview",
            "production",
            "deploy",
            "eu",
        ] {
            assert!(named_place(n).is_none(), "{n}");
        }
        // A pipeline's second stage is no place.
        for n in ["stage", "stage-eu", "staging-2"] {
            assert!(named_place(n).is_some(), "{n}");
        }
        for n in ["stage-2", "stage 1", "Deploy stage 2"] {
            assert!(named_place(n).is_none(), "{n}");
        }
        let ship = "jobs:\n  deploy:\n    steps: []\n";
        let failed = [("deploy", "failure")];
        assert_eq!(goes(("Stage 2", "ship.yml"), ship, &failed, &[]).0, None);
        let yaml = "jobs:\n  staging:\n    steps: []\n  promote-staging:\n    needs: staging\n    steps: []\n";
        let ran = [("staging", "failure"), ("promote-staging", "skipped")];
        assert_eq!(
            goes(("Deploy", "deploy.yml"), yaml, &ran, &[]),
            (Some(Env::Staging), Reach::Unknown("promote-staging".into()))
        );
    }

    #[test]
    fn a_workflows_name_speaks_only_for_a_job_that_deploys_with_nothing_unsaid() {
        let at = ("Deploy staging", "deploy-staging.yml");
        let (built, failed) = (("build", "success"), ("deploy", "failure"));
        let job = |key: &str, more: &str| format!("  {key}:\n{more}    steps: []\n");
        let of = |jobs: &[String]| format!("jobs:\n{}", jobs.concat());
        let (build, deploy) = (job("build", ""), job("deploy", "    needs: build\n"));
        let two = of(&[build.clone(), deploy.clone()]);
        assert_eq!(goes(at, &two, &[built, failed], &[]), SAFE);
        // The file's name does as well as the workflow's.
        let file_only = ("Ship it", "deploy-staging.yml");
        assert_eq!(goes(file_only, &two, &[built, failed], &[]), SAFE);
        let live = ("Deploy staging", "deploy-production.yml");
        assert_eq!(
            goes(live, &two, &[built, failed], &[]),
            (Some(Env::Production), Reach::Production("deploy".into()))
        );
        // A job that failed and says nothing: that it failed isn't enough.
        let ran = [("build", "failure"), ("deploy", "skipped")];
        let not_build = (None, Reach::Unknown("build".into()));
        assert_eq!(goes(at, &two, &ran, &[]), not_build);
        // Another that runs again and says nothing.
        let after = of(&[
            build.clone(),
            deploy.clone(),
            job("notify", "    needs: deploy\n"),
        ]);
        let ran = [built, failed, ("notify", "success")];
        let not_notify = (None, Reach::Unknown("notify".into()));
        assert_eq!(goes(at, &after, &ran, &[]), not_notify);
        // One that doesn't run again, but names production or hides a place.
        for (key, more) in [
            ("smoke-production", ""),
            ("smoke", "    environment: production\n"),
            ("smoke", "    environment: ${{ inputs.where }}\n"),
            (
                "smoke",
                "    uses: fernway/flows/.github/workflows/smoke.yml@v1\n",
            ),
        ] {
            let beside = of(&[build.clone(), deploy.clone(), job(key, more)]);
            let r = goes(at, &beside, &[built, failed, (key, "success")], &[]);
            assert_eq!(r, (None, Reach::Unknown("deploy".into())), "{key} {more}");
        }
    }

    #[test]
    fn a_workflow_started_by_another_is_found() {
        let yaml = "name: Live\non:\n  workflow_run:\n    workflows: [Deploy]\n    types: [completed]\njobs: {}\n";
        assert_eq!(started_by(yaml, "Deploy"), Starts::Yes("Live".into()));
        assert_eq!(started_by(yaml, "Checks"), Starts::No);
        assert_eq!(started_by(STAGING_THEN, "Deploy"), Starts::No);
        // A file that can't be read may start.
        for bad in [
            "on: [push\n",
            "",
            "on:\n  workflow_run:\n    types: [completed]\n",
        ] {
            assert_eq!(started_by(bad, "Deploy"), Starts::Unread, "{bad}");
        }
    }

    #[test]
    fn a_place_is_known_only_when_every_part_says_it() {
        for (name, env) in [
            ("Deploy staging and production", Some(Env::Production)),
            ("staging", Some(Env::Staging)),
            ("pre-production", Some(Env::Staging)),
            ("pre-prod and prod", Some(Env::Production)),
            ("promote", None),
        ] {
            assert_eq!(strictest_env(name), env, "{name}");
        }
        for (raw, env) in [
            ("staging", Some(Env::Staging)),
            (
                "${{ github.event_name == 'push' && 'staging' || 'preview' }}",
                Some(Env::Staging),
            ),
            (
                "${{ inputs.live && 'production' || 'staging' }}",
                Some(Env::Production),
            ),
            ("${{ inputs.where || 'staging' }}", None),
            ("${{ inputs.live && inputs.where || 'staging' }}", None),
            ("${{ inputs.live && 'staging' }}", None),
            ("${{ inputs.live && 'blue' || 'staging' }}", None),
            ("staging-${{ github.ref_name }}", None),
        ] {
            assert_eq!(written_env(raw), env, "{raw}");
        }
    }
}
