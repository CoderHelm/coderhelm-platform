//! The repro brief, built on the server from the failing job: the jobs
//! API's steps, the workflow at the commit that ran, the failing step's
//! log (focused), the check's annotations and the repository's version
//! files. Pure: the worker reads GitHub and calls [`build`].
//!
//! `${{ }}` is resolved only for `matrix.*`, `env.*` and literals.
//! Anything that touches `secrets.*`, `github.token`, step outputs or the
//! OIDC token makes that step "not reproducible here": a step that needs
//! a secret or GitHub's cloud sign-in is skipped and listed with the
//! reason, never faked. Steps of a workflow the pull request changed are
//! not run unless someone with write access approved the pull request
//! (GitHub's own rule for first-time contributors).

use std::collections::{BTreeMap, BTreeSet};

use regex::Regex;
use serde_json::Value;
use serde_yaml::Value as Yaml;
use std::sync::LazyLock;

use super::api::evidence::{Env, ServiceRef, Skip, SkipWhy};
use super::api::repro::{EarlierStep, Narrow, ReproBrief, ReproStep, Reproducible, ServiceNeed};

/// The most failing tests a brief names.
pub const MAX_TESTS: usize = 20;

/// What the worker read for one failing job.
pub struct JobInput<'a> {
    /// The job from `GET /actions/runs/{id}/jobs` (name, steps, labels,
    /// head_sha).
    pub job: &'a Value,
    /// `.github/workflows/ci.yml`.
    pub workflow_path: &'a str,
    /// The workflow file at the commit that ran.
    pub workflow_yaml: &'a str,
    /// The failing job's log, focused (`focus_failing_log`) and scrubbed.
    pub log: &'a str,
    /// The check's annotations: (path, title, message).
    pub annotations: &'a [(String, String, String)],
    /// The pull request changed `workflow_path`.
    pub workflow_changed: bool,
    /// Someone with write access approved the pull request.
    pub writer_approved: bool,
    /// Version files at the head (`.nvmrc`, `package.json`, `go.mod`...),
    /// path to text, as read.
    pub repo_files: &'a BTreeMap<String, String>,
    /// The infrastructure line CI's log shows, if any.
    pub infra_line: Option<&'a str>,
    /// The team's hidden field names.
    pub hidden_fields: Vec<String>,
}

/// The files [`build`] reads versions from, when they exist.
pub const VERSION_FILES: &[&str] = &[
    ".nvmrc",
    ".node-version",
    ".python-version",
    ".tool-versions",
    "mise.toml",
    "rust-toolchain.toml",
    "go.mod",
    "package.json",
];

fn ystr(v: &Yaml) -> Option<String> {
    match v {
        Yaml::String(s) => Some(s.clone()),
        Yaml::Number(n) => Some(n.to_string()),
        Yaml::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn get<'a>(v: &'a Yaml, k: &str) -> Option<&'a Yaml> {
    v.as_mapping()?.get(Yaml::String(k.into()))
}

fn map_of(v: Option<&Yaml>) -> Vec<(String, String)> {
    v.and_then(Yaml::as_mapping)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| Some((ystr(k)?, ystr(v).unwrap_or_default())))
                .collect()
        })
        .unwrap_or_default()
}

static EXPR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\{\{\s*(.*?)\s*\}\}").expect("expression pattern"));
static SECRET_REF: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"secrets\.([A-Za-z0-9_]+)").expect("secret pattern"));

/// What an unresolved expression needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unresolved {
    Secret(String),
    GithubToken,
    StepOutput,
    Github,
}

impl Unresolved {
    fn why(&self) -> SkipWhy {
        match self {
            Unresolved::Secret(_) => SkipWhy::NeedsSecret,
            Unresolved::GithubToken => SkipWhy::NeedsGithubToken,
            Unresolved::StepOutput => SkipWhy::StepOutput,
            Unresolved::Github => SkipWhy::GithubValue,
        }
    }
}

/// Resolves `${{ }}` in `text`: `matrix.*`, `env.*` and literals only.
/// Answers the text, or what it touched that can't be resolved here.
pub fn resolve(
    text: &str,
    matrix: &BTreeMap<String, String>,
    env: &BTreeMap<String, String>,
) -> Result<String, Vec<Unresolved>> {
    let mut missing = Vec::new();
    let out = EXPR
        .replace_all(text, |c: &regex::Captures| {
            let e = c.get(1).map_or("", |m| m.as_str()).trim();
            if let Some(k) = e.strip_prefix("matrix.") {
                if let Some(v) = matrix.get(k) {
                    return v.clone();
                }
            }
            if let Some(k) = e.strip_prefix("env.") {
                if let Some(v) = env.get(k) {
                    return v.clone();
                }
            }
            if let Some(lit) = literal(e) {
                return lit;
            }
            for m in SECRET_REF.captures_iter(e) {
                let name = m[1].to_string();
                if name == "GITHUB_TOKEN" {
                    missing.push(Unresolved::GithubToken);
                } else {
                    missing.push(Unresolved::Secret(name));
                }
            }
            if e.contains("github.token") {
                missing.push(Unresolved::GithubToken);
            }
            if e.contains("steps.") {
                missing.push(Unresolved::StepOutput);
            }
            if !e.contains("secrets.") && !e.contains("github.token") && !e.contains("steps.") {
                missing.push(Unresolved::Github);
            }
            String::new()
        })
        .into_owned();
    if missing.is_empty() {
        Ok(out)
    } else {
        Err(missing)
    }
}

fn literal(e: &str) -> Option<String> {
    if e.len() >= 2 && e.starts_with('\'') && e.ends_with('\'') {
        return Some(e[1..e.len() - 1].replace("''", "'"));
    }
    if matches!(e, "true" | "false" | "null") || e.parse::<f64>().is_ok() {
        return Some(if e == "null" { String::new() } else { e.into() });
    }
    None
}

/// The job's key in the workflow for the check's name (`test (node 22)`):
/// its `name:` (up to the first expression) or its id, then the matrix
/// values in parentheses.
fn job_key(jobs: &serde_yaml::Mapping, check: &str) -> Option<String> {
    let mut best: Option<String> = None;
    for (k, v) in jobs {
        let Some(id) = ystr(k) else { continue };
        let name = get(v, "name").and_then(ystr).unwrap_or_else(|| id.clone());
        let base = name.split("${{").next().unwrap_or("").trim().to_string();
        if check == name || check == id {
            return Some(id);
        }
        if !base.is_empty()
            && (check.starts_with(&format!("{base} ("))
                || (name.contains("${{") && check.starts_with(&base)))
        {
            best.get_or_insert(id);
        }
    }
    best.or_else(|| {
        (jobs.len() == 1)
            .then(|| jobs.keys().next().and_then(ystr))
            .flatten()
    })
}

/// The matrix values of the check, read from its name: `test (node 22)`
/// has `(22)`, matched to the matrix's keys in order.
fn matrix_of(job: &Yaml, check: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let Some(m) = get(job, "strategy").and_then(|s| get(s, "matrix")) else {
        return out;
    };
    let keys: Vec<String> = m
        .as_mapping()
        .map(|mm| {
            mm.keys()
                .filter_map(ystr)
                .filter(|k| k != "include" && k != "exclude")
                .collect()
        })
        .unwrap_or_default();
    // A `name:` with `${{ matrix.x }}` in it: read the values where the
    // expressions are.
    if let Some(name) = get(job, "name")
        .and_then(ystr)
        .filter(|n| n.contains("${{"))
    {
        let mut pat = String::from("^");
        let mut names = Vec::new();
        let mut rest = name.as_str();
        while let Some(m) = EXPR.find(rest) {
            pat.push_str(&regex::escape(&rest[..m.start()]));
            let e = EXPR
                .captures(m.as_str())
                .and_then(|c| c.get(1).map(|x| x.as_str().trim().to_string()))
                .unwrap_or_default();
            names.push(e.strip_prefix("matrix.").map(str::to_string));
            pat.push_str("(.+?)");
            rest = &rest[m.end()..];
        }
        pat.push_str(&regex::escape(rest));
        pat.push('$');
        if let Some(c) = Regex::new(&pat).ok().and_then(|re| re.captures(check)) {
            for (i, n) in names.iter().enumerate() {
                if let (Some(n), Some(v)) = (n, c.get(i + 1)) {
                    out.insert(n.clone(), v.as_str().to_string());
                }
            }
        }
        return out;
    }
    let inner = check
        .rfind('(')
        .and_then(|a| check[a + 1..].strip_suffix(')'))
        .unwrap_or("");
    let values: Vec<&str> = inner.split(", ").filter(|v| !v.is_empty()).collect();
    if values.len() == keys.len() {
        for (k, v) in keys.into_iter().zip(values) {
            out.insert(k, v.to_string());
        }
    } else if keys.len() == 1 && !inner.is_empty() {
        out.insert(keys[0].clone(), inner.to_string());
    }
    out
}

/// The name GitHub shows for a step.
fn shown_name(step: &Yaml) -> String {
    if let Some(n) = get(step, "name").and_then(ystr) {
        return n;
    }
    if let Some(r) = get(step, "run").and_then(ystr) {
        return format!("Run {}", r.lines().next().unwrap_or("").trim());
    }
    if let Some(u) = get(step, "uses").and_then(ystr) {
        return format!("Run {u}");
    }
    String::new()
}

const OIDC_ACTIONS: &[&str] = &[
    "aws-actions/configure-aws-credentials",
    "google-github-actions/auth",
    "azure/login",
];

fn wants_oidc(v: &Yaml) -> bool {
    get(v, "permissions")
        .and_then(|p| get(p, "id-token"))
        .and_then(ystr)
        .is_some_and(|s| s == "write")
}

/// A service's name for people (`Postgres` for `postgres:16`).
pub fn service_label(name: &str, image: &str) -> String {
    let img = image
        .rsplit('/')
        .next()
        .unwrap_or(image)
        .split([':', '@'])
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    match img.as_str() {
        "postgres" | "postgis" => "Postgres".into(),
        "redis" | "valkey" => "Redis".into(),
        "mysql" => "MySQL".into(),
        "mariadb" => "MariaDB".into(),
        "mongo" | "mongodb" => "MongoDB".into(),
        "elasticsearch" | "opensearch" => "a search service".into(),
        "localstack" => "LocalStack".into(),
        _ if !name.is_empty() => name.to_string(),
        _ => img,
    }
}

/// The sentence for a job that needs services the machine can't start
/// (local services are off for the repo there, or no engine runs).
pub fn services_line(services: &[ServiceNeed]) -> String {
    let mut names: Vec<String> = Vec::new();
    for s in services {
        let l = service_label(&s.name, &s.image);
        if !names.contains(&l) {
            names.push(l);
        }
    }
    let what = match names.len() {
        0 => "services".to_string(),
        1 => names[0].clone(),
        _ => {
            let last = names.pop().unwrap_or_default();
            format!("{} and {last}", names.join(", "))
        }
    };
    format!("This job needs {what}, and local services are off for this repo on this machine")
}

/// Builds the brief.
pub fn build(i: &JobInput<'_>) -> ReproBrief {
    let check = i.job["name"].as_str().unwrap_or("").to_string();
    let mut b = ReproBrief {
        check: check.clone(),
        workflow: i.workflow_path.to_string(),
        head_sha: i.job["head_sha"].as_str().unwrap_or("").to_string(),
        workflow_changed: i.workflow_changed,
        infra_line: i.infra_line.unwrap_or("").to_string(),
        hidden_fields: i.hidden_fields.clone(),
        ..Default::default()
    };
    b.runs_on = i.job["labels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| l.as_str().map(str::to_string))
        .collect();
    b.failing_tests = failing_tests(i.annotations, i.log);
    b.ci_env = ci_env(i.log, &b.runs_on);

    let doc: Yaml = serde_yaml::from_str(i.workflow_yaml).unwrap_or(Yaml::Null);
    let jobs = get(&doc, "jobs").and_then(Yaml::as_mapping);
    let Some((key, job)) = jobs.and_then(|j| {
        let k = job_key(j, &check)?;
        Some((k.clone(), j.get(Yaml::String(k))?.clone()))
    }) else {
        b.cannot = "the job wasn't found in its workflow file".into();
        return b;
    };
    b.job = key;
    b.matrix = matrix_of(&job, &check);
    if b.runs_on.is_empty() {
        match get(&job, "runs-on") {
            Some(Yaml::Sequence(s)) => b.runs_on = s.iter().filter_map(ystr).collect(),
            Some(v) => b.runs_on = ystr(v).into_iter().collect(),
            None => {}
        }
    }
    b.container = match get(&job, "container") {
        Some(Yaml::String(s)) => Some(s.clone()),
        Some(v) => get(v, "image").and_then(ystr),
        None => None,
    };
    for (name, v) in get(&job, "services")
        .and_then(Yaml::as_mapping)
        .into_iter()
        .flatten()
    {
        let image = match v {
            Yaml::String(s) => s.clone(),
            other => get(other, "image").and_then(ystr).unwrap_or_default(),
        };
        let mut env = BTreeMap::new();
        let mut secret_env = Vec::new();
        for (k, val) in map_of(get(v, "env")) {
            match resolve(&val, &b.matrix, &BTreeMap::new()) {
                Ok(lit) => {
                    env.insert(k, lit);
                }
                Err(_) => secret_env.push(k),
            }
        }
        let ports: Vec<String> = match get(v, "ports") {
            Some(Yaml::Sequence(s)) => s
                .iter()
                .filter_map(|p| ystr(p).or_else(|| p.as_u64().map(|n| n.to_string())))
                .collect(),
            _ => vec![],
        };
        b.services.push(ServiceNeed {
            name: ystr(name).unwrap_or_default(),
            image: resolve(&image, &b.matrix, &BTreeMap::new()).unwrap_or(image),
            env,
            secret_env,
            ports,
            options: get(v, "options").and_then(ystr).unwrap_or_default(),
        });
    }
    b.ci_env.services = b
        .services
        .iter()
        .map(|s| ServiceRef {
            name: s.name.clone(),
            image: s.image.clone(),
        })
        .collect();
    b.needs.oidc = wants_oidc(&doc) || wants_oidc(&job);

    // The env each step sees: the workflow's, the job's, then the step's.
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    let mut env_needs: Vec<(String, Vec<Unresolved>)> = Vec::new();
    let add_env = |pairs: Vec<(String, String)>,
                   env: &mut BTreeMap<String, String>,
                   needs: &mut Vec<(String, Vec<Unresolved>)>| {
        for (k, v) in pairs {
            match resolve(&v, &b.matrix, env) {
                Ok(val) => {
                    env.insert(k, val);
                }
                Err(m) => {
                    env.remove(&k);
                    needs.push((k, m));
                }
            }
        }
    };
    add_env(map_of(get(&doc, "env")), &mut env, &mut env_needs);
    add_env(map_of(get(&job, "env")), &mut env, &mut env_needs);
    if let Some(tz) = env.get("TZ") {
        b.ci_env.tz = tz.clone();
    }

    let shell_default = get(&job, "defaults")
        .or_else(|| get(&doc, "defaults"))
        .and_then(|d| get(d, "run"))
        .and_then(|r| get(r, "shell"))
        .and_then(ystr);
    let wd_default = get(&job, "defaults")
        .or_else(|| get(&doc, "defaults"))
        .and_then(|d| get(d, "run"))
        .and_then(|r| get(r, "working-directory"))
        .and_then(ystr);

    let steps: Vec<Yaml> = get(&job, "steps")
        .and_then(Yaml::as_sequence)
        .cloned()
        .unwrap_or_default();
    let failed_name = i.job["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| {
            matches!(
                s["conclusion"].as_str().unwrap_or(""),
                "failure" | "timed_out" | "cancelled"
            )
        })
        .and_then(|s| s["name"].as_str())
        .unwrap_or("")
        .to_string();
    let failing_idx = steps.iter().position(|s| shown_name(s) == failed_name);

    let mut secrets: BTreeSet<String> = BTreeSet::new();
    let mut job_level_needs: Vec<Unresolved> = Vec::new();
    for (_, m) in &env_needs {
        job_level_needs.extend(m.iter().cloned());
    }

    for (idx, step) in steps.iter().enumerate() {
        let name = shown_name(step);
        let uses = get(step, "uses").and_then(ystr).unwrap_or_default();
        let run = get(step, "run").and_then(ystr).unwrap_or_default();
        let mut step_env = env.clone();
        let mut needs: Vec<Unresolved> = Vec::new();
        for (k, v) in map_of(get(step, "env")) {
            match resolve(&v, &b.matrix, &step_env) {
                Ok(val) => {
                    step_env.insert(k, val);
                }
                Err(m) => needs.extend(m),
            }
        }
        let with = map_of(get(step, "with"));
        for (_, v) in &with {
            if let Err(m) = resolve(v, &b.matrix, &step_env) {
                needs.extend(m);
            }
        }
        let resolved_run = match resolve(&run, &b.matrix, &step_env) {
            Ok(r) => r,
            Err(m) => {
                needs.extend(m);
                run.clone()
            }
        };
        // `$GITHUB_TOKEN`, `${{ github.token }}` in plain shell, and the
        // token's env name count too.
        if run.contains("GITHUB_TOKEN") || step_env.contains_key("GITHUB_TOKEN") {
            needs.push(Unresolved::GithubToken);
        }
        for n in &needs {
            match n {
                Unresolved::Secret(s) => {
                    secrets.insert(s.clone());
                }
                Unresolved::GithubToken => b.needs.github_token = true,
                _ => {}
            }
        }
        let oidc_step = OIDC_ACTIONS.iter().any(|a| uses.starts_with(a));
        if oidc_step {
            b.needs.oidc = true;
        }
        let names_of = |needs: &[Unresolved]| -> Vec<String> {
            needs
                .iter()
                .filter_map(|n| match n {
                    Unresolved::Secret(s) => Some(s.clone()),
                    Unresolved::GithubToken => Some("GITHUB_TOKEN".into()),
                    _ => None,
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        };
        if Some(idx) == failing_idx {
            let mut all = needs.clone();
            all.extend(job_level_needs.iter().cloned());
            let shell = get(step, "shell")
                .and_then(ystr)
                .or(shell_default.clone())
                .unwrap_or_else(|| "bash -e {0}".into());
            let mut env_names: Vec<String> = step_env.keys().cloned().collect();
            env_names.extend(env_needs.iter().map(|(k, _)| k.clone()));
            env_names.sort();
            env_names.dedup();
            b.failing_step = Some(ReproStep {
                name: name.clone(),
                run: resolved_run.clone(),
                shell: shell.clone(),
                working_directory: get(step, "working-directory")
                    .and_then(ystr)
                    .or(wd_default.clone())
                    .unwrap_or_else(|| ".".into()),
                env_names,
                env: step_env
                    .iter()
                    .filter(|(k, v)| {
                        !k.eq_ignore_ascii_case("GITHUB_TOKEN")
                            && crate::local_runs::api::scan::text_hit(v).is_none()
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            });
            if !uses.is_empty() {
                b.cannot =
                    format!("the failing step is an action ({uses}), which the runner doesn't run");
            } else if oidc_step || (b.needs.oidc && run.contains("ACTIONS_ID_TOKEN")) {
                b.cannot = "it signs in to a cloud account with GitHub's OIDC token".into();
                b.skipped.push(Skip {
                    step: name.clone(),
                    why: SkipWhy::NeedsOidc,
                    names: vec![],
                });
            } else if let Some(first) = all.first() {
                b.cannot = match first {
                    Unresolved::Secret(_) => {
                        let n = names_of(&all);
                        format!(
                            "it needs {}",
                            n.iter()
                                .map(|s| format!("secrets.{s}"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    }
                    Unresolved::GithubToken => "it needs GitHub's token".into(),
                    Unresolved::StepOutput => "it reads another step's outputs".into(),
                    Unresolved::Github => "it reads a value only GitHub knows".into(),
                };
                b.skipped.push(Skip {
                    step: name.clone(),
                    why: first.why(),
                    names: names_of(&all),
                });
            } else if !matches!(
                shell.split_whitespace().next().unwrap_or("bash"),
                "bash" | "sh"
            ) {
                b.cannot = format!(
                    "the step's shell is {}, which the runner doesn't run",
                    shell.split_whitespace().next().unwrap_or("")
                );
                b.skipped.push(Skip {
                    step: name.clone(),
                    why: SkipWhy::Shell,
                    names: vec![],
                });
            }
            continue;
        }
        if failing_idx.is_none_or(|f| idx < f) {
            b.earlier_steps.push(EarlierStep {
                name: get(step, "name").and_then(ystr).unwrap_or_default(),
                uses: uses.clone(),
                run: resolved_run.clone(),
                with: with.iter().cloned().collect(),
            });
        }
        let why = if oidc_step {
            Some(SkipWhy::NeedsOidc)
        } else {
            needs.first().map(Unresolved::why)
        };
        if let Some(why) = why {
            b.skipped.push(Skip {
                step: name.clone(),
                why,
                names: names_of(&needs),
            });
        }
    }
    b.needs.secrets = secrets.into_iter().collect();

    if failing_idx.is_none() && b.cannot.is_empty() {
        b.cannot = "the failing step wasn't found in the workflow".into();
    }
    let os = b.runs_on.join(" ").to_ascii_lowercase();
    if os.contains("windows") {
        b.cannot = "the job runs on Windows".into();
        b.skipped.push(Skip {
            step: b.check.clone(),
            why: SkipWhy::OtherOs,
            names: vec![],
        });
    }
    if b.workflow_changed && !i.writer_approved {
        b.cannot = "this pull request changed the workflow, and nobody with write access has approved it yet".into();
        b.skipped.insert(
            0,
            Skip {
                step: b.headline(),
                why: SkipWhy::ChangedWorkflow,
                names: vec![],
            },
        );
    }
    // A job's services run on the machine when its person turned local
    // services on there; the runner says so when they didn't.
    b.reproducible = if !b.cannot.is_empty() {
        Reproducible::No
    } else if b.skipped.is_empty() {
        Reproducible::Yes
    } else {
        Reproducible::Partly
    };
    // When the failing step can't run, an earlier build step that needs
    // nothing secret still can ("build without deploying").
    if b.reproducible == Reproducible::No && b.services.is_empty() && !b.workflow_changed {
        b.instead = b
            .earlier_steps
            .iter()
            .rev()
            .find(|s| {
                s.uses.is_empty()
                    && !s.run.is_empty()
                    && !s.run.contains('\n')
                    && s.run.to_ascii_lowercase().contains("build")
                    && !b.skipped.iter().any(|k| k.step == s.name)
            })
            .map(|s| s.run.clone())
            .unwrap_or_default();
    }
    b.tool_versions = tool_versions(&b.earlier_steps, i.repo_files);
    if b.reproducible != Reproducible::No {
        b.narrow = narrow(&b, i.log, i.repo_files);
    }
    b
}

fn strip_ts(line: &str) -> &str {
    // `2026-12-15T12:18:01.1234567Z ` before each line of a job log.
    let l = line.trim_end_matches('\r');
    if l.len() > 29 && l.as_bytes().get(4) == Some(&b'-') && l.as_bytes().get(10) == Some(&b'T') {
        if let Some(sp) = l.find(' ') {
            if sp <= 34 {
                return &l[sp + 1..];
            }
        }
    }
    l
}

static VITEST_FAIL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\s*(?:FAIL|×|✗)\s+(\S+\.(?:test|spec)\.[cm]?[jt]sx?)\s+>\s+(.+?)\s*(?:\d+ms)?$")
        .expect("vitest pattern")
});
static JEST_FILE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\s*FAIL\s+(\S+\.(?:test|spec)\.[cm]?[jt]sx?)\s*(?:\(.*\))?$").expect("jest file")
});
static JEST_TEST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*●\s+(.+?)\s*$").expect("jest test"));
static PYTEST: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:FAILED|ERROR)\s+(\S+\.py::\S+?)(?:\s+-\s+.*)?$").expect("pytest pattern")
});
static GO_TEST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*--- FAIL: (\S+)").expect("go pattern"));
static CARGO_TEST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^test (\S+) \.\.\. FAILED$").expect("cargo pattern"));
static RSPEC: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^rspec (\./\S+:\d+)").expect("rspec pattern"));

/// Which runner a failing test name came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Runner {
    Vitest,
    Jest,
    Pytest,
    Go,
    Cargo,
    Rspec,
}

/// Failing test names from a job's log, with the runner that printed
/// each: vitest, jest, pytest, go test, cargo test and rspec.
pub fn tests_in_log(log: &str) -> Vec<(Runner, String)> {
    let mut out: Vec<(Runner, String)> = Vec::new();
    let mut jest_file = String::new();
    let vitest = log.contains("vitest") || log.contains(" RUN  v");
    for raw in log.lines() {
        let l = strip_ts(raw).trim_start_matches("##[error]");
        let mut push = |r: Runner, name: String| {
            if !out.iter().any(|(_, n)| *n == name) {
                out.push((r, name));
            }
        };
        if let Some(c) = VITEST_FAIL.captures(l) {
            let r = if vitest { Runner::Vitest } else { Runner::Jest };
            push(r, format!("{} > {}", &c[1], c[2].trim()));
        } else if let Some(c) = JEST_FILE.captures(l) {
            jest_file = c[1].to_string();
        } else if let Some(c) = JEST_TEST.captures(l) {
            if !jest_file.is_empty() && !c[1].starts_with("Console") {
                push(Runner::Jest, format!("{} > {}", jest_file, c[1].trim()));
            }
        } else if let Some(c) = PYTEST.captures(l.trim()) {
            push(Runner::Pytest, c[1].to_string());
        } else if let Some(c) = GO_TEST.captures(l) {
            push(Runner::Go, c[1].to_string());
        } else if let Some(c) = CARGO_TEST.captures(l.trim()) {
            push(Runner::Cargo, c[1].to_string());
        } else if let Some(c) = RSPEC.captures(l.trim()) {
            push(Runner::Rspec, c[1].to_string());
        }
    }
    out
}

/// The failing tests: the check's annotations first (those on test
/// files), then the log.
pub fn failing_tests(annotations: &[(String, String, String)], log: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (path, title, _) in annotations {
        let p = path.to_ascii_lowercase();
        let is_test = p.contains(".test.")
            || p.contains(".spec.")
            || p.contains("_test.")
            || p.contains("/test_")
            || p.starts_with("test_")
            || p.contains("_spec.");
        if is_test && !title.trim().is_empty() {
            let name = format!("{path} > {}", title.trim());
            if !out.contains(&name) {
                out.push(name);
            }
        }
    }
    for (_, n) in tests_in_log(log) {
        if !out.contains(&n) {
            out.push(n);
        }
    }
    out.truncate(MAX_TESTS);
    out
}

/// The package manager a step runs (`pnpm test` is pnpm), or the
/// repository's `packageManager`.
fn package_manager(run: &str, files: &BTreeMap<String, String>) -> String {
    let first = run.split_whitespace().next().unwrap_or("");
    if matches!(first, "pnpm" | "yarn" | "bun" | "npm") {
        return first.to_string();
    }
    files
        .get("package.json")
        .and_then(|p| serde_json::from_str::<Value>(p).ok())
        .and_then(|v| v["packageManager"].as_str().map(str::to_string))
        .and_then(|pm| pm.split('@').next().map(str::to_string))
        .filter(|pm| matches!(pm.as_str(), "pnpm" | "yarn" | "bun" | "npm"))
        .unwrap_or_else(|| "npm".into())
}

fn js_argv(pm: &str, tool: &str, file: &str) -> Vec<String> {
    let mut a: Vec<String> = if pm == "npm" {
        vec!["npx".into(), tool.into()]
    } else {
        vec![pm.into(), tool.into()]
    };
    if tool == "vitest" {
        a.push("run".into());
    }
    a.push(file.into());
    a
}

/// The words before `pytest` in the step (`poetry run`, `uv run`,
/// `python -m`), when they are plain words.
fn pytest_prefix(run: &str) -> Vec<String> {
    for line in run.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        if let Some(p) = words.iter().position(|w| *w == "pytest") {
            let pre: Vec<String> = words[..p].iter().map(|w| w.to_string()).collect();
            let plain = pre.iter().all(|w| {
                w.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
            });
            if plain && pre.len() <= 3 {
                let mut v = pre;
                v.push("pytest".into());
                return v;
            }
        }
    }
    vec!["python".into(), "-m".into(), "pytest".into()]
}

/// Narrower commands for the failing tests.
fn narrow(b: &ReproBrief, log: &str, files: &BTreeMap<String, String>) -> Vec<Narrow> {
    let run = b
        .failing_step
        .as_ref()
        .map(|s| s.run.clone())
        .unwrap_or_default();
    let pm = package_manager(&run, files);
    let mut out = Vec::new();
    let runners: BTreeMap<String, Runner> =
        tests_in_log(log).into_iter().map(|(r, n)| (n, r)).collect();
    let vitest = log.contains("vitest") || run.contains("vitest");
    for t in &b.failing_tests {
        let runner = runners.get(t).copied().or_else(|| {
            if t.contains(" > ") {
                Some(if vitest { Runner::Vitest } else { Runner::Jest })
            } else {
                None
            }
        });
        let file = t.split(" > ").next().unwrap_or("").to_string();
        let argv = match runner {
            Some(Runner::Vitest) => js_argv(&pm, "vitest", &file),
            Some(Runner::Jest) => js_argv(&pm, "jest", &file),
            Some(Runner::Pytest) => {
                let mut a = pytest_prefix(&run);
                a.push(t.clone());
                a
            }
            Some(Runner::Go) => vec![
                "go".into(),
                "test".into(),
                "-run".into(),
                format!("^{t}$"),
                "./...".into(),
            ],
            Some(Runner::Cargo) => vec![
                "cargo".into(),
                "test".into(),
                t.clone(),
                "--".into(),
                "--exact".into(),
            ],
            Some(Runner::Rspec) => {
                if run.contains("bundle exec") {
                    vec!["bundle".into(), "exec".into(), "rspec".into(), t.clone()]
                } else {
                    vec!["rspec".into(), t.clone()]
                }
            }
            None => continue,
        };
        // Every word is plain: no shell, no flags that run code.
        if argv
            .iter()
            .any(|a| a.starts_with("--eval") || a.contains('\n'))
        {
            continue;
        }
        out.push(Narrow {
            test: t.clone(),
            argv,
        });
    }
    out
}

/// What CI picks for each tool, and from where (`from .nvmrc: 22.11.0`).
pub fn tool_versions(
    earlier: &[EarlierStep],
    files: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let setups = [
        (
            "actions/setup-node",
            "node",
            "node-version",
            "node-version-file",
        ),
        (
            "actions/setup-python",
            "python",
            "python-version",
            "python-version-file",
        ),
        ("actions/setup-go", "go", "go-version", "go-version-file"),
        (
            "actions/setup-java",
            "java",
            "java-version",
            "java-version-file",
        ),
        ("ruby/setup-ruby", "ruby", "ruby-version", ""),
    ];
    for s in earlier {
        for (action, tool, key, file_key) in setups {
            if !s.uses.starts_with(action) {
                continue;
            }
            if let Some(v) = s.with.get(key).filter(|v| !v.is_empty()) {
                out.insert(tool.to_string(), format!("the job: {v}"));
            } else if let Some(f) = s.with.get(file_key).filter(|f| !f.is_empty()) {
                let f = f.trim_start_matches("./").to_string();
                let v = files.get(&f).and_then(|t| version_from_file(&f, tool, t));
                out.insert(
                    tool.to_string(),
                    match v {
                        Some(v) => format!("from {f}: {v}"),
                        None => format!("from {f}"),
                    },
                );
            }
        }
        if s.uses.starts_with("dtolnay/rust-toolchain") {
            let v = s
                .with
                .get("toolchain")
                .cloned()
                .or_else(|| s.uses.split('@').nth(1).map(str::to_string))
                .unwrap_or_default();
            out.insert("rust".into(), format!("the job: {v}"));
        }
    }
    if let Some(pm) = files
        .get("package.json")
        .and_then(|p| serde_json::from_str::<Value>(p).ok())
        .and_then(|v| v["packageManager"].as_str().map(str::to_string))
    {
        if let Some((tool, v)) = pm.split_once('@') {
            let v = v.split('+').next().unwrap_or(v);
            out.insert(tool.to_string(), format!("packageManager: {tool}@{v}"));
        }
    }
    if let Some(t) = files.get("rust-toolchain.toml") {
        if let Some(v) = version_from_file("rust-toolchain.toml", "rust", t) {
            out.entry("rust".into())
                .or_insert(format!("from rust-toolchain.toml: {v}"));
        }
    }
    if let Some(t) = files.get("go.mod") {
        if let Some(v) = version_from_file("go.mod", "go", t) {
            out.entry("go".into())
                .or_insert(format!("from go.mod: {v}"));
        }
    }
    out
}

/// A tool's version from one of the version files (shared with the
/// runner, which reads the same files in its worktree).
pub use super::api::repro::version_from_file;

/// CI's environment as its log says: the runner image and the versions
/// the setup actions put on the path.
pub fn ci_env(log: &str, runs_on: &[String]) -> Env {
    let mut e = Env {
        tz: "UTC".into(),
        arch: "x64".into(),
        ..Default::default()
    };
    let labels = runs_on.join(" ").to_ascii_lowercase();
    if labels.contains("arm") {
        e.arch = "arm64".into();
    }
    let mut lines = log.lines().map(strip_ts).peekable();
    while let Some(l) = lines.next() {
        let t = l.trim();
        if let Some(img) = t.strip_prefix("Image: ") {
            e.os = img.trim().to_string();
        } else if let Some(os) = t.strip_prefix("Operating System") {
            if e.os.is_empty() {
                if let Some(next) = lines.peek() {
                    e.os = next.trim().to_string();
                }
            }
            let _ = os;
        }
        static NODE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"hostedtoolcache/(node|Python|go|Ruby)/(\d+\.\d+\.\d+)").expect("toolcache")
        });
        if let Some(c) = NODE.captures(t) {
            let tool = match &c[1] {
                "Python" => "python",
                "Ruby" => "ruby",
                other => other,
            };
            e.tools.entry(tool.to_string()).or_insert(c[2].to_string());
        }
    }
    if e.os.is_empty() {
        e.os = if labels.contains("ubuntu") {
            "Ubuntu".into()
        } else if labels.contains("macos") {
            "macOS".into()
        } else {
            runs_on.first().cloned().unwrap_or_default()
        };
    }
    e
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const WORKFLOW: &str = r#"
name: CI
on: pull_request
env:
  CI: "true"
jobs:
  test:
    name: test (node ${{ matrix.node }})
    runs-on: ubuntu-latest
    strategy:
      matrix:
        node: [20, 22]
    env:
      DATABASE_URL: postgres://postgres:postgres@localhost:5432/test
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version-file: .nvmrc
      - run: pnpm install --frozen-lockfile
      - name: Run unit tests
        run: pnpm test --reporter ${{ env.REPORTER }} --shard ${{ matrix.node }}
        env:
          REPORTER: default
      - name: Deploy preview
        run: pnpm deploy
        env:
          VERCEL_TOKEN: ${{ secrets.VERCEL_TOKEN }}
  preview-deploy:
    runs-on: ubuntu-latest
    permissions:
      id-token: write
      contents: read
    steps:
      - uses: actions/checkout@v4
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/deploy
      - name: Build
        run: pnpm build
      - name: Deploy
        run: pnpm vercel deploy --token ${{ secrets.VERCEL_TOKEN }}
  e2e:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:16
        env:
          POSTGRES_PASSWORD: postgres
          LICENSE_KEY: ${{ secrets.LICENSE_KEY }}
        ports: ["5432:5432"]
        options: --health-cmd pg_isready --health-interval 5s
      redis:
        image: redis:7
    steps:
      - uses: actions/checkout@v4
      - name: End to end
        run: pnpm e2e
"#;

    fn job(name: &str, failed_step: &str) -> Value {
        json!({
            "name": name,
            "head_sha": "4be19c2aa1b2c3d4e5f60718293a4b5c6d7e8f90",
            "labels": ["ubuntu-latest"],
            "steps": [
                {"name": "Set up job", "conclusion": "success"},
                {"name": failed_step, "conclusion": "failure"},
                {"name": "Complete job", "conclusion": "success"},
            ]
        })
    }

    const LOG: &str = "2026-12-15T12:18:01.0000000Z Current runner version: '2.321.0'\n\
2026-12-15T12:18:01.0000000Z Runner Image\n\
2026-12-15T12:18:01.0000000Z   Image: ubuntu-24.04\n\
2026-12-15T12:18:02.0000000Z Found in cache @ /opt/hostedtoolcache/node/22.12.0/x64\n\
2026-12-15T12:18:30.0000000Z  RUN  v2.1.8 /home/runner/work/web/web\n\
2026-12-15T12:18:31.0000000Z  FAIL  web/src/cart/SaveForLater.test.tsx > restores the gift note\n\
2026-12-15T12:18:31.0000000Z AssertionError: expected undefined to be 'Happy birthday'\n\
2026-12-15T12:18:31.0000000Z ##[error]Process completed with exit code 1.\n";

    fn files() -> BTreeMap<String, String> {
        [
            (".nvmrc".to_string(), "22.11.0\n".to_string()),
            (
                "package.json".to_string(),
                r#"{"name":"web","packageManager":"pnpm@9.12.3"}"#.to_string(),
            ),
        ]
        .into()
    }

    fn input<'a>(
        job: &'a Value,
        files: &'a BTreeMap<String, String>,
        log: &'a str,
    ) -> JobInput<'a> {
        JobInput {
            job,
            workflow_path: ".github/workflows/ci.yml",
            workflow_yaml: WORKFLOW,
            log,
            annotations: &[],
            workflow_changed: false,
            writer_approved: false,
            repo_files: files,
            infra_line: None,
            hidden_fields: vec![],
        }
    }

    #[test]
    fn a_matrix_test_job_is_reproducible_in_part() {
        let j = job("test (node 22)", "Run unit tests");
        let f = files();
        let b = build(&input(&j, &f, LOG));
        assert_eq!(b.job, "test");
        assert_eq!(b.matrix.get("node").map(String::as_str), Some("22"));
        let step = b.failing_step.as_ref().unwrap();
        assert_eq!(step.name, "Run unit tests");
        // matrix.* and env.* are resolved; nothing else.
        assert_eq!(step.run, "pnpm test --reporter default --shard 22");
        assert!(step.env_names.contains(&"DATABASE_URL".to_string()));
        assert_eq!(step.env.get("CI").map(String::as_str), Some("true"));
        // The deploy step needs a secret: skipped, named, never valued.
        assert_eq!(b.needs.secrets, vec!["VERCEL_TOKEN".to_string()]);
        let skip = b
            .skipped
            .iter()
            .find(|s| s.step == "Deploy preview")
            .unwrap();
        assert_eq!(skip.why, SkipWhy::NeedsSecret);
        assert_eq!(b.reproducible, Reproducible::Partly);
        assert_eq!(
            b.failing_tests,
            vec!["web/src/cart/SaveForLater.test.tsx > restores the gift note".to_string()]
        );
        assert_eq!(
            b.narrow[0].argv,
            vec![
                "pnpm",
                "vitest",
                "run",
                "web/src/cart/SaveForLater.test.tsx"
            ]
        );
        assert_eq!(
            b.tool_versions.get("node").map(String::as_str),
            Some("from .nvmrc: 22.11.0")
        );
        assert_eq!(
            b.tool_versions.get("pnpm").map(String::as_str),
            Some("packageManager: pnpm@9.12.3")
        );
        assert_eq!(b.ci_env.os, "ubuntu-24.04");
        assert_eq!(b.ci_env.tz, "UTC");
        assert_eq!(
            b.ci_env.tools.get("node").map(String::as_str),
            Some("22.12.0")
        );
        assert!(b.cannot.is_empty());
        // No secret value anywhere in the brief.
        assert!(!serde_json::to_string(&b).unwrap().contains("${{ secrets"));
    }

    #[test]
    fn a_deploy_job_with_secrets_and_oidc_is_worked_from_the_log() {
        let j = job("preview-deploy", "Deploy");
        let f = files();
        let b = build(&input(&j, &f, ""));
        assert_eq!(b.reproducible, Reproducible::No);
        assert!(b.needs.oidc);
        assert_eq!(b.needs.secrets, vec!["VERCEL_TOKEN".to_string()]);
        assert_eq!(b.cannot, "it needs secrets.VERCEL_TOKEN");
        assert!(b.skipped.iter().any(|s| s.why == SkipWhy::NeedsOidc
            && s.step == "Run aws-actions/configure-aws-credentials@v4"));
        // The build step needs nothing secret: it runs instead.
        assert_eq!(b.instead, "pnpm build");
        assert!(b.narrow.is_empty());
    }

    #[test]
    fn a_job_with_services_runs_with_local_services() {
        let j = job("e2e", "End to end");
        let f = files();
        let b = build(&input(&j, &f, ""));
        assert_eq!(b.services.len(), 2);
        assert_eq!(b.reproducible, Reproducible::Yes);
        assert!(b.cannot.is_empty());
        assert!(!b.skipped.iter().any(|s| s.why == SkipWhy::NeedsServices));
        assert_eq!(b.ci_env.services[0].image, "postgres:16");
        // Literal env goes to the service; a secret is a name only.
        let pg = &b.services[0];
        assert_eq!(
            pg.env.get("POSTGRES_PASSWORD").map(String::as_str),
            Some("postgres")
        );
        assert_eq!(pg.secret_env, vec!["LICENSE_KEY".to_string()]);
        assert_eq!(pg.ports, vec!["5432:5432".to_string()]);
        assert!(pg.options.contains("--health-cmd"));
        assert_eq!(
            services_line(&b.services),
            "This job needs Postgres and Redis, and local services are off for this repo on this machine"
        );
    }

    #[test]
    fn a_changed_workflow_needs_a_writers_approval() {
        let j = job("test (node 22)", "Run unit tests");
        let f = files();
        let mut i = input(&j, &f, LOG);
        i.workflow_changed = true;
        let b = build(&i);
        assert_eq!(b.reproducible, Reproducible::No);
        assert_eq!(b.skipped[0].why, SkipWhy::ChangedWorkflow);
        assert!(b.workflow_changed);
        i.writer_approved = true;
        let b = build(&i);
        assert_ne!(b.reproducible, Reproducible::No);
    }

    #[test]
    fn expressions_resolve_only_matrix_env_and_literals() {
        let m: BTreeMap<String, String> = [("node".to_string(), "22".to_string())].into();
        let e: BTreeMap<String, String> = [("MODE".to_string(), "ci".to_string())].into();
        assert_eq!(
            resolve(
                "v${{ matrix.node }} ${{ env.MODE }} ${{ 'x' }} ${{ true }}",
                &m,
                &e
            )
            .unwrap(),
            "v22 ci x true"
        );
        assert_eq!(
            resolve("${{ secrets.NPM_TOKEN }}", &m, &e).unwrap_err(),
            vec![Unresolved::Secret("NPM_TOKEN".into())]
        );
        assert_eq!(
            resolve("${{ github.token }}", &m, &e).unwrap_err(),
            vec![Unresolved::GithubToken]
        );
        assert_eq!(
            resolve("${{ steps.build.outputs.dir }}", &m, &e).unwrap_err(),
            vec![Unresolved::StepOutput]
        );
        assert_eq!(
            resolve("${{ github.event.pull_request.number }}", &m, &e).unwrap_err(),
            vec![Unresolved::Github]
        );
        assert!(resolve("${{ matrix.os }}", &m, &e).is_err());
    }

    #[test]
    fn test_names_per_runner() {
        let log = "\
 FAIL  src/cart.test.ts\n  ● CartPage › keeps the note\n\
FAILED tests/test_cart.py::test_gift_note - AssertionError: x\n\
--- FAIL: TestGiftNote (0.00s)\n\
test cart::tests::gift_note ... FAILED\n\
rspec ./spec/models/cart_spec.rb:12 # Cart keeps the note\n";
        let t = tests_in_log(log);
        let names: Vec<&str> = t.iter().map(|(_, n)| n.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "src/cart.test.ts > CartPage › keeps the note",
                "tests/test_cart.py::test_gift_note",
                "TestGiftNote",
                "cart::tests::gift_note",
                "./spec/models/cart_spec.rb:12",
            ]
        );
        assert_eq!(t[0].0, Runner::Jest);
        assert_eq!(t[1].0, Runner::Pytest);
        assert_eq!(t[2].0, Runner::Go);
        assert_eq!(t[3].0, Runner::Cargo);
        assert_eq!(t[4].0, Runner::Rspec);
        let v = tests_in_log(LOG);
        assert_eq!(v[0].0, Runner::Vitest);
    }

    #[test]
    fn annotations_name_tests_first() {
        let a = vec![
            (
                "web/src/cart/SaveForLater.test.tsx".to_string(),
                "restores the gift note".to_string(),
                "expected".to_string(),
            ),
            ("README.md".to_string(), "lint".to_string(), "x".to_string()),
        ];
        assert_eq!(
            failing_tests(&a, ""),
            vec!["web/src/cart/SaveForLater.test.tsx > restores the gift note".to_string()]
        );
    }

    #[test]
    fn versions_come_from_the_repositorys_files() {
        assert_eq!(
            version_from_file(".tool-versions", "node", "nodejs 22.11.0\npython 3.12.1\n"),
            Some("22.11.0".into())
        );
        assert_eq!(
            version_from_file("mise.toml", "node", "[env]\nX=1\n[tools]\nnode = \"22\"\n"),
            Some("22".into())
        );
        assert_eq!(
            version_from_file(
                "rust-toolchain.toml",
                "rust",
                "[toolchain]\nchannel = \"1.83.0\"\n"
            ),
            Some("1.83.0".into())
        );
        assert_eq!(
            version_from_file(
                "go.mod",
                "go",
                "module x\n\ngo 1.23\n\ntoolchain go1.23.4\n"
            ),
            Some("1.23.4".into())
        );
        assert_eq!(
            version_from_file(".nvmrc", "node", "v20.18.0\n"),
            Some("20.18.0".into())
        );
    }

    #[test]
    fn service_lines_are_plain() {
        let s = vec![ServiceNeed {
            name: "db".into(),
            image: "postgres:16".into(),
            ..Default::default()
        }];
        assert_eq!(
            services_line(&s),
            "This job needs Postgres, and local services are off for this repo on this machine"
        );
    }
}
