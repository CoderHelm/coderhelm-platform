//! A team's cloud environment: what the machine a run's commands use has on
//! it. Set per repository on top of a team default; most teams never open
//! it, since [`propose`] reads the same from the repository.
//!
//! - [`CloudEnv`] is the list a person sees and edits: language versions,
//!   system packages, services, setup steps, plain values, size, checks.
//! - [`CloudEnv::over`] lays a repository's list on the team's default.
//! - [`Plan`] and [`program`] turn it into the one program the sandbox runs
//!   (`runner.py`), to prepare the environment or to run a command in it.
//! - [`events`] reads what that program reported.
//!
//! Secrets are named here, never held: a setup step lists the names it needs,
//! and only a build of the repository's default branch hands them over. No
//! command of a run gets one, since the agent writes those commands and
//! reads what they print.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::machine::Size;

pub mod propose;
pub mod store;

const RUNNER: &str = include_str!("runner.py");

/// The scope of the team's default.
pub const TEAM: &str = "*";
/// The largest prepared environment kept, compressed.
pub const MOST_BYTES: u64 = 4_000_000_000;

const MAX_STEPS: usize = 20;
const MAX_STEP_CHARS: usize = 4000;
const MAX_NAME_CHARS: usize = 80;
const MAX_VALUES: usize = 60;
const MAX_VALUE_CHARS: usize = 1000;
const MAX_PACKAGES: usize = 60;
const MAX_CHECKS: usize = 10;
/// The shortest secret: a shorter one can't be told from ordinary text, so
/// it couldn't be hidden from output or found in what setup left behind.
pub const MIN_SECRET_CHARS: usize = 8;
pub const MAX_SECRET_CHARS: usize = 8000;

/// The languages a version can be set for.
pub const LANGUAGES: [&str; 8] = [
    "bun", "deno", "go", "java", "node", "python", "ruby", "rust",
];

/// Names CoderHelm, the shell or the network limit own. A value or a secret
/// under one could change what runs or widen what the sandbox reaches.
const OWNED_NAMES: &[&str] = &[
    "PATH",
    "HOME",
    "SHELL",
    "USER",
    "IFS",
    "ENV",
    "BASH_ENV",
    "SHELLOPTS",
    "PS4",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "NPM_CONFIG_PROXY",
    "NPM_CONFIG_HTTPS_PROXY",
    "YARN_HTTP_PROXY",
    "YARN_HTTPS_PROXY",
    "PLAYWRIGHT_DOWNLOAD_HOST",
    "CHECKS_CMD",
    "CODEGEN_CMD",
    "SCRIPT_CMD",
    "GH_TOKEN",
    "GITHUB_TOKEN",
];
const OWNED_PREFIXES: &[&str] = &[
    "AWS_",
    "CODERHELM",
    "SANDBOX_",
    "EGRESS_",
    "CODEBUILD_",
    "LD_",
    "MISE_",
    "ENV_CACHE_",
    "CLOUD_ENV_",
];

/// A service that runs beside every command, on its usual port of this
/// machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceKind {
    Mysql,
    Postgres,
    Redis,
}

impl ServiceKind {
    pub const ALL: [ServiceKind; 3] = [
        ServiceKind::Postgres,
        ServiceKind::Mysql,
        ServiceKind::Redis,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            ServiceKind::Mysql => "mysql",
            ServiceKind::Postgres => "postgres",
            ServiceKind::Redis => "redis",
        }
    }

    pub fn port(self) -> u16 {
        match self {
            ServiceKind::Mysql => 3306,
            ServiceKind::Postgres => 5432,
            ServiceKind::Redis => 6379,
        }
    }

    /// The service a container image runs, when CoderHelm runs it too.
    /// PostGIS and other builds of Postgres aren't Postgres alone.
    pub fn of_image(image: &str) -> Option<ServiceKind> {
        let name = image
            .split('@')
            .next()?
            .rsplit('/')
            .next()?
            .split(':')
            .next()?;
        match name {
            "postgres" | "postgresql" => Some(ServiceKind::Postgres),
            "mysql" | "mysql-server" => Some(ServiceKind::Mysql),
            "redis" | "redis-stack-server" | "valkey" => Some(ServiceKind::Redis),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Service {
    pub kind: ServiceKind,
    /// The main version ("16"), "" for the usual one. Only Postgres takes
    /// one; the others run the version the machine's system has.
    #[serde(default)]
    pub version: String,
    /// The user, password and database made in it: values for a database
    /// that lives only inside this machine, so they are no secret.
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub database: String,
    /// The name the repository's settings call it by when that isn't
    /// localhost ("db" in a compose file); it answers there too.
    #[serde(default)]
    pub host: String,
    /// The port it answers on; 0 for the usual one.
    #[serde(default)]
    pub port: u16,
}

impl Service {
    pub fn new(kind: ServiceKind) -> Service {
        Service {
            kind,
            version: String::new(),
            user: String::new(),
            password: String::new(),
            database: String::new(),
            host: String::new(),
            port: 0,
        }
    }

    pub fn answers_on(&self) -> u16 {
        if self.port == 0 {
            self.kind.port()
        } else {
            self.port
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Step {
    /// What a person calls it ("Install packages").
    pub name: String,
    pub run: String,
    /// The folder it runs in, from the repository root; "" for the root.
    pub dir: String,
    /// The secrets it needs, by name. No other step gets them.
    pub secrets: Vec<String>,
}

/// The list a person sees and edits.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CloudEnv {
    /// Language to version ("node" to "22").
    pub tools: BTreeMap<String, String>,
    /// System packages by their Ubuntu name ("libpq-dev").
    pub packages: Vec<String>,
    pub services: Vec<Service>,
    pub steps: Vec<Step>,
    /// Plain values every command sees.
    pub env: BTreeMap<String, String>,
    pub size: Option<Size>,
    /// The commands that prove it works.
    pub checks: Vec<String>,
}

fn env_name(name: &str) -> bool {
    name.len() <= 100
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Checks a name a value or a secret goes by.
pub fn check_name(name: &str) -> Result<(), String> {
    if !env_name(name) {
        return Err(format!(
            "`{name}` isn't a variable name (letters, digits and _)."
        ));
    }
    let up = name.to_ascii_uppercase();
    if OWNED_NAMES.contains(&up.as_str()) || OWNED_PREFIXES.iter().any(|p| up.starts_with(p)) {
        return Err(format!(
            "`{name}` is set by CoderHelm or the system. Use another name."
        ));
    }
    Ok(())
}

/// Checks a secret's value. The error never repeats it.
pub fn check_secret(value: &str) -> Result<(), String> {
    let n = value.chars().count();
    if value.trim().chars().count() < MIN_SECRET_CHARS {
        return Err(format!(
            "A secret has at least {MIN_SECRET_CHARS} characters, so it can be hidden wherever it shows up."
        ));
    }
    if n > MAX_SECRET_CHARS {
        return Err(format!(
            "A secret has at most {MAX_SECRET_CHARS} characters."
        ));
    }
    if value.contains('\0') {
        return Err("A secret can't hold a zero byte.".into());
    }
    Ok(())
}

fn folder(dir: &str) -> bool {
    dir.is_empty()
        || (dir.len() <= 200
            && !dir.starts_with('/')
            && !dir.chars().any(|c| c.is_control())
            && dir
                .split('/')
                .all(|p| !p.is_empty() && p != ".." && p != "."))
}

impl CloudEnv {
    pub fn is_empty(&self) -> bool {
        *self == CloudEnv::default()
    }

    /// Whether anything has to be prepared ahead of a command.
    pub fn prepares(&self) -> bool {
        !(self.tools.is_empty()
            && self.packages.is_empty()
            && self.services.is_empty()
            && self.steps.is_empty())
    }

    /// Every secret its steps name.
    pub fn secret_names(&self) -> BTreeSet<String> {
        self.steps
            .iter()
            .flat_map(|s| s.secrets.iter().cloned())
            .collect()
    }

    /// Checks the list as a person entered it. `secrets`: the names saved
    /// for this scope. The error is one sentence they can act on.
    pub fn validate(&self, secrets: &BTreeSet<String>) -> Result<(), String> {
        for (lang, v) in &self.tools {
            if !LANGUAGES.contains(&lang.as_str()) {
                return Err(format!(
                    "`{lang}` isn't a language CoderHelm sets a version for. Install it in a setup step."
                ));
            }
            let ok = !v.is_empty()
                && v.len() <= 40
                && v.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
                && v.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '+'));
            if !ok {
                return Err(format!(
                    "`{v}` isn't a version for {lang}. Write it like 22 or 3.12."
                ));
            }
        }
        if self.packages.len() > MAX_PACKAGES {
            return Err(format!("At most {MAX_PACKAGES} system packages."));
        }
        for p in &self.packages {
            let ok = p.len() <= 100
                && p.chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
                && p.chars().all(|c| {
                    c.is_ascii_lowercase()
                        || c.is_ascii_digit()
                        || matches!(c, '+' | '.' | '-' | ':')
                });
            if !ok {
                return Err(format!("`{p}` isn't an Ubuntu package name."));
            }
        }
        let mut kinds = BTreeSet::new();
        for s in &self.services {
            let name = s.kind.as_str();
            if !kinds.insert(s.kind) {
                return Err(format!("{name} is listed twice. One of each can run."));
            }
            if !s.version.is_empty() {
                if s.kind != ServiceKind::Postgres {
                    return Err(format!(
                        "A version can be picked for postgres only. Leave {name}'s empty."
                    ));
                }
                if !s
                    .version
                    .parse::<u32>()
                    .is_ok_and(|v| (10..=99).contains(&v))
                {
                    return Err("Write the postgres version as its main number, like 16.".into());
                }
            }
            if s.port != 0 && (s.port < 1024 || matches!(s.port, 3128 | 7680 | 7681)) {
                return Err(format!(
                    "Port {} can't be used for {name}. Pick one from 1024 up.",
                    s.port
                ));
            }
            for (what, v) in [
                ("user", &s.user),
                ("database", &s.database),
                ("host name", &s.host),
            ] {
                if v.len() > 60
                    || !v
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
                {
                    return Err(format!(
                        "The {what} for {name} takes letters, digits, _ and -."
                    ));
                }
            }
            if s.password.len() > 100 || s.password.chars().any(|c| c.is_control()) {
                return Err(format!(
                    "The password for {name} is one line of at most 100 characters."
                ));
            }
        }
        let ports: BTreeSet<u16> = self.services.iter().map(Service::answers_on).collect();
        if ports.len() < self.services.len() {
            return Err("Two services answer on the same port. Give each its own.".into());
        }
        if self.steps.len() > MAX_STEPS {
            return Err(format!("At most {MAX_STEPS} setup steps."));
        }
        for (i, s) in self.steps.iter().enumerate() {
            let at = if s.name.trim().is_empty() {
                format!("Step {}", i + 1)
            } else {
                format!("\"{}\"", s.name.trim())
            };
            if s.name.trim().is_empty()
                || s.name.chars().count() > MAX_NAME_CHARS
                || s.name.chars().any(|c| c.is_control())
            {
                return Err(format!(
                    "{at} needs a name of at most {MAX_NAME_CHARS} characters."
                ));
            }
            if s.run.trim().is_empty() || s.run.chars().count() > MAX_STEP_CHARS {
                return Err(format!(
                    "{at} needs a command of at most {MAX_STEP_CHARS} characters."
                ));
            }
            if s.run.contains('\0') || !folder(&s.dir) {
                return Err(format!(
                    "{at} runs in a folder of the repository, like apps/web."
                ));
            }
            if s.run.lines().any(|l| {
                l.split(|c: char| c.is_whitespace() || matches!(c, '=' | '"' | '\'' | ':'))
                    .any(crate::codegen_env::value_looks_secret)
            }) {
                return Err(format!(
                    "{at} has what looks like a token or key in its command. Save it as a secret and use its name."
                ));
            }
            for n in &s.secrets {
                if !secrets.contains(n) {
                    return Err(format!("{at} uses the secret `{n}`, which isn't saved."));
                }
            }
        }
        if self.env.len() > MAX_VALUES {
            return Err(format!("At most {MAX_VALUES} values."));
        }
        for (name, v) in &self.env {
            check_name(name)?;
            if secrets.contains(name) {
                return Err(format!("`{name}` is a secret and a plain value. Keep one."));
            }
            if crate::codegen_env::value_looks_secret(v) {
                return Err(format!(
                    "The value of `{name}` looks like a token or key. Save it as a secret instead."
                ));
            }
            if v.contains(['\n', '\0']) || v.chars().count() > MAX_VALUE_CHARS {
                return Err(format!(
                    "The value of `{name}` must be one line of at most {MAX_VALUE_CHARS} characters."
                ));
            }
        }
        if self.checks.len() > MAX_CHECKS {
            return Err(format!("At most {MAX_CHECKS} checks."));
        }
        if self
            .checks
            .iter()
            .any(|c| c.trim().is_empty() || c.chars().count() > MAX_STEP_CHARS || c.contains('\0'))
        {
            return Err(format!(
                "A check is a command of at most {MAX_STEP_CHARS} characters."
            ));
        }
        Ok(())
    }

    /// This repository's list over the team's `default`: its versions,
    /// values and services win one by one, packages add up, the team's steps
    /// run first, and its own size and checks replace the team's.
    pub fn over(&self, default: &CloudEnv) -> CloudEnv {
        let mut out = default.clone();
        out.tools
            .extend(self.tools.iter().map(|(k, v)| (k.clone(), v.clone())));
        out.env
            .extend(self.env.iter().map(|(k, v)| (k.clone(), v.clone())));
        for p in &self.packages {
            if !out.packages.contains(p) {
                out.packages.push(p.clone());
            }
        }
        for s in &self.services {
            out.services.retain(|x| x.kind != s.kind);
            out.services.push(s.clone());
        }
        out.steps.extend(self.steps.iter().cloned());
        out.size = self.size.or(default.size);
        if !self.checks.is_empty() {
            out.checks = self.checks.clone();
        }
        out
    }

    /// Names what a prepared environment was made from: this list and the
    /// lock files' blob ids. Checks don't change what is prepared.
    pub fn fingerprint(&self, locks: &[(String, String)]) -> String {
        let mut h = Sha256::new();
        h.update(b"cloud-env-1\0");
        h.update(RUNNER.as_bytes());
        let kept = CloudEnv {
            checks: Vec::new(),
            size: None,
            ..self.clone()
        };
        h.update(serde_json::to_vec(&kept).unwrap_or_default());
        h.update(locks_mark(locks).as_bytes());
        hex::encode(&h.finalize()[..12])
    }
}

/// Files that decide what an install brings, by name.
const LOCK_NAMES: &[&str] = &[
    "Cargo.lock",
    "Gemfile.lock",
    "Pipfile.lock",
    "build.gradle",
    "build.gradle.kts",
    "bun.lock",
    "bun.lockb",
    "composer.lock",
    "constraints.txt",
    "go.sum",
    "npm-shrinkwrap.json",
    "package-lock.json",
    "pnpm-lock.yaml",
    "poetry.lock",
    "pom.xml",
    "uv.lock",
    "yarn.lock",
];

/// The lock files of a tree (`(path, blob id)`), vendored copies aside.
pub fn locks_of(tree: &[(String, String)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = tree
        .iter()
        .filter(|(p, _)| {
            let name = p.rsplit('/').next().unwrap_or(p);
            let requirements = name.starts_with("requirement") && name.ends_with(".txt");
            (LOCK_NAMES.contains(&name) || requirements)
                && !p
                    .split('/')
                    .any(|d| matches!(d, "node_modules" | "vendor" | "testdata" | "fixtures"))
        })
        .cloned()
        .collect();
    out.sort();
    out
}

/// One mark for a set of lock files.
pub fn locks_mark(locks: &[(String, String)]) -> String {
    let mut h = Sha256::new();
    for (p, sha) in locks {
        h.update(p.as_bytes());
        h.update([0]);
        h.update(sha.as_bytes());
        h.update([0]);
    }
    hex::encode(&h.finalize()[..12])
}

/// The folder a team's prepared environments live in. A hash of the whole
/// team id: two ids that read the same with odd characters replaced never
/// share a folder.
pub fn team_folder(team: &str) -> String {
    hex::encode(&Sha256::digest(format!("cloud-env\0{team}"))[..16])
}

/// Where the environment `build` made is kept. One name per build, so a try
/// or a later build never writes over what runs use.
pub fn archive_key(team: &str, repo: &str, build: &str) -> String {
    let repo = hex::encode(&Sha256::digest(repo.to_ascii_lowercase())[..12]);
    let safe: String = build.chars().filter(char::is_ascii_alphanumeric).collect();
    format!("env/{}/{repo}/{safe}.tgz", team_folder(team))
}

/// What the program does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan<'a> {
    /// Prepares the environment, keeps it, then runs the checks.
    Prepare,
    /// Runs `command` in it. `locks`: the lock files it was prepared with
    /// (`(path, blob id)`); where the source's differ, the steps run again.
    Run {
        command: &'a str,
        locks: &'a [(String, String)],
        /// The kept archive's SHA-256: one that differs isn't unpacked.
        sha: &'a str,
    },
}

/// The program for a plan, ready to send to the sandbox. It holds no secret
/// and no link: those come in the sandbox's environment.
pub fn program(env: &CloudEnv, plan: &Plan<'_>) -> String {
    let (mode, command, locks, sha): (_, _, &[(String, String)], _) = match plan {
        Plan::Prepare => ("prepare", "", &[], ""),
        Plan::Run {
            command,
            locks,
            sha,
        } => ("run", *command, *locks, *sha),
    };
    let plan = serde_json::json!({
        "mode": mode,
        "tools": env.tools,
        "packages": env.packages,
        "services": env.services,
        "steps": env.steps,
        "env": env.env,
        "checks": env.checks,
        "command": command,
        "locks": locks,
        "sha": sha,
        "most_bytes": MOST_BYTES,
    });
    use base64::Engine;
    let plan = base64::engine::general_purpose::STANDARD.encode(plan.to_string());
    format!("{RUNNER}\nPLAN = json.loads(base64.b64decode(\"{plan}\"))\nmain()\n")
}

/// The variables that carry the program's links into the sandbox. The program
/// takes them out before any of the team's code runs.
pub const PROGRAM_URL: &str = "CLOUD_ENV_PROGRAM_URL";
pub const GET_URL: &str = "CLOUD_ENV_GET_URL";
pub const PUT_URL: &str = "CLOUD_ENV_PUT_URL";
pub const SECRETS_URL: &str = "CLOUD_ENV_SECRETS_URL";

/// The command the sandbox runs: fetches the program and becomes it.
pub fn launch() -> String {
    format!(
        "curl -fsS --retry 3 --noproxy '*' -o /tmp/coderhelm-cloud.py \"${PROGRAM_URL}\" && exec python3 /tmp/coderhelm-cloud.py"
    )
}

/// What the program reported, in order.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    SecretsRead,
    Restored,
    /// The stored archive isn't the one that was kept: it wasn't unpacked.
    Altered,
    Fresh,
    /// A lock file differs from the prepared one: the steps ran again.
    Moved {
        path: String,
    },
    Step {
        name: String,
        #[serde(default)]
        seconds: u64,
    },
    Skipped {
        name: String,
    },
    Saved {
        bytes: u64,
        #[serde(default)]
        sha: String,
    },
    Ready,
    Check {
        command: String,
        code: i32,
        #[serde(default)]
        last: Vec<String>,
    },
    Failed {
        step: String,
        code: i32,
        #[serde(default)]
        last: Vec<String>,
    },
}

const MARK: &str = "===CODERHELM_ENV ";

/// Reads the program's reports out of a build's log.
pub fn events(log: &str) -> Vec<Event> {
    log.lines()
        .filter_map(|l| l.trim_end().strip_prefix(MARK)?.strip_suffix("==="))
        .filter_map(|j| serde_json::from_str(j).ok())
        .collect()
}

/// A build's log without the program's own report lines.
pub fn without_events(log: &str) -> String {
    log.lines()
        .filter(|l| !l.starts_with(MARK))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests;
