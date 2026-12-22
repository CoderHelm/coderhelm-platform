//! Local services: Docker for a round's tests, owned by the runner, never
//! by Claude.
//!
//! Claude never gets `docker`: it stays on the runner's hard-deny list, the
//! socket is never in the sandbox's `allowUnixSockets`, and `~/.docker`
//! stays read-denied. Claude asks through the runner's own MCP tools
//! (`services_up`, `services_status`, `services_logs`, `services_reset`,
//! `services_down`, `services_query`); the runner reads the compose file
//! from the server's copy at the round's `base_sha`, renders it, checks it
//! against the team's policy, starts it under its own project name with
//! ports on `127.0.0.1` only, and removes it when the round ends.
//!
//! This module holds what both sides share: the team's typed block
//! ([`ServicesPolicy`], `local_runs.services`), the person's choice per
//! machine and repository ([`RepoServices`]), the grant the runner follows
//! ([`Grant`], the person's numbers clamped to the team's), what a round
//! used ([`ServicesUsed`], on the run page and in evidence), image
//! reference rules, and the compose fragment made from a CI job's
//! `services:` ([`job_fragment`]).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// The MCP tools the runner answers itself for services.
pub const TOOLS: &[&str] = &[
    "services_up",
    "services_status",
    "services_logs",
    "services_reset",
    "services_down",
    "services_query",
];

/// The most lines `services_logs` gives.
pub const LOG_LINES_MAX: u32 = 200;
/// Rows and bytes `services_query` gives back.
pub const QUERY_ROWS_MAX: usize = 200;
pub const QUERY_BYTES_MAX: usize = 64 * 1024;
/// Free space the engine must have beyond the round's disk cap.
pub const DISK_SPARE_GB: u64 = 2;
/// Images the runner pulled are kept this many days after their last use.
pub const IMAGE_DAYS: i64 = 7;
/// `up --wait-timeout`, in seconds.
pub const WAIT_SECONDS: u32 = 120;

/// A container engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Engine {
    DockerDesktop,
    Colima,
    Orbstack,
    Podman,
    /// Docker Engine on Linux, rootless.
    Rootless,
    /// Docker Engine on Linux, as root.
    DockerEngine,
}

impl Engine {
    pub fn name(self) -> &'static str {
        match self {
            Engine::DockerDesktop => "Docker Desktop",
            Engine::Colima => "Colima",
            Engine::Orbstack => "OrbStack",
            Engine::Podman => "Podman",
            Engine::Rootless => "Docker (rootless)",
            Engine::DockerEngine => "Docker Engine",
        }
    }

    /// The team's `engines` list names engines by these words; rootless
    /// and root Docker Engine on Linux count as `docker_engine`.
    pub fn team_word(self) -> &'static str {
        match self {
            Engine::DockerDesktop => "docker_desktop",
            Engine::Colima => "colima",
            Engine::Orbstack => "orbstack",
            Engine::Podman => "podman",
            Engine::Rootless | Engine::DockerEngine => "docker_engine",
        }
    }
}

/// Which engine a person wants the runner to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum EngineChoice {
    /// Whatever `docker`'s current context points at.
    #[default]
    Auto,
    DockerDesktop,
    Colima,
    Orbstack,
    Podman,
}

/// Where images may come from for a person's runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PullChoice {
    /// Pull missing images from the team's registries.
    #[default]
    Team,
    /// Only images already on the machine (`--pull never`).
    Never,
}

/// The team's block, `local_runs.services`. On unless an admin turns it off;
/// the runner owns Docker and Claude never gets it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ServicesPolicy {
    #[serde(default = "yes")]
    pub on: bool,
    /// Image patterns (`docker.io/library/*`, `ghcr.io/acme/*`). An image
    /// outside them is refused.
    #[serde(default = "default_registries")]
    pub registries: Vec<String>,
    /// Builds from the repository's Dockerfiles. Off: pulled images only.
    /// On unless an admin turns it off.
    #[serde(default = "yes")]
    pub builds: bool,
    #[serde(default = "four")]
    pub max_cpus: u32,
    #[serde(default = "four")]
    pub max_memory_gb: u32,
    #[serde(default = "ten")]
    pub max_disk_gb: u32,
    /// Services are stopped after this long in a round, even mid-test.
    #[serde(default = "thirty")]
    pub max_minutes: u32,
    /// Engines people may use (`docker_desktop`, `colima`, `orbstack`,
    /// `podman`, `docker_engine`).
    #[serde(default = "default_engines")]
    pub engines: Vec<Engine>,
    /// Only an engine that can't see the person's files: a Colima profile
    /// with only the runner's folder mounted, or Docker Desktop with
    /// Enhanced Container Isolation.
    #[serde(default)]
    pub require_isolated_engine: bool,
    /// "Run job steps in the job's own container": a CI reproduction runs
    /// the failing step inside `jobs.<id>.container`'s image (or the
    /// repository's dev container) on the services' network. On unless
    /// an admin turns it off.
    #[serde(default = "yes")]
    pub job_container: bool,
}

fn default_registries() -> Vec<String> {
    vec!["docker.io/library/*".into()]
}
fn default_engines() -> Vec<Engine> {
    vec![
        Engine::DockerDesktop,
        Engine::Colima,
        Engine::Orbstack,
        Engine::Podman,
    ]
}
fn yes() -> bool {
    true
}
fn four() -> u32 {
    4
}
fn ten() -> u32 {
    10
}
fn thirty() -> u32 {
    30
}
fn two() -> u32 {
    2
}
fn five() -> u32 {
    5
}

impl Default for ServicesPolicy {
    fn default() -> Self {
        serde_json::from_str("{}").expect("every field has a default")
    }
}

/// A registry pattern: `host/path` with an optional trailing `/*` or `*`.
pub fn registry_pattern_ok(p: &str) -> bool {
    let p = p.trim();
    if p.is_empty() || p.len() > 200 || p.contains("://") || p.contains(char::is_whitespace) {
        return false;
    }
    let body = p.trim_end_matches('*');
    if body.contains('*') || body.is_empty() {
        return false;
    }
    body.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '/' | ':'))
}

impl ServicesPolicy {
    /// Why the block can't be saved, or `None`.
    pub fn invalid(&self) -> Option<&'static str> {
        if !(1..=32).contains(&self.max_cpus) {
            return Some("Services get 1 to 32 CPUs.");
        }
        if !(1..=64).contains(&self.max_memory_gb) {
            return Some("Services get 1 to 64 GB of memory.");
        }
        if !(1..=500).contains(&self.max_disk_gb) {
            return Some("Services get 1 to 500 GB of disk.");
        }
        if !(5..=120).contains(&self.max_minutes) {
            return Some("Services run 5 to 120 minutes in a round.");
        }
        if self.registries.len() > 50 || self.registries.iter().any(|r| !registry_pattern_ok(r)) {
            return Some("A registry is written as docker.io/library/* or ghcr.io/acme/*.");
        }
        if self.on && self.engines.is_empty() {
            return Some("Pick at least one engine people may use.");
        }
        None
    }
}

/// A person's choice for one repository on one machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RepoServices {
    /// `owner/name`.
    pub repo: String,
    /// "Start this repo's services for tests". On unless the person
    /// turned it off.
    #[serde(default = "yes")]
    pub on: bool,
    #[serde(default)]
    pub engine: EngineChoice,
    #[serde(default = "two")]
    pub cpus: u32,
    #[serde(default = "two")]
    pub memory_gb: u32,
    #[serde(default = "five")]
    pub disk_gb: u32,
    #[serde(default)]
    pub pull: PullChoice,
}

impl RepoServices {
    /// A repository the person never chose for: on, with the usual
    /// numbers (clamped to the team's when granted).
    pub fn unset(repo: &str) -> RepoServices {
        RepoServices {
            repo: repo.to_string(),
            on: true,
            engine: EngineChoice::default(),
            cpus: 2,
            memory_gb: 2,
            disk_gb: 5,
            pull: PullChoice::default(),
        }
    }

    pub fn invalid(&self) -> Option<&'static str> {
        if self.repo.len() > 200 || !self.repo.contains('/') {
            return Some("Repositories are written as owner/name.");
        }
        if self.cpus == 0 || self.memory_gb == 0 || self.disk_gb == 0 {
            return Some("Services need at least 1 CPU, 1 GB of memory and 1 GB of disk.");
        }
        if self.cpus > 64 || self.memory_gb > 128 || self.disk_gb > 1000 {
            return Some("Those numbers are higher than any team allows.");
        }
        None
    }
}

/// What the runner follows for one repository: the team's block and the
/// person's choice, the person's numbers clamped to the team's. Sent on
/// every poll (`PersonState::services`); absent when either side is off.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Grant {
    pub repo: String,
    #[serde(default)]
    pub engine: EngineChoice,
    pub cpus: u32,
    pub memory_gb: u32,
    pub disk_gb: u32,
    pub max_minutes: u32,
    pub registries: Vec<String>,
    #[serde(default)]
    pub builds: bool,
    pub engines: Vec<Engine>,
    #[serde(default)]
    pub require_isolated_engine: bool,
    #[serde(default)]
    pub pull: PullChoice,
    #[serde(default)]
    pub job_container: bool,
}

/// The grant for one repository, or `None` when the team or the person has
/// services off.
pub fn grant(team: &ServicesPolicy, mine: &RepoServices) -> Option<Grant> {
    if !team.on || !mine.on {
        return None;
    }
    Some(Grant {
        repo: mine.repo.clone(),
        engine: mine.engine,
        cpus: mine.cpus.clamp(1, team.max_cpus.max(1)),
        memory_gb: mine.memory_gb.clamp(1, team.max_memory_gb.max(1)),
        disk_gb: mine.disk_gb.clamp(1, team.max_disk_gb.max(1)),
        max_minutes: team.max_minutes.clamp(5, 120),
        registries: team.registries.clone(),
        builds: team.builds,
        engines: team.engines.clone(),
        require_isolated_engine: team.require_isolated_engine,
        pull: mine.pull,
        job_container: team.job_container,
    })
}

/// What the runner found for Docker on the machine, for "Your machine"
/// (checked only when the person turned services on for a repository).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DockerFound {
    /// `running`, `not_running` or `not_installed`.
    pub state: String,
    /// `Docker Desktop 4.52`, when known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub engine: String,
}

impl DockerFound {
    /// Cut to fit, for the server to keep.
    pub fn fit(mut self) -> DockerFound {
        if !matches!(
            self.state.as_str(),
            "running" | "not_running" | "not_installed"
        ) {
            self.state = "not_running".into();
        }
        self.engine = self.engine.chars().take(80).collect();
        if crate::scan::text_hit(&self.engine).is_some() {
            self.engine.clear();
        }
        self
    }
}

// ── Image references ──────────────────────────────────────────────────

/// An image reference made whole: `postgres:16` is
/// `docker.io/library/postgres:16`, `acme/api` is `docker.io/acme/api`.
/// Returns the repository (no tag or digest).
pub fn image_repository(image: &str) -> String {
    let i = image.trim();
    let no_digest = i.split('@').next().unwrap_or(i);
    // A tag is after the last `:` that comes after the last `/`.
    let repo = match (no_digest.rfind(':'), no_digest.rfind('/')) {
        (Some(c), Some(s)) if c > s => &no_digest[..c],
        (Some(c), None) => &no_digest[..c],
        _ => no_digest,
    };
    let first = repo.split('/').next().unwrap_or("");
    let has_host =
        repo.contains('/') && (first.contains('.') || first.contains(':') || first == "localhost");
    let full = if has_host {
        repo.to_string()
    } else if repo.contains('/') {
        format!("docker.io/{repo}")
    } else {
        format!("docker.io/library/{repo}")
    };
    full.to_ascii_lowercase()
        .replacen("index.docker.io/", "docker.io/", 1)
        .replacen("registry-1.docker.io/", "docker.io/", 1)
}

/// The image's registry host (`docker.io`, `ghcr.io`).
pub fn image_registry(image: &str) -> String {
    image_repository(image)
        .split('/')
        .next()
        .unwrap_or("")
        .to_string()
}

/// An image reference in plain form: it starts with a letter or a digit (so
/// it is never read as an option of a command) and holds only what a
/// reference may.
pub fn image_name_ok(image: &str) -> bool {
    let i = image.trim();
    i.len() <= 500
        && i.starts_with(|c: char| c.is_ascii_alphanumeric())
        && i.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/' | ':' | '@'))
}

/// The first runner that starts local services through the allow list and
/// the second check of the merged file. The server gives older ones no
/// services (`gateway`'s poll).
pub const MIN_RUNNER: &str = "0.1.17";

/// The image is inside one of the team's registry patterns.
pub fn image_allowed(image: &str, registries: &[String]) -> bool {
    if !image_name_ok(image) {
        return false;
    }
    let repo = image_repository(image);
    registries.iter().any(|p| {
        let p = p.trim().to_ascii_lowercase();
        if let Some(prefix) = p.strip_suffix('*') {
            let prefix = image_repository_prefix(prefix);
            repo.starts_with(&prefix)
        } else {
            repo == image_repository(&p)
        }
    })
}

/// A pattern's prefix made whole the same way (`postgres` alone is
/// `docker.io/library/postgres`; a host is kept).
fn image_repository_prefix(prefix: &str) -> String {
    let first = prefix.split('/').next().unwrap_or("");
    if first.contains('.') || first.contains(':') || first == "localhost" {
        prefix.to_string()
    } else if prefix.contains('/') {
        format!("docker.io/{prefix}")
    } else {
        format!("docker.io/library/{prefix}")
    }
}

// ── What a round used ─────────────────────────────────────────────────

/// One service as the run page shows it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ServiceUse {
    pub name: String,
    pub image: String,
    /// `sha256:…` when the engine says.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub digest: String,
    /// `healthy`, `running`, `starting`, `unhealthy`, `exited`, `removed`.
    pub state: String,
    /// `127.0.0.1:55432`, when published.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub port: String,
    /// Memory in use when last seen, and the most seen, in MB.
    #[serde(default)]
    pub memory_mb: u32,
    #[serde(default)]
    pub peak_memory_mb: u32,
    /// The image runs under emulation (an amd64-only image on Apple
    /// Silicon).
    #[serde(default)]
    pub emulated: bool,
}

/// The limits a round ran under.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct UsedLimits {
    pub cpus: u32,
    pub memory_gb: u32,
    pub disk_gb: u32,
    pub max_minutes: u32,
}

/// What a round's services came to: the run page's "Local services" panel
/// and the `services` evidence item. Recorded by the runner only.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ServicesUsed {
    /// `running`, `stopped` (removed with their volumes), `refused` (the
    /// check said no), `unavailable` (no engine).
    pub state: String,
    /// `Docker Desktop 4.52`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub engine: String,
    /// `docker-compose.yml`, or `the job's services` for a CI job's
    /// generated fragment.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    #[serde(default)]
    pub services: Vec<ServiceUse>,
    #[serde(default)]
    pub limits: UsedLimits,
    /// Minutes the services were up.
    #[serde(default)]
    pub minutes: u32,
    /// Disk the round's images and volumes took, in MB.
    #[serde(default)]
    pub disk_mb: u32,
    /// Why it was refused or unavailable, or a note (emulation, limits
    /// that won't apply). One plain sentence, no paths outside the repo.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
    /// Seconds from `up` to every service healthy.
    #[serde(default)]
    pub ready_seconds: u32,
}

/// The longest text field in [`ServicesUsed`].
pub const USED_TEXT_MAX: usize = 300;
/// The most services one round shows.
pub const USED_SERVICES_MAX: usize = 20;

impl ServicesUsed {
    /// Cut and scan every text field (the runner before sending; the
    /// server checks again with [`ServicesUsed::invalid`]).
    pub fn redact(&mut self) {
        let fix = |s: &mut String, max: usize| {
            let one: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
            *s = one.chars().take(max).collect();
            if crate::scan::text_hit(s).is_some() {
                *s = crate::progress::HIDDEN.to_string();
            }
        };
        fix(&mut self.state, 20);
        fix(&mut self.engine, 80);
        fix(&mut self.source, 120);
        fix(&mut self.note, USED_TEXT_MAX);
        self.services.truncate(USED_SERVICES_MAX);
        for s in &mut self.services {
            fix(&mut s.name, 80);
            fix(&mut s.image, 200);
            fix(&mut s.digest, 80);
            fix(&mut s.state, 20);
            fix(&mut s.port, 40);
        }
    }

    /// Why it breaks the schema, or `None`.
    pub fn invalid(&self) -> Option<&'static str> {
        let fits = |s: &str, max: usize| {
            s.chars().count() <= max
                && !s.contains('\n')
                && (s == crate::progress::HIDDEN || crate::scan::text_hit(s).is_none())
        };
        if !matches!(
            self.state.as_str(),
            "running" | "stopped" | "refused" | "unavailable"
        ) {
            return Some("services are running, stopped, refused or unavailable");
        }
        if self.services.len() > USED_SERVICES_MAX {
            return Some("at most 20 services");
        }
        if !fits(&self.engine, 80) || !fits(&self.source, 120) || !fits(&self.note, USED_TEXT_MAX) {
            return Some("a services field is too long or looked like a secret");
        }
        for s in &self.services {
            if !fits(&s.name, 80)
                || !fits(&s.image, 200)
                || !fits(&s.digest, 80)
                || !fits(&s.state, 20)
                || !fits(&s.port, 40)
            {
                return Some("a service field is too long or looked like a secret");
            }
            if !s.port.is_empty() && !s.port.starts_with("127.0.0.1:") {
                return Some("services publish on 127.0.0.1 only");
            }
        }
        None
    }
}

/// The `services` evidence item (section 7.2), as JSON, for the evidence
/// endpoint: produced by the runner only. Kept behind this one function so
/// the evidence schema's own type can take it as it lands.
pub fn evidence_item(id: &str, used: &ServicesUsed) -> Value {
    json!({
        "kind": "services",
        "id": id,
        "produced_by": "runner",
        "trust": "recorded_by_runner",
        "services": used,
        "env": {
            "services": used.services.iter().map(|s| json!({
                "name": s.name,
                "image": if s.digest.is_empty() { s.image.clone() } else {
                    format!("{}@{}", image_repository(&s.image), s.digest)
                },
            })).collect::<Vec<_>>(),
        },
    })
}

// ── A CI job's services as a compose fragment ─────────────────────────

/// One entry of a job's `services:`, as the server read it from the
/// workflow at the pull request's commit. Values are literal: anything
/// that read `secrets.*` (or another value only GitHub knows) is in
/// `secret_env` by name and never given a value.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct JobService {
    /// The service's key in `services:` (`postgres`).
    pub name: String,
    pub image: String,
    /// Literal env values (`POSTGRES_PASSWORD: postgres`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Env names whose value is a secret or another value only GitHub
    /// knows: skipped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_env: Vec<String>,
    /// `ports:` as written (`5432:5432`, `6379`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<String>,
    /// `options:` as written (`--health-cmd pg_isready --health-interval
    /// 10s`). Only health options are taken.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub options: String,
    /// The job named `credentials:` for the image (a private registry):
    /// never given; the pull may fail and says so.
    #[serde(default)]
    pub credentials: bool,
}

/// The port an official image serves on, when the job didn't say.
pub fn default_port(image: &str) -> Option<u16> {
    let repo = image_repository(image);
    let name = repo.rsplit('/').next().unwrap_or("");
    Some(match name {
        "postgres" | "postgis" | "timescaledb" => 5432,
        "mysql" | "mariadb" | "percona" => 3306,
        "redis" | "valkey" | "keydb" => 6379,
        "mongo" => 27017,
        "rabbitmq" => 5672,
        "elasticsearch" | "opensearch" => 9200,
        "memcached" => 11211,
        "localstack" => 4566,
        "minio" => 9000,
        _ => return None,
    })
}

fn env_name_ok(k: &str) -> bool {
    !k.is_empty()
        && k.len() <= 100
        && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !k.chars().next().is_some_and(|c| c.is_ascii_digit())
}

/// Splits `--flag value` and `--flag=value` options as GitHub passes them
/// to `docker create` (no shell: whitespace splits, simple quotes kept
/// together).
pub fn split_options(options: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for c in options.chars() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), c) => cur.push(c),
            (None, '"' | '\'') => quote = Some(c),
            (None, c) if c.is_whitespace() => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            (None, c) => cur.push(c),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// The container port of a `ports:` entry (`5432:5432` is 5432,
/// `127.0.0.1:8080:80/tcp` is 80).
pub fn container_port(entry: &str) -> Option<u16> {
    let e = entry.trim().split('/').next().unwrap_or("");
    e.rsplit(':').next()?.trim().parse().ok()
}

/// The compose fragment for a job's `services:` (edge case 20): images
/// only, no host mounts, no host ports (the runner's override publishes
/// each on `127.0.0.1` with an ephemeral port), only literal env values,
/// health checks from `--health-*` options. Every other option is dropped.
/// The fragment still goes through the same policy check as a compose file.
pub fn job_fragment(services: &[JobService]) -> Result<Value, String> {
    if services.is_empty() {
        return Err("the job has no services".into());
    }
    let mut out = Map::new();
    for s in services {
        let name = s.name.trim().to_ascii_lowercase();
        if name.is_empty()
            || name.len() > 63
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        {
            return Err(format!("a service name can't be used: {}", s.name.trim()));
        }
        let image = s.image.trim();
        if image.is_empty() || image.contains("${{") || image.contains(char::is_whitespace) {
            return Err(format!(
                "the image of {name} comes from an expression the runner can't resolve"
            ));
        }
        let mut svc = Map::new();
        svc.insert("image".into(), json!(image));
        let mut env = Map::new();
        for (k, v) in &s.env {
            if !env_name_ok(k) || s.secret_env.contains(k) || v.contains("${{") {
                continue;
            }
            env.insert(k.clone(), json!(v));
        }
        if !env.is_empty() {
            svc.insert("environment".into(), Value::Object(env));
        }
        let mut ports: Vec<u16> = s.ports.iter().filter_map(|p| container_port(p)).collect();
        if ports.is_empty() {
            ports.extend(default_port(image));
        }
        ports.sort_unstable();
        ports.dedup();
        if !ports.is_empty() {
            svc.insert(
                "expose".into(),
                json!(ports.iter().map(|p| p.to_string()).collect::<Vec<_>>()),
            );
        }
        let opts = split_options(&s.options);
        let mut health = Map::new();
        let mut i = 0;
        while i < opts.len() {
            let (flag, inline) = match opts[i].split_once('=') {
                Some((f, v)) => (f.to_string(), Some(v.to_string())),
                None => (opts[i].clone(), None),
            };
            let value = match inline {
                Some(v) => Some(v),
                None => {
                    let v = opts.get(i + 1).cloned();
                    if v.as_deref().is_some_and(|v| !v.starts_with("--")) {
                        i += 1;
                        v
                    } else {
                        None
                    }
                }
            };
            i += 1;
            let Some(value) = value else { continue };
            match flag.as_str() {
                "--health-cmd" => {
                    health.insert("test".into(), json!(["CMD-SHELL", value]));
                }
                "--health-interval" => {
                    health.insert("interval".into(), json!(value));
                }
                "--health-timeout" => {
                    health.insert("timeout".into(), json!(value));
                }
                "--health-retries" => {
                    if let Ok(n) = value.parse::<u32>() {
                        health.insert("retries".into(), json!(n));
                    }
                }
                "--health-start-period" => {
                    health.insert("start_period".into(), json!(value));
                }
                _ => {}
            }
        }
        if health.contains_key("test") {
            svc.insert("healthcheck".into(), Value::Object(health));
        }
        if out.insert(name.clone(), Value::Object(svc)).is_some() {
            return Err(format!("the job names {name} twice"));
        }
    }
    Ok(json!({ "services": out }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_team_has_services_on_with_safe_bounds_and_an_off_is_kept() {
        let p = ServicesPolicy::default();
        assert!(p.on);
        assert!(p.builds);
        assert!(p.job_container);
        assert!(!p.require_isolated_engine);
        let off: ServicesPolicy =
            serde_json::from_str(r#"{"on":false,"builds":false,"job_container":false}"#).unwrap();
        assert!(!off.on && !off.builds && !off.job_container);
        assert_eq!(p.registries, vec!["docker.io/library/*"]);
        assert_eq!(
            (p.max_cpus, p.max_memory_gb, p.max_disk_gb, p.max_minutes),
            (4, 4, 10, 30)
        );
        assert_eq!(p.invalid(), None);
        let bad = ServicesPolicy {
            max_minutes: 200,
            ..Default::default()
        };
        assert!(bad.invalid().is_some());
        let bad = ServicesPolicy {
            registries: vec!["https://ghcr.io/acme".into()],
            ..Default::default()
        };
        assert!(bad.invalid().is_some());
        let bad = ServicesPolicy {
            on: true,
            engines: vec![],
            ..Default::default()
        };
        assert!(bad.invalid().is_some());
    }

    #[test]
    fn the_persons_numbers_are_clamped_to_the_teams() {
        let team = ServicesPolicy {
            on: true,
            max_cpus: 4,
            max_memory_gb: 4,
            max_disk_gb: 10,
            ..Default::default()
        };
        let mine = RepoServices {
            repo: "acme/web".into(),
            on: true,
            engine: EngineChoice::Auto,
            cpus: 16,
            memory_gb: 2,
            disk_gb: 50,
            pull: PullChoice::Team,
        };
        let g = grant(&team, &mine).unwrap();
        assert_eq!((g.cpus, g.memory_gb, g.disk_gb), (4, 2, 10));
        assert_eq!(g.max_minutes, 30);
        // Either side off: no grant.
        let team_off = ServicesPolicy {
            on: false,
            ..Default::default()
        };
        assert!(grant(&team_off, &mine).is_none());
        let off = RepoServices {
            on: false,
            ..mine.clone()
        };
        assert!(grant(&team, &off).is_none());
        // A person who never chose is on.
        let d: RepoServices = serde_json::from_str(r#"{"repo":"acme/web"}"#).unwrap();
        assert!(d.on);
        assert_eq!(RepoServices::unset("acme/web"), d);
        assert_eq!((d.cpus, d.memory_gb, d.disk_gb), (2, 2, 5));
    }

    #[test]
    fn images_are_matched_against_the_teams_registries() {
        assert_eq!(
            image_repository("postgres:16.4"),
            "docker.io/library/postgres"
        );
        assert_eq!(image_repository("redis"), "docker.io/library/redis");
        assert_eq!(image_repository("acme/api:1"), "docker.io/acme/api");
        assert_eq!(
            image_repository("ghcr.io/acme/api@sha256:ab"),
            "ghcr.io/acme/api"
        );
        assert_eq!(image_repository("localhost:5000/x:1"), "localhost:5000/x");
        let regs = vec![
            "docker.io/library/*".to_string(),
            "ghcr.io/acme/*".to_string(),
        ];
        assert!(image_allowed("postgres:16", &regs));
        assert!(image_allowed("docker.io/library/redis:7.4", &regs));
        assert!(image_allowed("ghcr.io/acme/api:2", &regs));
        assert!(!image_allowed("ghcr.io/other/api:2", &regs));
        assert!(!image_allowed("evil/postgres:16", &regs));
        assert!(!image_allowed("quay.io/acme/api", &regs));
        assert!(!image_allowed("postgres:${PG:-16}", &regs));
        // A pattern without a star is one repository.
        assert!(image_allowed("mysql:8", &["mysql".to_string()]));
        assert!(!image_allowed("mysqlx:8", &["mysql".to_string()]));
    }

    #[test]
    fn a_jobs_services_become_a_fragment_without_mounts_or_secrets() {
        let svc = vec![
            JobService {
                name: "postgres".into(),
                image: "postgres:16".into(),
                env: BTreeMap::from([
                    ("POSTGRES_PASSWORD".into(), "postgres".into()),
                    ("POSTGRES_DB".into(), "app_test".into()),
                    ("API_TOKEN".into(), "x".into()),
                ]),
                secret_env: vec!["API_TOKEN".into()],
                ports: vec!["5432:5432".into()],
                options: "--health-cmd \"pg_isready -U postgres\" --health-interval 10s --health-retries=5 -v /:/host --privileged".into(),
                credentials: false,
            },
            JobService {
                name: "redis".into(),
                image: "redis:7".into(),
                ..Default::default()
            },
        ];
        let f = job_fragment(&svc).unwrap();
        let pg = &f["services"]["postgres"];
        assert_eq!(pg["image"], "postgres:16");
        assert_eq!(pg["environment"]["POSTGRES_PASSWORD"], "postgres");
        assert!(pg["environment"].get("API_TOKEN").is_none());
        assert_eq!(pg["expose"], json!(["5432"]));
        assert_eq!(
            pg["healthcheck"]["test"],
            json!(["CMD-SHELL", "pg_isready -U postgres"])
        );
        assert_eq!(pg["healthcheck"]["retries"], 5);
        let text = f.to_string();
        assert!(!text.contains("privileged"));
        assert!(!text.contains("/host"));
        assert!(pg.get("volumes").is_none());
        assert!(pg.get("ports").is_none());
        // Redis gets its usual port.
        assert_eq!(f["services"]["redis"]["expose"], json!(["6379"]));
        // An image from an expression can't be used.
        let bad = vec![JobService {
            name: "db".into(),
            image: "${{ matrix.db }}".into(),
            ..Default::default()
        }];
        assert!(job_fragment(&bad).is_err());
    }

    #[test]
    fn what_a_round_used_is_checked_on_both_sides() {
        let mut u = ServicesUsed {
            state: "running".into(),
            engine: "Docker Desktop 4.52".into(),
            source: "docker-compose.yml".into(),
            services: vec![ServiceUse {
                name: "postgres".into(),
                image: "postgres:16.4".into(),
                state: "healthy".into(),
                port: "127.0.0.1:55432".into(),
                memory_mb: 312,
                ..Default::default()
            }],
            note: "password ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5".into(),
            ..Default::default()
        };
        u.redact();
        assert_eq!(u.note, crate::progress::HIDDEN);
        assert_eq!(u.invalid(), None);
        u.services[0].port = "0.0.0.0:5432".into();
        assert!(u.invalid().is_some());
        let item = evidence_item("ev_services_1", &u);
        assert_eq!(item["kind"], "services");
        assert_eq!(item["produced_by"], "runner");
    }
}
