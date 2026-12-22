//! The check before `up` (section 4.3), as pure functions.
//!
//! 1. The compose file is read from the server's copy at the round's
//!    `base_sha` (the runner's managed clone, fetched with the run's
//!    read-only token, which Claude can't read or write), never from the
//!    worktree: Claude may have edited that. Files it pulls in (`include`,
//!    `extends`, `env_file`) come the same way, into a mirror folder.
//! 2. `docker compose config --format json --no-interpolate` renders it.
//! 3. Every string is resolved against the CLI's own small environment;
//!    then the policy ([`check`]) takes only the settings it knows
//!    ([`SERVICE_KEYS`] and the lists beside it) and refuses the whole file
//!    on any other, naming the setting and the service, never more.
//! 4. The checked file is written with its ports, `restart` and fixed names
//!    removed, and an override adds ports on `127.0.0.1` with ephemeral
//!    host ports, `deploy.resources.limits` from the grant, the round's
//!    labels, and the container's reduced rights.
//! 5. Compose merges the two into one file. That file is checked again
//!    ([`check_final`]) and is the only one `up` and every later command
//!    reads, so nothing resolves to something else after the check.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use runner_api::services::{image_allowed, Grant};
use serde_json::{json, Map, Value};

/// The names a compose file may have.
pub const FILE_NAMES: &[&str] = &[
    "compose.yaml",
    "compose.yml",
    "docker-compose.yml",
    "docker-compose.yaml",
];
/// The most files one compose setup may pull in, and their size.
pub const FILES_MAX: usize = 20;
pub const FILE_BYTES_MAX: usize = 256 * 1024;

/// Labels every container of a round carries.
pub const LABEL_RUN: &str = "com.coderhelm.run";
pub const LABEL_ROUND: &str = "com.coderhelm.round";
pub const LABEL_EPOCH: &str = "com.coderhelm.epoch";

/// Why a file was refused: the attribute and the service, nothing else.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// Empty for the file as a whole (`include`, a top-level volume).
    pub service: String,
    pub attribute: String,
}

impl Refusal {
    pub fn new(service: &str, attribute: &str) -> Refusal {
        Refusal {
            service: service.to_string(),
            attribute: attribute.to_string(),
        }
    }

    pub fn line(&self) -> String {
        if self.service.is_empty() {
            format!("The compose file was refused: {}.", self.attribute)
        } else {
            format!(
                "The compose file was refused: service {} sets {}.",
                self.service, self.attribute
            )
        }
    }
}

/// The round's project name: `ch-<run8>-<round>`, lowercase letters,
/// digits, `-` and `_` only, as Compose requires.
pub fn project_name(run_id: &str, round: u32) -> String {
    let id: String = run_id
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    let tail: String = if id.len() > 8 {
        id[id.len() - 8..].to_string()
    } else {
        id
    };
    let tail = if tail.is_empty() {
        "run".to_string()
    } else {
        tail
    };
    format!("ch-{tail}-{round}")
}

/// A project name the runner made (the sweep touches only these).
pub fn is_ours(project: &str) -> bool {
    let Some(rest) = project.strip_prefix("ch-") else {
        return false;
    };
    let mut parts = rest.rsplitn(2, '-');
    let round = parts.next().unwrap_or("");
    let id = parts.next().unwrap_or("");
    !id.is_empty()
        && id.len() <= 8
        && id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && !round.is_empty()
        && round.chars().all(|c| c.is_ascii_digit())
}

/// Reads files of the repository at the round's `base_sha`.
pub trait Source {
    fn read(&self, path: &str) -> Option<Vec<u8>>;
}

/// The managed clone at a commit (`git show <sha>:<path>`).
pub struct GitSource {
    pub clone: PathBuf,
    pub sha: String,
}

impl Source for GitSource {
    fn read(&self, path: &str) -> Option<Vec<u8>> {
        crate::git::blob(&self.clone, &self.sha, path).ok()
    }
}

/// A path relative to the repository, joined to `dir` (also relative), or
/// `None` when it leaves the repository or is absolute.
pub fn join_inside(dir: &str, p: &str) -> Option<String> {
    let p = p.trim();
    if p.is_empty() || p.starts_with('/') || p.starts_with('~') || p.contains('\\') {
        return None;
    }
    let mut out: Vec<&str> = dir
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                out.pop()?;
            }
            s => out.push(s),
        }
    }
    if out.is_empty() {
        return None;
    }
    Some(out.join("/"))
}

/// The folder of a repository path (`a/b.yml` is `a`).
fn dir_of(p: &str) -> String {
    p.rsplit_once('/')
        .map(|(d, _)| d.to_string())
        .unwrap_or_default()
}

/// The first compose file in `dir` (relative; empty for the root).
pub fn find_compose(src: &dyn Source, dir: &str) -> Option<String> {
    FILE_NAMES.iter().find_map(|n| {
        let p = if dir.is_empty() {
            n.to_string()
        } else {
            join_inside(dir, n)?
        };
        src.read(&p).map(|_| p)
    })
}

fn remote(p: &str) -> bool {
    let l = p.to_ascii_lowercase();
    l.contains("://") || l.starts_with("oci:") || l.starts_with("git@") || l.ends_with(".git")
}

/// Copies the compose file and every local file it pulls in (`include`,
/// `extends.file`, `env_file`) from `src` into `mirror`, at the same
/// repository paths. Refuses a remote or escaping `include` or `extends`.
pub fn mirror(src: &dyn Source, file: &str, mirror: &Path) -> Result<Vec<String>, Refusal> {
    let mut done: Vec<String> = Vec::new();
    let mut todo: Vec<(String, bool)> = vec![(file.to_string(), true)];
    while let Some((path, is_compose)) = todo.pop() {
        if done.contains(&path) {
            continue;
        }
        if done.len() >= FILES_MAX {
            return Err(Refusal::new(
                "",
                "more than 20 files through include and extends",
            ));
        }
        let Some(bytes) = src.read(&path) else {
            if is_compose {
                return Err(Refusal::new(
                    "",
                    &format!("a file it needs, {path}, which isn't in the repository"),
                ));
            }
            // A missing env file: compose says so if it is required.
            continue;
        };
        if bytes.len() > FILE_BYTES_MAX {
            return Err(Refusal::new("", &format!("{path}, larger than 256 KB")));
        }
        let out = mirror.join(&path);
        if let Some(parent) = out.parent() {
            crate::home::private_dir(parent)
                .map_err(|_| Refusal::new("", "a mirror that couldn't be written"))?;
        }
        crate::home::write_private(&out, &bytes)
            .map_err(|_| Refusal::new("", "a mirror that couldn't be written"))?;
        done.push(path.clone());
        if !is_compose {
            continue;
        }
        let dir = dir_of(&path);
        let doc: serde_yaml::Value = serde_yaml::from_slice(&bytes)
            .map_err(|_| Refusal::new("", &format!("{path}, which isn't valid YAML")))?;
        // include: a list of paths or of {path, env_file, project_directory}.
        if let Some(inc) = doc.get("include").and_then(|v| v.as_sequence()) {
            for e in inc {
                let mut paths: Vec<String> = Vec::new();
                let mut envs: Vec<String> = Vec::new();
                match e {
                    serde_yaml::Value::String(s) => paths.push(s.clone()),
                    serde_yaml::Value::Mapping(_) => {
                        for k in ["path", "env_file"] {
                            match e.get(k) {
                                Some(serde_yaml::Value::String(s)) => {
                                    if k == "path" {
                                        paths.push(s.clone())
                                    } else {
                                        envs.push(s.clone())
                                    }
                                }
                                Some(serde_yaml::Value::Sequence(v)) => {
                                    for s in v.iter().filter_map(|x| x.as_str()) {
                                        if k == "path" {
                                            paths.push(s.to_string())
                                        } else {
                                            envs.push(s.to_string())
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                        if e.get("project_directory").is_some() {
                            return Err(Refusal::new(
                                "",
                                "an include with its own project_directory",
                            ));
                        }
                    }
                    _ => return Err(Refusal::new("", "an include it can't read")),
                }
                for p in paths {
                    if remote(&p) {
                        return Err(Refusal::new("", "a remote include"));
                    }
                    let j = join_inside(&dir, &p)
                        .ok_or_else(|| Refusal::new("", "an include that leaves the repository"))?;
                    todo.push((j, true));
                }
                for p in envs {
                    let j = join_inside(&dir, &p)
                        .ok_or_else(|| Refusal::new("", "an env_file outside the repository"))?;
                    todo.push((j, false));
                }
            }
        } else if doc.get("include").is_some_and(|v| !v.is_null()) {
            return Err(Refusal::new("", "an include it can't read"));
        }
        if let Some(svcs) = doc.get("services").and_then(|v| v.as_mapping()) {
            for (name, svc) in svcs {
                let name = name.as_str().unwrap_or("");
                if let Some(ext) = svc.get("extends") {
                    if let Some(f) = ext.get("file").and_then(|f| f.as_str()) {
                        if remote(f) {
                            return Err(Refusal::new(name, "extends from a remote file"));
                        }
                        let j = join_inside(&dir, f).ok_or_else(|| {
                            Refusal::new(name, "extends from a file outside the repository")
                        })?;
                        todo.push((j, true));
                    }
                }
                let envs: Vec<String> = match svc.get("env_file") {
                    Some(serde_yaml::Value::String(s)) => vec![s.clone()],
                    Some(serde_yaml::Value::Sequence(v)) => v
                        .iter()
                        .filter_map(|x| {
                            x.as_str().map(str::to_string).or_else(|| {
                                x.get("path").and_then(|p| p.as_str()).map(str::to_string)
                            })
                        })
                        .collect(),
                    _ => vec![],
                };
                for e in envs {
                    if e.contains('$') {
                        return Err(Refusal::new(name, "an env_file named by a variable"));
                    }
                    let j = join_inside(&dir, &e)
                        .ok_or_else(|| Refusal::new(name, "an env_file outside the repository"))?;
                    todo.push((j, false));
                }
            }
        }
    }
    Ok(done)
}

/// `docker compose config` for the mirrored file.
pub fn config_args(project: &str, file: &Path, project_dir: &Path, env_file: &Path) -> Vec<String> {
    vec![
        "compose".into(),
        "-p".into(),
        project.into(),
        "--project-directory".into(),
        project_dir.to_string_lossy().into(),
        "--env-file".into(),
        env_file.to_string_lossy().into(),
        "-f".into(),
        file.to_string_lossy().into(),
        "config".into(),
        "--format".into(),
        "json".into(),
        "--no-interpolate".into(),
    ]
}

/// `docker compose config` for the checked file and the override, merged:
/// Compose's own reading of what it would start.
pub fn final_args(
    project: &str,
    project_dir: &Path,
    files: &[PathBuf],
    env_file: &Path,
) -> Vec<String> {
    let mut a = project_args(project, project_dir, files, env_file);
    a.extend(["config", "--format", "json"].iter().map(|s| s.to_string()));
    a
}

/// Compose's answer to [`final_args`], or a line saying what it stopped at:
/// the keys it named, never a value or its own words.
pub fn read_back(o: &super::docker::Out) -> Result<Value, String> {
    let no = "The checked compose file couldn't be read back";
    #[cfg(test)]
    if !o.ok() {
        println!("compose config: {}", o.stderr);
    }
    if !o.ok() {
        let at = keys_in(&o.stderr);
        return Err(if at.is_empty() {
            format!("{no}: Docker Compose ended with code {}.", o.code)
        } else {
            format!("{no}: Docker Compose stopped at {}.", at.join(", "))
        });
    }
    serde_json::from_str(&o.stdout).map_err(|e| {
        format!(
            "{no}: Docker Compose's answer isn't JSON from line {}, column {}.",
            e.line(),
            e.column()
        )
    })
}

/// The places in a compose file an error names (`services.db.ports`), at
/// most three. Only keys the runner knows are said; any other word is `*`,
/// since it could be a value.
fn keys_in(text: &str) -> Vec<String> {
    let known = |w: &str| {
        [
            SERVICE_KEYS,
            BUILD_KEYS,
            TOP_KEYS,
            VOLUME_KEYS,
            NETWORK_KEYS,
            FILE_KEYS,
            DEPLOY_KEYS,
            RESOURCE_KEYS,
        ]
        .iter()
        .any(|k| k.contains(&w))
            || [
                "resources",
                "limits",
                "reservations",
                "cpus",
                "memory",
                "pids",
            ]
            .contains(&w)
    };
    let mut out: Vec<String> = Vec::new();
    for word in text.split_whitespace() {
        let word = word.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != ']');
        let mut parts = word.split(['.', '[', ']']).filter(|p| !p.is_empty());
        let Some(top) = parts.next().filter(|t| TOP_KEYS.contains(t)) else {
            continue;
        };
        let said = parts.map(|p| if known(p) { p } else { "*" });
        let line = [top].into_iter().chain(said).collect::<Vec<_>>().join(".");
        if !out.contains(&line) && out.len() < 3 {
            out.push(line);
        }
    }
    out
}

/// Resolves `$VAR`, `${VAR}`, `${VAR:-d}`, `${VAR-d}`, `${VAR:+x}`,
/// `${VAR:?e}` and `$$` against `env`, as Compose would with that
/// environment and an empty `.env`. `Err` when a required variable is
/// unset.
pub fn interp(s: &str, env: &BTreeMap<String, String>) -> Result<String, String> {
    let b: Vec<char> = s.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] != '$' {
            out.push(b[i]);
            i += 1;
            continue;
        }
        if i + 1 < b.len() && b[i + 1] == '$' {
            out.push('$');
            i += 2;
            continue;
        }
        if i + 1 < b.len() && b[i + 1] == '{' {
            // Find the matching brace (nested braces in defaults counted).
            let mut depth = 0;
            let mut j = i + 1;
            while j < b.len() {
                match b[j] {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                }
                j += 1;
            }
            if j >= b.len() {
                return Err("an unclosed ${".into());
            }
            let inner: String = b[i + 2..j].iter().collect();
            let name_end = inner
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(inner.len());
            let (name, op) = inner.split_at(name_end);
            let val = env.get(name).cloned();
            let set = val.as_deref().is_some_and(|v| !v.is_empty());
            let piece = if op.is_empty() {
                val.unwrap_or_default()
            } else if let Some(d) = op.strip_prefix(":-") {
                if set {
                    val.unwrap_or_default()
                } else {
                    interp(d, env)?
                }
            } else if let Some(d) = op.strip_prefix('-') {
                if val.is_some() {
                    val.unwrap_or_default()
                } else {
                    interp(d, env)?
                }
            } else if let Some(x) = op.strip_prefix(":+") {
                if set {
                    interp(x, env)?
                } else {
                    String::new()
                }
            } else if let Some(x) = op.strip_prefix('+') {
                if val.is_some() {
                    interp(x, env)?
                } else {
                    String::new()
                }
            } else if op.starts_with(":?") || op.starts_with('?') {
                if (op.starts_with(":?") && !set) || (op.starts_with('?') && val.is_none()) {
                    return Err(format!("{name} must be set"));
                }
                val.unwrap_or_default()
            } else {
                return Err("a variable form compose doesn't take".into());
            };
            out.push_str(&piece);
            i = j + 1;
            continue;
        }
        // $NAME
        let mut j = i + 1;
        while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == '_') {
            j += 1;
        }
        if j == i + 1 {
            out.push('$');
            i += 1;
            continue;
        }
        let name: String = b[i + 1..j].iter().collect();
        out.push_str(&env.get(&name).cloned().unwrap_or_default());
        i = j;
    }
    Ok(out)
}

/// Every string in `v` resolved ([`interp`]). Map keys are left as they
/// are (Compose doesn't interpolate keys).
pub fn resolve_all(v: &Value, env: &BTreeMap<String, String>) -> Result<Value, Refusal> {
    Ok(match v {
        Value::String(s) => Value::String(
            interp(s, env)
                .map_err(|e| Refusal::new("", &format!("a variable it can't resolve ({e})")))?,
        ),
        Value::Array(a) => Value::Array(
            a.iter()
                .map(|x| resolve_all(x, env))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(m) => {
            let mut o = Map::new();
            for (k, x) in m {
                o.insert(k.clone(), resolve_all(x, env)?);
            }
            Value::Object(o)
        }
        other => other.clone(),
    })
}

/// Every `$` doubled, so Compose interpolates nothing in the checked file.
pub fn escape_all(v: &Value) -> Value {
    match v {
        Value::String(s) => Value::String(s.replace('$', "$$")),
        Value::Array(a) => Value::Array(a.iter().map(escape_all).collect()),
        Value::Object(m) => {
            Value::Object(m.iter().map(|(k, x)| (k.clone(), escape_all(x))).collect())
        }
        other => other.clone(),
    }
}

/// What the check needs to know about the machine.
pub struct CheckCtx {
    /// The run's worktree (bind mounts must stay inside it).
    pub worktree: PathBuf,
    /// The mirror folder `config` rendered from: paths under it are the
    /// repository's, and run from the worktree.
    pub mirror: PathBuf,
    pub registries: Vec<String>,
    pub builds: bool,
}

/// The canonical form of `p`, or of its nearest existing ancestor with the
/// rest appended (a bind source Docker would create).
pub fn canonical(p: &Path) -> PathBuf {
    if let Ok(c) = p.canonicalize() {
        return c;
    }
    let mut rest: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = p.to_path_buf();
    while let Some(name) = cur.file_name().map(|n| n.to_os_string()) {
        rest.push(name);
        if !cur.pop() {
            break;
        }
        if let Ok(c) = cur.canonicalize() {
            let mut out = c;
            for r in rest.iter().rev() {
                out.push(r);
            }
            return out;
        }
    }
    p.to_path_buf()
}

/// `p` without `.` and `..`, by its words alone; `None` when it leaves `/`.
fn plain_path(p: &Path) -> Option<PathBuf> {
    let mut out = PathBuf::from("/");
    for c in p.components() {
        match c {
            std::path::Component::RootDir | std::path::Component::CurDir => {}
            std::path::Component::Normal(n) => out.push(n),
            std::path::Component::ParentDir => {
                if !out.pop() {
                    return None;
                }
            }
            std::path::Component::Prefix(_) => return None,
        }
    }
    Some(out)
}

impl CheckCtx {
    /// A host path from the rendered file, moved from the mirror to the
    /// worktree, or `None` when it is outside both.
    pub fn host_path(&self, p: &str) -> Option<PathBuf> {
        if !Path::new(p).is_absolute() {
            return None;
        }
        let path = &plain_path(Path::new(p))?;
        let mirror = canonical(&self.mirror);
        let wt = canonical(&self.worktree);
        let c = canonical(path);
        let mapped = if let Ok(rest) = c.strip_prefix(&mirror) {
            canonical(&wt.join(rest))
        } else if let Ok(rest) = path.strip_prefix(&self.mirror) {
            canonical(&wt.join(rest))
        } else {
            c
        };
        (mapped == wt || mapped.starts_with(&wt)).then_some(mapped)
    }
}

fn socketish(p: &str) -> bool {
    let l = p.to_ascii_lowercase();
    l.ends_with(".sock")
        || l.contains("docker.sock")
        || l.contains("/var/run/docker")
        || l.contains("podman.sock")
        || l.ends_with("/run/docker")
}

fn nonempty(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::String(s) => !s.trim().is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(m) => !m.is_empty(),
        Value::Number(_) => true,
    }
}

/// The settings of a service the runner takes. Anything else in the file is
/// refused by name, so a setting Compose gains later is refused too until
/// it is added here.
pub const SERVICE_KEYS: &[&str] = &[
    "annotations",
    "attach",
    "build",
    "cap_drop",
    "command",
    "configs",
    "container_name",
    "cpu_count",
    "cpu_percent",
    "cpu_period",
    "cpu_quota",
    "cpu_shares",
    "cpus",
    "cpuset",
    "depends_on",
    "deploy",
    "develop",
    "dns",
    "dns_opt",
    "dns_search",
    "domainname",
    "entrypoint",
    "env_file",
    "environment",
    "expose",
    "extra_hosts",
    "group_add",
    "healthcheck",
    "hostname",
    "image",
    "init",
    "ipc",
    "labels",
    "links",
    "logging",
    "mac_address",
    "mem_limit",
    "mem_reservation",
    "mem_swappiness",
    "memswap_limit",
    "network_mode",
    "networks",
    "oom_kill_disable",
    "pids_limit",
    "platform",
    "ports",
    "privileged",
    "profiles",
    "pull_policy",
    "read_only",
    "restart",
    "scale",
    "secrets",
    "shm_size",
    "stdin_open",
    "stop_grace_period",
    "stop_signal",
    "sysctls",
    "tmpfs",
    "tty",
    "ulimits",
    "use_api_socket",
    "user",
    "volumes",
    "volumes_from",
    "working_dir",
];
const BUILD_KEYS: &[&str] = &[
    "additional_contexts",
    "args",
    "cache_from",
    "cache_to",
    "context",
    "dockerfile",
    "dockerfile_inline",
    "extra_hosts",
    "labels",
    "network",
    "no_cache",
    "platforms",
    "privileged",
    "pull",
    "shm_size",
    "tags",
    "target",
];
const TOP_KEYS: &[&str] = &[
    "configs", "name", "networks", "secrets", "services", "version", "volumes",
];
const VOLUME_KEYS: &[&str] = &["driver", "driver_opts", "external", "labels", "name"];
const NETWORK_KEYS: &[&str] = &[
    "attachable",
    "driver",
    "enable_ipv4",
    "enable_ipv6",
    "external",
    "internal",
    "ipam",
    "labels",
    "name",
];
const FILE_KEYS: &[&str] = &["content", "external", "file", "labels", "name"];
const DEPLOY_KEYS: &[&str] = &[
    "endpoint_mode",
    "labels",
    "mode",
    "placement",
    "replicas",
    "resources",
    "restart_policy",
    "rollback_config",
    "update_config",
];
const RESOURCE_KEYS: &[&str] = &["cpus", "memory", "pids"];

/// Rights every container goes without: none of them is needed to run a
/// database, a cache or a queue.
pub const DROPPED: &[&str] = &[
    "AUDIT_WRITE",
    "MKNOD",
    "NET_RAW",
    "SETFCAP",
    "SETPCAP",
    "SYS_CHROOT",
];
/// Nothing in a container gains rights its first process didn't have.
pub const NO_NEW_PRIVILEGES: &str = "no-new-privileges:true";

/// A setting's name as a refusal repeats it: short and plain.
fn shown(k: &str) -> String {
    k.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .take(40)
        .collect()
}

/// The first setting of `v` that isn't in `known`. Empty ones and `x-` ones
/// (Compose ignores those) don't count.
fn unknown(v: &Value, known: &[&str]) -> Option<String> {
    v.as_object()?
        .iter()
        .find(|(k, x)| nonempty(x) && !k.starts_with("x-") && !known.contains(&k.as_str()))
        .map(|(k, _)| shown(k))
}

/// An on or off setting: only a real `true` or `false`. Text (a variable's
/// value) is `Err`: Compose reads some text as true.
fn flag(v: &Value) -> Result<bool, ()> {
    match v {
        Value::Null => Ok(false),
        Value::Bool(b) => Ok(*b),
        _ => Err(()),
    }
}

/// Refuses `what` when it is on, and when it isn't a plain true or false.
fn must_be_off(service: &str, v: &Value, key: &str, what: &str) -> Result<(), Refusal> {
    match flag(v) {
        Ok(false) => Ok(()),
        Ok(true) => Err(Refusal::new(service, what)),
        Err(()) => Err(Refusal::new(
            service,
            &format!("{key} to something other than a plain true or false"),
        )),
    }
}

/// The policy (section 4.3, step 3), on the rendered and resolved file.
/// The first refusal ends the check.
pub fn check(cfg: &Value, ctx: &CheckCtx) -> Result<(), Refusal> {
    if let Some(k) = unknown(cfg, TOP_KEYS) {
        return Err(Refusal::new(
            "",
            &format!("{k}, which the runner doesn't take"),
        ));
    }
    let services = cfg["services"]
        .as_object()
        .ok_or_else(|| Refusal::new("", "no services"))?;
    if services.is_empty() {
        return Err(Refusal::new("", "no services"));
    }
    for (name, s) in services {
        check_service(name, s, ctx)?;
    }
    if let Some(vols) = cfg["volumes"].as_object() {
        for (name, v) in vols {
            check_volume(&shown(name), v)?;
        }
    }
    if let Some(nets) = cfg["networks"].as_object() {
        for (name, n) in nets {
            let name = shown(name);
            let r = |a: String| Err(Refusal::new("", &a));
            must_be_off(
                "",
                &n["external"],
                "external",
                &format!("an external network ({name})"),
            )?;
            if n["driver"].as_str() == Some("host") {
                return r(format!("a host network ({name})"));
            }
            if nonempty(&n["driver"]) && n["driver"].as_str() != Some("bridge") {
                return r(format!("a network driver other than bridge ({name})"));
            }
            if let Some(k) = unknown(n, NETWORK_KEYS) {
                return r(format!("{k} on a network ({name})"));
            }
        }
    }
    for top in ["secrets", "configs"] {
        if let Some(m) = cfg[top].as_object() {
            for (name, x) in m {
                let name = shown(name);
                let r = |a: String| Err(Refusal::new("", &a));
                must_be_off(
                    "",
                    &x["external"],
                    "external",
                    &format!("an external {top} entry ({name})"),
                )?;
                if let Some(k) = unknown(x, FILE_KEYS) {
                    return r(format!("{k} on a {top} entry ({name})"));
                }
                if nonempty(&x["file"])
                    && x["file"].as_str().and_then(|f| ctx.host_path(f)).is_none()
                {
                    return r(format!("a {top} file outside the repository ({name})"));
                }
            }
        }
    }
    Ok(())
}

fn check_volume(name: &str, v: &Value) -> Result<(), Refusal> {
    let r = |a: String| Err(Refusal::new("", &a));
    must_be_off(
        "",
        &v["external"],
        "external",
        &format!("an external volume ({name})"),
    )?;
    if nonempty(&v["driver_opts"]["device"]) {
        return r(format!("a volume with a device bind ({name})"));
    }
    if nonempty(&v["driver_opts"]) {
        return r(format!("a volume with driver options ({name})"));
    }
    if nonempty(&v["driver"]) && v["driver"].as_str() != Some("local") {
        return r(format!("a volume driver other than local ({name})"));
    }
    if let Some(k) = unknown(v, VOLUME_KEYS) {
        return r(format!("{k} on a volume ({name})"));
    }
    Ok(())
}

fn check_service(n: &str, s: &Value, ctx: &CheckCtx) -> Result<(), Refusal> {
    let r = |a: &str| Err(Refusal::new(n, a));
    must_be_off(n, &s["privileged"], "privileged", "privileged")?;
    must_be_off(
        n,
        &s["use_api_socket"],
        "use_api_socket",
        "the Docker socket (use_api_socket)",
    )?;
    if nonempty(&s["network_mode"]) {
        let m = s["network_mode"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if m == "host" {
            return r("network_mode: host");
        }
        if !matches!(m.as_str(), "none" | "bridge") {
            return r("network_mode: another container's network");
        }
    }
    for (k, fine) in [
        ("pid", &[][..]),
        ("ipc", &["private", "none", "shareable"][..]),
        ("uts", &[][..]),
        ("cgroup", &["private"][..]),
    ] {
        if nonempty(&s[k]) && !s[k].as_str().is_some_and(|v| fine.contains(&v)) {
            return r(&format!("{k}: host"));
        }
    }
    if let Some(k) = unknown(s, SERVICE_KEYS) {
        // `cgroup: private` is the default and passed the check above.
        if k != "cgroup" {
            return r(&k);
        }
    }
    if let Some(k) = unknown(&s["deploy"], DEPLOY_KEYS) {
        return r(&format!("deploy.{k}"));
    }
    for part in ["limits", "reservations"] {
        if let Some(k) = unknown(&s["deploy"]["resources"][part], RESOURCE_KEYS) {
            return r(&format!("deploy.resources.{part}.{k}"));
        }
    }
    if let Some(m) = s["sysctls"].as_object() {
        if m.keys().any(|k| !k.starts_with("net.")) {
            return r("sysctls outside net.");
        }
    } else if nonempty(&s["sysctls"]) {
        return r("sysctls outside net.");
    }
    match &s["volumes_from"] {
        Value::Null => {}
        Value::Array(a)
            if a.iter()
                .all(|v| v.as_str().is_some_and(|x| !x.starts_with("container:"))) => {}
        _ => return r("volumes_from another container"),
    }
    let list = |k: &str| match &s[k] {
        Value::Null => Ok(vec![]),
        Value::Array(a) => Ok(a.clone()),
        _ => Err(Refusal::new(n, &format!("{k} in a form it can't read"))),
    };
    for v in list("volumes")? {
        check_mount(n, &v, ctx)?;
    }
    for e in list("env_file")? {
        let p = e.as_str().or_else(|| e["path"].as_str()).unwrap_or("");
        if ctx.host_path(p).is_none() {
            return r("an env_file outside the repository");
        }
    }
    let has_build = nonempty(&s["build"]);
    if has_build {
        check_build(n, &s["build"], ctx)?;
    }
    let image = match &s["image"] {
        Value::Null => "",
        Value::String(i) => i.as_str(),
        _ => return r("an image it can't read"),
    };
    if image.is_empty() && !has_build {
        return r("no image");
    }
    if !image.is_empty() && !has_build && !image_allowed(image, &ctx.registries) {
        return r(&format!(
            "an image outside your team's registries ({})",
            runner_api::services::image_repository(image)
        ));
    }
    Ok(())
}

fn check_mount(n: &str, v: &Value, ctx: &CheckCtx) -> Result<(), Refusal> {
    let r = |a: &str| Err(Refusal::new(n, a));
    let source = v["source"].as_str().unwrap_or("");
    match v["type"].as_str().unwrap_or("") {
        "bind" => {
            if socketish(source) {
                return r("a bind mount of the Docker socket");
            }
            if ctx.host_path(source).is_none() {
                return r("a bind mount of a host folder outside the repository");
            }
            let p = &v["bind"]["propagation"];
            if nonempty(p) && !matches!(p.as_str(), Some("private" | "rprivate")) {
                return r("a bind mount with its own propagation");
            }
        }
        "npipe" => return r("a bind mount of the Docker socket"),
        "volume" => {
            if source.contains('/') || source.contains('$') {
                return r("a volume with a path for a name");
            }
        }
        "tmpfs" => {}
        "image" => {
            if !image_allowed(source, &ctx.registries) {
                return r("a mounted image outside your team's registries");
            }
        }
        _ => return r("a mount type the runner doesn't take"),
    }
    Ok(())
}

fn check_build(n: &str, b: &Value, ctx: &CheckCtx) -> Result<(), Refusal> {
    let r = |a: &str| Err(Refusal::new(n, a));
    if !ctx.builds {
        return r("build (builds aren't allowed by your team)");
    }
    match flag(&b["privileged"]) {
        Ok(false) => {}
        _ => return r("a privileged or host-network build"),
    }
    if nonempty(&b["network"]) && !matches!(b["network"].as_str(), Some("default" | "none")) {
        return r("a privileged or host-network build");
    }
    if let Some(k) = unknown(b, BUILD_KEYS) {
        return r(&format!("build.{k}"));
    }
    let context = b["context"].as_str().unwrap_or("");
    let Some(dir) = ctx.host_path(context) else {
        return r("a build context outside the repository");
    };
    if nonempty(&b["dockerfile"]) {
        let f = b["dockerfile"].as_str().unwrap_or("");
        if ctx.host_path(&dir.join(f).to_string_lossy()).is_none() {
            return r("a Dockerfile outside the repository");
        }
    }
    match &b["additional_contexts"] {
        Value::Null => {}
        Value::Object(extra) => {
            for v in extra.values() {
                let p = v.as_str().unwrap_or("");
                let fine = if let Some(image) = p.strip_prefix("docker-image://") {
                    image_allowed(image, &ctx.registries)
                } else {
                    p.starts_with("service:")
                        || p.starts_with("https://")
                        || ctx.host_path(p).is_some()
                };
                if !fine {
                    return r("a build context outside the repository");
                }
            }
        }
        _ => return r("build.additional_contexts"),
    }
    Ok(())
}

/// The second check, on the one file Compose made of the checked file and
/// the override: the same policy, and that what the runner added is there
/// and nothing is left for Compose to resolve.
pub fn check_final(cfg: &Value, ctx: &CheckCtx, project: &str) -> Result<(), Refusal> {
    if !settled(cfg) {
        return Err(Refusal::new("", "a value that isn't settled"));
    }
    let mut rest = cfg.clone();
    let services = rest["services"]
        .as_object_mut()
        .ok_or_else(|| Refusal::new("", "no services"))?;
    for (n, s) in services.iter_mut() {
        let Some(o) = s.as_object_mut() else {
            return Err(Refusal::new(n, "nothing"));
        };
        if o.remove("security_opt") != Some(json!([NO_NEW_PRIVILEGES])) {
            return Err(Refusal::new(n, "security_opt"));
        }
        let dropped = o.get("cap_drop").and_then(|c| c.as_array());
        if !DROPPED
            .iter()
            .all(|c| dropped.is_some_and(|d| d.iter().any(|x| x == c)))
        {
            return Err(Refusal::new(n, "cap_drop"));
        }
        let local = |p: &Value| p["host_ip"] == "127.0.0.1" && !nonempty(&p["published"]);
        match o.get("ports") {
            None | Some(Value::Null) => {}
            Some(Value::Array(a)) if a.iter().all(local) => {}
            _ => return Err(Refusal::new(n, "a port open to other machines")),
        }
        if nonempty(o.get("container_name").unwrap_or(&Value::Null)) {
            return Err(Refusal::new(n, "container_name"));
        }
    }
    for top in ["volumes", "networks"] {
        for (k, v) in cfg[top].as_object().into_iter().flatten() {
            if v["name"].as_str() != Some(format!("{project}_{k}").as_str()) {
                return Err(Refusal::new(
                    "",
                    &format!("a name of its own in {top} ({})", shown(k)),
                ));
            }
        }
    }
    check(&rest, ctx)
}

/// Every `$` is doubled, so Compose has nothing left to resolve.
fn settled(v: &Value) -> bool {
    match v {
        Value::String(s) => !s.replace("$$", "").contains('$'),
        Value::Array(a) => a.iter().all(settled),
        Value::Object(m) => m.values().all(settled),
        _ => true,
    }
}

/// The container ports a service serves on: its `ports` targets and its
/// `expose` entries.
pub fn container_ports(s: &Value) -> Vec<u16> {
    let mut v: Vec<u16> = Vec::new();
    for p in s["ports"].as_array().cloned().unwrap_or_default() {
        let t = p["target"]
            .as_u64()
            .map(|t| t as u16)
            .or_else(|| p.as_str().and_then(runner_api::services::container_port))
            .or_else(|| p.as_u64().map(|t| t as u16));
        v.extend(t);
    }
    for e in s["expose"].as_array().cloned().unwrap_or_default() {
        let t = e
            .as_str()
            .and_then(|x| {
                x.split(['/', '-'])
                    .next()
                    .and_then(|n| n.parse::<u16>().ok())
            })
            .or_else(|| e.as_u64().map(|t| t as u16));
        v.extend(t);
    }
    v.retain(|p| *p > 0);
    v.sort_unstable();
    v.dedup();
    v
}

/// The checked file as it runs: host paths moved from the mirror to the
/// worktree, what the runner decides itself removed (ports, restarts, logs,
/// labels, copies), fixed names removed (Compose names volumes, networks,
/// containers and built images after the round's project, so a round only
/// ever touches its own), and `$` escaped.
pub fn sanitize(cfg: &Value, ctx: &CheckCtx) -> Value {
    let mut c = cfg.clone();
    if let Some(m) = c.as_object_mut() {
        m.remove("name");
    }
    for top in ["volumes", "networks", "secrets", "configs"] {
        // `get_mut`, since indexing would add the section, empty.
        for v in c
            .get_mut(top)
            .and_then(|t| t.as_object_mut())
            .into_iter()
            .flat_map(|m| m.values_mut())
        {
            if let Some(o) = v.as_object_mut() {
                o.remove("name");
                o.remove("labels");
            }
        }
    }
    if let Some(svcs) = c.get_mut("services").and_then(|s| s.as_object_mut()) {
        for s in svcs.values_mut() {
            let Some(o) = s.as_object_mut() else { continue };
            for k in [
                "annotations",
                "container_name",
                "develop",
                "labels",
                "logging",
                "ports",
                "restart",
                "scale",
            ] {
                o.remove(k);
            }
            if let Some(d) = o.get_mut("deploy").and_then(|d| d.as_object_mut()) {
                for k in ["labels", "mode", "replicas", "restart_policy"] {
                    d.remove(k);
                }
            }
            // A built image is the round's own, and no build cache is read
            // or written anywhere else.
            if o.get("build").is_some_and(nonempty) {
                o.remove("image");
            }
            if let Some(vols) = o.get_mut("volumes").and_then(|v| v.as_array_mut()) {
                for v in vols {
                    if v["type"].as_str() == Some("bind") {
                        if let Some(p) = v["source"].as_str().and_then(|p| ctx.host_path(p)) {
                            v["source"] = json!(p.to_string_lossy());
                        }
                    }
                }
            }
            // env files stay in the mirror: the server's copy is read.
            if let Some(b) = o.get_mut("build").and_then(|b| b.as_object_mut()) {
                if let Some(p) = b
                    .get("context")
                    .and_then(|p| p.as_str())
                    .and_then(|p| ctx.host_path(p))
                {
                    b.insert("context".into(), json!(p.to_string_lossy()));
                }
                for k in ["cache_from", "cache_to", "labels", "tags"] {
                    b.remove(k);
                }
            }
        }
    }
    escape_all(&c)
}

/// A memory size as Compose writes it (`512m`, `2g`, `1073741824`), in MB.
pub fn memory_mb(v: &Value) -> Option<u64> {
    if let Some(n) = v.as_u64() {
        return Some(n / 1_000_000);
    }
    let s = v.as_str()?.trim().to_ascii_lowercase();
    let split = s
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(s.len());
    let n: f64 = s[..split].parse().ok()?;
    let mb = match s[split..].trim_end_matches('b') {
        "" => n / 1_000_000.0,
        "k" => n / 1000.0,
        "m" => n,
        "g" => n * 1000.0,
        _ => return None,
    };
    Some(mb.round() as u64)
}

/// The labels a round's containers and volumes get.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Labels {
    pub run_id: String,
    pub round: u32,
    pub epoch: u64,
}

/// The generated override: ports on 127.0.0.1 with ephemeral host ports,
/// CPU and memory limits from the grant, the round's labels, and reduced
/// rights ([`DROPPED`], [`NO_NEW_PRIVILEGES`]). Refuses when
/// the services' own memory limits add up past the grant.
pub fn override_file(cfg: &Value, g: &Grant, l: &Labels) -> Result<Value, Refusal> {
    let svcs = cfg["services"].as_object().cloned().unwrap_or_default();
    let cap_mb = u64::from(g.memory_gb) * 1000;
    let mut asked: u64 = 0;
    let mut unset: Vec<String> = Vec::new();
    for (n, s) in &svcs {
        match memory_mb(&s["deploy"]["resources"]["limits"]["memory"])
            .or_else(|| memory_mb(&s["mem_limit"]))
        {
            Some(m) => asked += m,
            None => unset.push(n.clone()),
        }
    }
    if asked > cap_mb {
        return Err(Refusal::new(
            "",
            &format!(
                "memory limits that add up to {:.1} GB, past the {} GB this round may use",
                asked as f64 / 1000.0,
                g.memory_gb
            ),
        ));
    }
    let share = if unset.is_empty() {
        0
    } else {
        ((cap_mb - asked) / unset.len() as u64).max(64)
    };
    let mut out = Map::new();
    let labels = json!({
        LABEL_RUN: l.run_id,
        LABEL_ROUND: l.round.to_string(),
        LABEL_EPOCH: l.epoch.to_string(),
    });
    for (n, s) in &svcs {
        let own = memory_mb(&s["deploy"]["resources"]["limits"]["memory"])
            .or_else(|| memory_mb(&s["mem_limit"]));
        let mem = own.unwrap_or(share).min(cap_mb).max(64);
        let own_cpus = s["deploy"]["resources"]["limits"]["cpus"]
            .as_str()
            .and_then(|c| c.parse::<f64>().ok())
            .or_else(|| s["deploy"]["resources"]["limits"]["cpus"].as_f64())
            .or_else(|| s["cpus"].as_f64());
        let cpus = own_cpus
            .unwrap_or(f64::from(g.cpus))
            .min(f64::from(g.cpus))
            .max(0.1);
        let mut svc = Map::new();
        let ports: Vec<Value> = container_ports(s)
            .iter()
            .map(|p| json!({"target": p, "host_ip": "127.0.0.1", "protocol": "tcp", "mode": "ingress"}))
            .collect();
        if !ports.is_empty() {
            svc.insert("ports".into(), Value::Array(ports));
        }
        svc.insert(
            "deploy".into(),
            json!({"resources": {"limits": {"cpus": format!("{cpus}"), "memory": format!("{mem}m")}}}),
        );
        svc.insert("labels".into(), labels.clone());
        svc.insert("restart".into(), json!("no"));
        svc.insert("security_opt".into(), json!([NO_NEW_PRIVILEGES]));
        svc.insert("cap_drop".into(), json!(DROPPED));
        out.insert(n.clone(), Value::Object(svc));
    }
    let mut file = json!({ "services": out });
    if let Some(vols) = cfg["volumes"].as_object() {
        let mut v = Map::new();
        for n in vols.keys() {
            v.insert(n.clone(), json!({"labels": labels}));
        }
        file["volumes"] = Value::Object(v);
    }
    Ok(file)
}

/// `docker compose … up`.
pub fn up_args(
    project: &str,
    project_dir: &Path,
    files: &[PathBuf],
    env_file: &Path,
    services: &[String],
    pull_never: bool,
) -> Vec<String> {
    let mut a: Vec<String> = vec![
        "compose".into(),
        "-p".into(),
        project.into(),
        "--project-directory".into(),
        project_dir.to_string_lossy().into(),
        "--env-file".into(),
        env_file.to_string_lossy().into(),
    ];
    for f in files {
        a.push("-f".into());
        a.push(f.to_string_lossy().into());
    }
    a.extend(
        [
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            &runner_api::services::WAIT_SECONDS.to_string(),
            "--pull",
            if pull_never { "never" } else { "missing" },
            "--quiet-pull",
            "--no-build",
        ]
        .iter()
        .map(|s| s.to_string()),
    );
    a.extend(services.iter().cloned());
    a
}

/// `up` when the team allows builds: the same with `--build` in place of
/// `--no-build`.
pub fn with_builds(mut a: Vec<String>) -> Vec<String> {
    if let Some(i) = a.iter().position(|x| x == "--no-build") {
        a[i] = "--build".into();
    }
    a
}

/// `docker compose -p <project> down -v --remove-orphans --rmi local`.
pub fn down_args(project: &str) -> Vec<String> {
    [
        "compose",
        "-p",
        project,
        "down",
        "-v",
        "--remove-orphans",
        "--rmi",
        "local",
        "--timeout",
        "10",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

/// Files of the project, for commands that need its model (ps, logs).
pub fn project_args(
    project: &str,
    project_dir: &Path,
    files: &[PathBuf],
    env_file: &Path,
) -> Vec<String> {
    let mut a: Vec<String> = vec![
        "compose".into(),
        "-p".into(),
        project.into(),
        "--project-directory".into(),
        project_dir.to_string_lossy().into(),
        "--env-file".into(),
        env_file.to_string_lossy().into(),
    ];
    for f in files {
        a.push("-f".into());
        a.push(f.to_string_lossy().into());
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::services::{EngineChoice, PullChoice};

    struct MapSource(BTreeMap<String, String>);
    impl Source for MapSource {
        fn read(&self, path: &str) -> Option<Vec<u8>> {
            self.0.get(path).map(|s| s.as_bytes().to_vec())
        }
    }

    fn ctx() -> CheckCtx {
        CheckCtx {
            worktree: PathBuf::from("/nonexistent-ch/work/run_1"),
            mirror: PathBuf::from("/nonexistent-ch/run/run_1/services/mirror"),
            registries: vec!["docker.io/library/*".into(), "ghcr.io/acme/*".into()],
            builds: false,
        }
    }

    /// A rendered file with one service, `postgres`, plus `extra`.
    fn one(extra: Value) -> Value {
        let mut s = json!({
            "image": "postgres:16.4",
            "environment": {"POSTGRES_PASSWORD": "postgres"},
            "volumes": [{"type": "volume", "source": "pgdata", "target": "/var/lib/postgresql/data"}],
            "ports": [{"mode": "ingress", "target": 5432, "published": "5432", "protocol": "tcp"}],
        });
        for (k, v) in extra.as_object().unwrap() {
            s[k] = v.clone();
        }
        json!({"name": "x", "services": {"postgres": s}, "volumes": {"pgdata": {}}})
    }

    fn refused(extra: Value) -> String {
        check(&one(extra), &ctx()).unwrap_err().line()
    }

    #[test]
    fn a_checked_file_gains_no_sections() {
        let ctx = CheckCtx {
            worktree: "/w".into(),
            mirror: "/m".into(),
            registries: vec![],
            builds: false,
        };
        let cfg = json!({"name": "x", "services": {"db": {"image": "postgres:16"}}});
        assert_eq!(
            sanitize(&cfg, &ctx),
            json!({"services": {"db": {"image": "postgres:16"}}})
        );
    }

    #[test]
    fn what_compose_stopped_at_is_said_without_values() {
        let out = |code, stdout: &str, stderr: &str| super::super::docker::Out {
            code,
            stdout: stdout.into(),
            stderr: stderr.into(),
        };
        assert_eq!(
            read_back(&out(0, "{\"a\": 1}", "")).unwrap(),
            json!({"a": 1})
        );
        let e = read_back(&out(
            15,
            "",
            "validating /x/s3cret/f.json: services.hunter2.deploy.resources.limits.cpus must be a number, not hunter2",
        ))
        .unwrap_err();
        assert!(
            e.ends_with("stopped at services.*.deploy.resources.limits.cpus."),
            "{e}"
        );
        assert!(!e.contains("hunter2") && !e.contains("s3cret"), "{e}");
        let e = read_back(&out(
            1,
            "",
            "validating /run/services/c.json: configs must be a mapping",
        ))
        .unwrap_err();
        assert!(e.ends_with("stopped at configs."), "{e}");
        let e = read_back(&out(1, "", "it went wrong: hunter2")).unwrap_err();
        assert!(e.ends_with("ended with code 1."), "{e}");
        let e = read_back(&out(0, "hunter2 {}", "")).unwrap_err();
        assert!(e.contains("line 1") && !e.contains("hunter2"), "{e}");
    }

    #[test]
    fn a_plain_file_passes() {
        assert_eq!(check(&one(json!({})), &ctx()), Ok(()));
        let inside = json!({"volumes": [{"type": "bind", "source": "/nonexistent-ch/run/run_1/services/mirror/db/init.sql", "target": "/docker-entrypoint-initdb.d/init.sql"}]});
        assert_eq!(check(&one(inside), &ctx()), Ok(()));
    }

    #[test]
    fn every_dangerous_attribute_is_refused_by_name() {
        let cases: Vec<(Value, &str)> = vec![
            (
                json!({"privileged": true}),
                "service postgres sets privileged",
            ),
            (json!({"network_mode": "host"}), "network_mode: host"),
            (
                json!({"network_mode": "service:redis"}),
                "another container's network",
            ),
            (json!({"pid": "host"}), "pid: host"),
            (json!({"ipc": "host"}), "ipc: host"),
            (json!({"uts": "host"}), "uts: host"),
            (json!({"cap_add": ["SYS_ADMIN"]}), "sets cap_add"),
            (
                json!({"devices": [{"source": "/dev/kvm", "target": "/dev/kvm"}]}),
                "sets devices",
            ),
            (
                json!({"security_opt": ["seccomp:unconfined"]}),
                "sets security_opt",
            ),
            (json!({"userns_mode": "host"}), "sets userns_mode"),
            (
                json!({"cgroup_parent": "m-executor-abcd"}),
                "sets cgroup_parent",
            ),
            (
                json!({"provider": {"type": "awesomecloud", "options": {}}}),
                "sets provider",
            ),
            (
                json!({"volumes": [{"type": "bind", "source": "/Users/dana/.ssh", "target": "/root/.ssh"}]}),
                "a host folder outside the repository",
            ),
            (
                json!({"volumes": [{"type": "bind", "source": "/var/run/docker.sock", "target": "/var/run/docker.sock"}]}),
                "the Docker socket",
            ),
            (
                json!({"volumes": [{"type": "bind", "source": "/Users/dana/.docker/run/docker.sock", "target": "/s"}]}),
                "the Docker socket",
            ),
            (json!({"use_api_socket": true}), "the Docker socket"),
            (
                json!({"env_file": [{"path": "/Users/dana/.aws/credentials", "required": true}]}),
                "an env_file outside",
            ),
            (
                json!({"build": {"context": "/nonexistent-ch/run/run_1/services/mirror", "dockerfile": "Dockerfile"}}),
                "build (builds aren't allowed",
            ),
            (
                json!({"image": "evil/postgres:16"}),
                "an image outside your team's registries (docker.io/evil/postgres)",
            ),
            (
                json!({"image": "quay.io/x/y:1"}),
                "an image outside your team's registries",
            ),
        ];
        for (extra, want) in cases {
            let got = refused(extra.clone());
            assert!(got.contains(want), "{extra}: {got}");
            // The refusal never repeats a value from the file.
            assert!(
                !got.contains("SYS_ADMIN") && !got.contains("seccomp"),
                "{got}"
            );
        }
        // On or off is a real true or false, never text.
        for k in ["privileged", "use_api_socket"] {
            for v in [json!("true"), json!("false"), json!(1), json!([true])] {
                let got = refused(json!({ k: v }));
                assert!(got.contains("plain true or false"), "{k} {v}: {got}");
            }
            assert_eq!(check(&one(json!({ k: false })), &ctx()), Ok(()));
        }
        // A setting the runner doesn't know is refused by name.
        for (k, v) in [
            ("device_cgroup_rules", json!(["c 1:3 r"])),
            ("runtime", json!("other")),
            ("post_start", json!([{"command": ["true"]}])),
            ("gpus", json!("all")),
            ("credential_spec", json!({"file": "x"})),
            ("a_setting_from_next_year", json!(true)),
        ] {
            assert!(
                refused(json!({ k: v })).contains(&format!("sets {k}")),
                "{k}"
            );
        }
        for (extra, want) in [
            (
                json!({"deploy": {"resources": {"reservations": {"devices": [{"driver": "x"}]}}}}),
                "deploy.resources.reservations.devices",
            ),
            (json!({"sysctls": {"kernel.shmmax": "1"}}), "sysctls"),
            (json!({"network_mode": "other_project"}), "network_mode"),
            (json!({"pid": "service:x"}), "pid"),
            (
                json!({"volumes": [{"type": "bind", "source": "/nonexistent-ch/work/run_1/../../../etc", "target": "/x"}]}),
                "outside the repository",
            ),
            (
                json!({"volumes": [{"type": "volume", "source": "/etc", "target": "/x"}]}),
                "a path for a name",
            ),
            (json!({"volumes": "a:/b"}), "can't read"),
        ] {
            let got = refused(extra);
            assert!(got.contains(want), "{got}");
        }
        // Compose's own empty values and x- notes are fine.
        let quiet = json!({"command": null, "entrypoint": null, "x-note": "hello", "gpus": []});
        assert_eq!(check(&one(quiet), &ctx()), Ok(()));
        // A volume's device bind and external volumes, file-wide.
        let mut c = one(json!({}));
        c["volumes"]["pgdata"] = json!({"driver": "local", "driver_opts": {"type": "none", "o": "bind", "device": "/Users/dana"}});
        assert!(check(&c, &ctx())
            .unwrap_err()
            .line()
            .contains("a volume with a device bind (pgdata)"));
        c["volumes"]["pgdata"] = json!({"external": true});
        assert!(check(&c, &ctx())
            .unwrap_err()
            .line()
            .contains("external volume"));
        for v in [
            json!({"external": "true"}),
            json!({"driver": "other"}),
            json!({"driver_opts": {"type": "tmpfs"}}),
            json!({"a_new_setting": 1}),
        ] {
            c["volumes"]["pgdata"] = v.clone();
            assert!(check(&c, &ctx()).is_err(), "{v}");
        }
        for (top, v) in [
            ("networks", json!({"a": {"driver": "macvlan"}})),
            ("networks", json!({"a": {"driver_opts": {"parent": "en0"}}})),
            ("secrets", json!({"a": {"environment": "HOME"}})),
            ("models", json!({"a": {"model": "x"}})),
        ] {
            let mut c = one(json!({}));
            c[top] = v.clone();
            assert!(check(&c, &ctx()).is_err(), "{top} {v}");
        }
    }

    #[test]
    fn a_round_touches_only_names_of_its_own() {
        let mut c = one(json!({
            "container_name": "db", "scale": 3, "labels": {"a": "b"},
            "logging": {"driver": "syslog"},
            "build": {"context": "/nonexistent-ch/run/run_1/services/mirror", "tags": ["postgres:16"], "cache_to": ["type=local,dest=/x"]},
        }));
        c["volumes"]["pgdata"] = json!({"name": "my_dev_data", "labels": {"a": "b"}});
        c["networks"] = json!({"default": {"name": "shared"}});
        let s = sanitize(&c, &ctx());
        assert_eq!(s["volumes"]["pgdata"], json!({}));
        assert_eq!(s["networks"]["default"], json!({}));
        let pg = &s["services"]["postgres"];
        for k in ["container_name", "scale", "labels", "logging", "image"] {
            assert!(pg.get(k).is_none(), "{k}");
        }
        assert_eq!(
            pg["build"],
            json!({"context": "/nonexistent-ch/work/run_1"})
        );
    }

    #[test]
    fn builds_when_allowed_stay_in_the_repository() {
        let mut cx = ctx();
        cx.builds = true;
        let ok =
            one(json!({"build": {"context": "/nonexistent-ch/run/run_1/services/mirror/api"}}));
        assert_eq!(check(&ok, &cx), Ok(()));
        let out = one(json!({"build": {"context": "/Users/dana"}}));
        assert!(check(&out, &cx)
            .unwrap_err()
            .line()
            .contains("build context outside"));
        let ssh = one(
            json!({"build": {"context": "/nonexistent-ch/run/run_1/services/mirror", "ssh": ["default"]}}),
        );
        assert!(check(&ssh, &cx).unwrap_err().line().contains("build.ssh"));
        for (k, v) in [
            ("network", json!("host")),
            ("network", json!("container:x")),
            ("privileged", json!("true")),
            ("dockerfile", json!("../../../../etc/x")),
            ("entitlements", json!(["security.insecure"])),
            ("additional_contexts", json!({"a": "/Users/dana"})),
            ("additional_contexts", json!({"a": "docker-image://evil/x"})),
        ] {
            let mut b = json!({"context": "/nonexistent-ch/run/run_1/services/mirror"});
            b[k] = v.clone();
            assert!(check(&one(json!({ "build": b })), &cx).is_err(), "{k} {v}");
        }
    }

    #[test]
    fn include_and_extends_must_be_local_and_inside() {
        let dir = std::env::temp_dir().join(format!("ch-mirror-{}", rand::random::<u32>()));
        let src = |files: &[(&str, &str)]| {
            MapSource(
                files
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            )
        };
        let s = src(&[
            ("docker-compose.yml", "include:\n  - infra/db.yml\nservices:\n  web:\n    image: node:22\n    env_file: .env.test\n    extends:\n      file: common.yml\n      service: base\n"),
            ("infra/db.yml", "services:\n  db:\n    image: postgres:16\n"),
            ("common.yml", "services:\n  base:\n    image: node:22\n"),
            (".env.test", "A=1\n"),
        ]);
        let mut got = mirror(&s, "docker-compose.yml", &dir).unwrap();
        got.sort();
        assert_eq!(
            got,
            vec![
                ".env.test",
                "common.yml",
                "docker-compose.yml",
                "infra/db.yml"
            ]
        );
        assert!(dir.join("infra/db.yml").exists());
        let remote = src(&[(
            "compose.yaml",
            "include:\n  - oci://registry.example/acme/stack:1\n",
        )]);
        assert!(mirror(&remote, "compose.yaml", &dir)
            .unwrap_err()
            .line()
            .contains("a remote include"));
        let git = src(&[(
            "compose.yaml",
            "include:\n  - path: https://github.com/acme/stack.git\n",
        )]);
        assert!(mirror(&git, "compose.yaml", &dir)
            .unwrap_err()
            .line()
            .contains("a remote include"));
        let up = src(&[("compose.yaml", "include:\n  - ../../outside.yml\n")]);
        assert!(mirror(&up, "compose.yaml", &dir)
            .unwrap_err()
            .line()
            .contains("leaves the repository"));
        let ext = src(&[(
            "compose.yaml",
            "services:\n  a:\n    extends:\n      file: /etc/compose.yml\n      service: x\n",
        )]);
        assert!(mirror(&ext, "compose.yaml", &dir)
            .unwrap_err()
            .line()
            .contains("service a sets extends from a file outside"));
        let env = src(&[(
            "compose.yaml",
            "services:\n  a:\n    image: x\n    env_file: ../../../.aws/credentials\n",
        )]);
        assert!(mirror(&env, "compose.yaml", &dir)
            .unwrap_err()
            .line()
            .contains("env_file outside"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn variables_resolve_as_compose_would_with_the_runners_environment() {
        let env: BTreeMap<String, String> = [("HOME".to_string(), "/Users/dana".to_string())]
            .into_iter()
            .collect();
        assert_eq!(interp("postgres:${PG:-16}", &env).unwrap(), "postgres:16");
        assert_eq!(interp("${HOME}/.ssh", &env).unwrap(), "/Users/dana/.ssh");
        assert_eq!(interp("$HOME/x", &env).unwrap(), "/Users/dana/x");
        assert_eq!(interp("a$$b", &env).unwrap(), "a$b");
        assert_eq!(interp("${X-def}", &env).unwrap(), "def");
        assert_eq!(interp("${HOME:+set}", &env).unwrap(), "set");
        assert!(interp("${TOKEN:?needed}", &env).is_err());
        // A bind of ${HOME}/.ssh is caught once resolved.
        let raw =
            one(json!({"volumes": [{"type": "bind", "source": "${HOME}/.ssh", "target": "/k"}]}));
        let resolved = resolve_all(&raw, &env).unwrap();
        assert!(check(&resolved, &ctx())
            .unwrap_err()
            .line()
            .contains("outside the repository"));
        // What runs has every $ escaped: compose resolves nothing again.
        assert_eq!(escape_all(&json!({"a": "x$y"}))["a"], "x$$y");
    }

    fn grant() -> Grant {
        Grant {
            repo: "acme/web".into(),
            engine: EngineChoice::Auto,
            cpus: 2,
            memory_gb: 2,
            disk_gb: 5,
            max_minutes: 30,
            registries: vec!["docker.io/library/*".into()],
            builds: false,
            engines: vec![],
            require_isolated_engine: false,
            pull: PullChoice::Team,
            job_container: false,
        }
    }

    #[test]
    fn the_override_publishes_on_localhost_with_limits_and_labels() {
        let mut c = one(json!({"restart": "always", "container_name": "pg"}));
        c["services"]["redis"] = json!({"image": "redis:7.4", "expose": ["6379"], "deploy": {"resources": {"limits": {"memory": "512m"}}}});
        let l = Labels {
            run_id: "run_01JF".into(),
            round: 2,
            epoch: 41,
        };
        let o = override_file(&c, &grant(), &l).unwrap();
        let pg = &o["services"]["postgres"];
        assert_eq!(pg["ports"][0]["host_ip"], "127.0.0.1");
        assert_eq!(pg["ports"][0]["target"], 5432);
        assert!(pg["ports"][0].get("published").is_none());
        assert_eq!(pg["labels"][LABEL_RUN], "run_01JF");
        assert_eq!(pg["labels"][LABEL_ROUND], "2");
        assert_eq!(pg["labels"][LABEL_EPOCH], "41");
        assert_eq!(pg["restart"], "no");
        assert_eq!(pg["deploy"]["resources"]["limits"]["cpus"], "2");
        // 2 GB less redis's 512 MB goes to postgres.
        assert_eq!(pg["deploy"]["resources"]["limits"]["memory"], "1488m");
        assert_eq!(
            o["services"]["redis"]["deploy"]["resources"]["limits"]["memory"],
            "512m"
        );
        assert_eq!(o["volumes"]["pgdata"]["labels"][LABEL_RUN], "run_01JF");
        // The checked file loses its own ports, restart and fixed name.
        let s = sanitize(&c, &ctx());
        assert!(s["services"]["postgres"].get("ports").is_none());
        assert!(s["services"]["postgres"].get("restart").is_none());
        assert!(s["services"]["postgres"].get("container_name").is_none());
        // Services that ask for more memory than the round has: refused.
        c["services"]["redis"]["deploy"]["resources"]["limits"]["memory"] = json!("3g");
        assert!(override_file(&c, &grant(), &l)
            .unwrap_err()
            .line()
            .contains("past the 2 GB"));
    }

    #[test]
    fn project_names_and_commands() {
        assert_eq!(project_name("run_01JFZ9ABCDEFGH", 2), "ch-abcdefgh-2");
        assert_eq!(project_name("R", 1), "ch-r-1");
        assert!(is_ours("ch-abcdefgh-2"));
        assert!(!is_ours("acme-web"));
        assert!(!is_ours("ch-Web-x"));
        assert_eq!(
            down_args("ch-abcdefgh-2"),
            vec![
                "compose",
                "-p",
                "ch-abcdefgh-2",
                "down",
                "-v",
                "--remove-orphans",
                "--rmi",
                "local",
                "--timeout",
                "10"
            ]
        );
        let up = up_args(
            "ch-a-1",
            Path::new("/w"),
            &[PathBuf::from("/s/c.json"), PathBuf::from("/s/o.json")],
            Path::new("/s/empty.env"),
            &[],
            false,
        );
        let joined = up.join(" ");
        assert!(joined.contains("-f /s/c.json -f /s/o.json up -d --wait --wait-timeout 120 --pull missing --quiet-pull --no-build"));
        assert!(with_builds(up).contains(&"--build".to_string()));
        let never = up_args(
            "ch-a-1",
            Path::new("/w"),
            &[],
            Path::new("/e"),
            &["postgres".into()],
            true,
        );
        assert!(never
            .join(" ")
            .ends_with("--pull never --quiet-pull --no-build postgres"));
        assert_eq!(join_inside("infra", "../db.yml").as_deref(), Some("db.yml"));
        assert_eq!(join_inside("", "../x"), None);
        assert_eq!(memory_mb(&json!("2g")), Some(2000));
        assert_eq!(memory_mb(&json!("512m")), Some(512));
        assert_eq!(memory_mb(&json!(1073741824u64)), Some(1073));
    }
}
