//! The check before `up` (section 4.3), as pure functions.
//!
//! 1. The compose file is read from the server's copy at the round's
//!    `base_sha` (the runner's managed clone, fetched with the run's
//!    read-only token, which Claude can't read or write), never from the
//!    worktree: Claude may have edited that. Files it pulls in (`include`,
//!    `extends`, `env_file`) come the same way, into a mirror folder.
//! 2. `docker compose config --format json --no-interpolate` renders it.
//! 3. Every string is resolved against the CLI's own small environment, so
//!    what is checked is what runs; then the policy refuses the whole file
//!    on any dangerous attribute, naming the attribute and the service,
//!    never more.
//! 4. The checked file is written with its ports and `restart` removed,
//!    and an override adds ports on `127.0.0.1` with ephemeral host ports,
//!    `deploy.resources.limits` from the grant, and the round's labels.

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

impl CheckCtx {
    /// A host path from the rendered file, moved from the mirror to the
    /// worktree, or `None` when it is outside both.
    pub fn host_path(&self, p: &str) -> Option<PathBuf> {
        let path = Path::new(p);
        if !path.is_absolute() {
            return None;
        }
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

fn hostish(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        let s = s.trim().to_ascii_lowercase();
        s == "host" || s.starts_with("container:") || s.starts_with("service:")
    })
}

/// The policy (section 4.3, step 3), on the rendered and resolved file.
/// The first refusal ends the check.
pub fn check(cfg: &Value, ctx: &CheckCtx) -> Result<(), Refusal> {
    let services = cfg["services"]
        .as_object()
        .ok_or_else(|| Refusal::new("", "no services"))?;
    if services.is_empty() {
        return Err(Refusal::new("", "no services"));
    }
    for (name, s) in services {
        let n = name.as_str();
        let r = |a: &str| Err(Refusal::new(n, a));
        if s["privileged"].as_bool() == Some(true) {
            return r("privileged");
        }
        if let Some(m) = s["network_mode"].as_str() {
            let m = m.trim().to_ascii_lowercase();
            if m == "host" {
                return r("network_mode: host");
            }
            if m.starts_with("service:") || m.starts_with("container:") {
                return r("network_mode: another container's network");
            }
        }
        for k in ["pid", "ipc", "uts", "cgroup"] {
            if hostish(&s[k]) {
                return r(&format!("{k}: host"));
            }
        }
        for k in [
            "cap_add",
            "devices",
            "security_opt",
            "userns_mode",
            "cgroup_parent",
            "provider",
            "gpus",
            "external_links",
        ] {
            if nonempty(&s[k]) {
                return r(k);
            }
        }
        if s["use_api_socket"].as_bool() == Some(true) {
            return r("the Docker socket (use_api_socket)");
        }
        if let Some(vf) = s["volumes_from"].as_array() {
            if vf
                .iter()
                .any(|v| v.as_str().is_some_and(|x| x.starts_with("container:")))
            {
                return r("volumes_from another container");
            }
        }
        for v in s["volumes"].as_array().cloned().unwrap_or_default() {
            let kind = v["type"].as_str().unwrap_or("volume");
            let source = v["source"].as_str().unwrap_or("");
            match kind {
                "bind" => {
                    if socketish(source) {
                        return r("a bind mount of the Docker socket");
                    }
                    if ctx.host_path(source).is_none() {
                        return r("a bind mount of a host folder outside the repository");
                    }
                }
                "npipe" => return r("a bind mount of the Docker socket"),
                "volume" | "tmpfs" | "image" => {}
                _ => return r("a mount type the runner doesn't take"),
            }
        }
        for e in s["env_file"].as_array().cloned().unwrap_or_default() {
            let p = e.as_str().or_else(|| e["path"].as_str()).unwrap_or("");
            if ctx.host_path(p).is_none() {
                return r("an env_file outside the repository");
            }
        }
        let has_build = nonempty(&s["build"]);
        if has_build {
            if !ctx.builds {
                return r("build (builds aren't allowed by your team)");
            }
            let b = &s["build"];
            if ctx.host_path(b["context"].as_str().unwrap_or("")).is_none() {
                return r("a build context outside the repository");
            }
            for k in ["ssh", "secrets", "entitlements"] {
                if nonempty(&b[k]) {
                    return r(&format!("build.{k}"));
                }
            }
            if b["privileged"].as_bool() == Some(true) || hostish(&b["network"]) {
                return r("a privileged or host-network build");
            }
            if let Some(extra) = b["additional_contexts"].as_object() {
                for v in extra.values() {
                    let p = v.as_str().unwrap_or("");
                    let named = p.contains("://")
                        || p.starts_with("docker-image:")
                        || p.starts_with("service:");
                    if !named && ctx.host_path(p).is_none() {
                        return r("a build context outside the repository");
                    }
                }
            }
        }
        let image = s["image"].as_str().unwrap_or("");
        if image.is_empty() && !has_build {
            return r("no image");
        }
        if !image.is_empty() && !has_build && !image_allowed(image, &ctx.registries) {
            return r(&format!(
                "an image outside your team's registries ({})",
                runner_api::services::image_repository(image)
            ));
        }
    }
    if let Some(vols) = cfg["volumes"].as_object() {
        for (name, v) in vols {
            if v["external"].as_bool() == Some(true) || nonempty(&v["external"]) {
                return Err(Refusal::new("", &format!("an external volume ({name})")));
            }
            if let Some(o) = v["driver_opts"].as_object() {
                let opts = o
                    .values()
                    .filter_map(|x| x.as_str())
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_ascii_lowercase();
                if o.contains_key("device") || opts.contains("bind") {
                    return Err(Refusal::new(
                        "",
                        &format!("a volume with a device bind ({name})"),
                    ));
                }
            }
        }
    }
    if let Some(nets) = cfg["networks"].as_object() {
        for (name, n) in nets {
            if n["external"].as_bool() == Some(true) {
                return Err(Refusal::new("", &format!("an external network ({name})")));
            }
            if n["driver"].as_str() == Some("host") {
                return Err(Refusal::new("", &format!("a host network ({name})")));
            }
        }
    }
    for top in ["secrets", "configs"] {
        if let Some(m) = cfg[top].as_object() {
            for (name, x) in m {
                if let Some(f) = x["file"].as_str() {
                    if ctx.host_path(f).is_none() {
                        return Err(Refusal::new(
                            "",
                            &format!("a {top} file outside the repository ({name})"),
                        ));
                    }
                }
                if x["external"].as_bool() == Some(true) {
                    return Err(Refusal::new(
                        "",
                        &format!("an external {top} entry ({name})"),
                    ));
                }
            }
        }
    }
    Ok(())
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
/// worktree, `ports`, `restart` and `container_name` removed (the override
/// sets ports; fixed names would collide across rounds), and `$` escaped.
pub fn sanitize(cfg: &Value, ctx: &CheckCtx) -> Value {
    let mut c = cfg.clone();
    if let Some(m) = c.as_object_mut() {
        m.remove("name");
    }
    if let Some(svcs) = c["services"].as_object_mut() {
        for s in svcs.values_mut() {
            let Some(o) = s.as_object_mut() else { continue };
            o.remove("ports");
            o.remove("restart");
            o.remove("container_name");
            if let Some(d) = o.get_mut("deploy").and_then(|d| d.as_object_mut()) {
                d.remove("restart_policy");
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
/// CPU and memory limits from the grant, the round's labels. Refuses when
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
