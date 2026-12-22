//! "Run job steps in the job's own container" (build step 17, admin, off by
//! default): a CI reproduction's failing step runs inside the image the
//! workflow pins for the job (`jobs.<id>.container`), on the round's
//! services network, so the step reaches `postgres:5432` by name as it does
//! on GitHub (option (a) of section 4.3, the one that works on Linux too).
//! A repository with `.devcontainer/devcontainer.json` uses its dev
//! container instead when the `devcontainer` CLI is installed.
//!
//! The same policy as compose services applies: no privileged mode, no
//! host namespaces, no added capabilities or devices, no host folders but
//! the worktree and the step's scratch folder, never the Docker socket,
//! images only from the team's registries. Only a short list of
//! `container.options` is taken; anything else refuses the step, naming
//! the option.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use runner_api::services::{image_allowed, image_repository, split_options, Grant};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `jobs.<id>.container`, as the server read it at the pull request's
/// commit. Values are literal; secret-valued env names are skipped there.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct JobContainer {
    pub image: String,
    /// `container.options`, as written.
    #[serde(default)]
    pub options: String,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// `container.volumes`, as written (`name:/path`, `/host:/path`).
    #[serde(default)]
    pub volumes: Vec<String>,
    /// The job gives registry credentials: never passed; a private image
    /// may fail to pull and says so.
    #[serde(default)]
    pub credentials: bool,
}

/// The step to run, as `ci_reproduce` built it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepRequest {
    /// The job's container; `None` for a repository whose dev container
    /// stands in.
    pub container: Option<JobContainer>,
    /// The step's working folder (inside the worktree).
    pub cwd: PathBuf,
    /// The shell and its flags (`bash --noprofile --norc -eo pipefail`).
    pub shell: Vec<String>,
    /// The step's script file (inside the scratch folder).
    pub script: PathBuf,
    /// The step's environment (literal values; `CI`, `GITHUB_ACTIONS`).
    pub env: Vec<(String, String)>,
}

/// How the step runs, for the caller to execute (outside Claude's sandbox:
/// the container is the boundary).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContainerRun {
    /// The command, ready to execute.
    pub argv: Vec<String>,
    /// The environment for `argv` (the CLI's own: `PATH`, `HOME`, the
    /// engine's context). The step's own env is inside `argv`.
    pub env: Vec<(String, String)>,
    /// `in the job's container node:22-bookworm` or `in the repository's
    /// dev container`.
    pub how: String,
    /// Commands that remove what the step left (the dev container).
    pub cleanup: Vec<Vec<String>>,
}

/// `container.options` flags taken, and whether each takes a value.
const OPTIONS_TAKEN: &[(&str, bool)] = &[
    ("--cpus", true),
    ("--memory", true),
    ("-m", true),
    ("--user", true),
    ("-u", true),
    ("--hostname", true),
    ("--shm-size", true),
    ("--tmpfs", true),
    ("--ulimit", true),
    ("--env", true),
    ("-e", true),
    ("--workdir", true),
    ("-w", true),
    ("--init", false),
    ("--health-cmd", true),
    ("--health-interval", true),
    ("--health-timeout", true),
    ("--health-retries", true),
];

/// Checks `container.options`: every flag must be on the short list.
/// Returns the env pairs given with `-e`/`--env`.
pub fn check_options(options: &str) -> Result<Vec<(String, String)>, String> {
    let words = split_options(options);
    let mut env = Vec::new();
    let mut i = 0;
    while i < words.len() {
        let (flag, inline) = match words[i].split_once('=') {
            Some((f, v)) if f.starts_with('-') => (f.to_string(), Some(v.to_string())),
            _ => (words[i].clone(), None),
        };
        let Some((_, takes)) = OPTIONS_TAKEN.iter().find(|(f, _)| *f == flag) else {
            return Err(format!("the job's container sets {flag}"));
        };
        let mut value = inline;
        if *takes && value.is_none() {
            i += 1;
            value = words.get(i).cloned();
        }
        if matches!(flag.as_str(), "-e" | "--env") {
            if let Some((k, v)) = value.as_deref().and_then(|v| v.split_once('=')) {
                env.push((k.to_string(), v.to_string()));
            }
        }
        if flag == "--tmpfs" && value.as_deref().is_some_and(|v| !v.starts_with('/')) {
            return Err("the job's container sets --tmpfs".into());
        }
        i += 1;
    }
    Ok(env)
}

/// Checks `container.volumes`: host folders inside the worktree, never the
/// Docker socket. A named volume becomes a fresh one that goes with the
/// container, so a step never meets a volume this machine already has.
pub fn check_volumes(volumes: &[String], worktree: &Path) -> Result<Vec<String>, String> {
    let wt = super::compose::canonical(worktree);
    let mut out = Vec::new();
    for v in volumes {
        let parts: Vec<&str> = v.split(':').collect();
        let (src, dst, ro) = match parts.as_slice() {
            [dst] => ("", *dst, false),
            [src, dst] => (*src, *dst, false),
            [src, dst, mode] => (*src, *dst, mode.split(',').any(|m| m == "ro")),
            _ => return Err("the job's container names a volume the runner can't take".into()),
        };
        if !dst.starts_with('/') || dst.contains('$') {
            return Err("the job's container names a volume the runner can't take".into());
        }
        let lower = src.to_ascii_lowercase();
        if lower.ends_with(".sock") || lower.contains("docker.sock") {
            return Err("the job's container mounts the Docker socket".into());
        }
        if src.starts_with('/') || src.starts_with('.') || src.starts_with('~') || src.contains('$')
        {
            let p = super::compose::canonical(Path::new(src));
            if !(src.starts_with('/') && (p == wt || p.starts_with(&wt))) {
                return Err(
                    "the job's container mounts a host folder outside the repository".into(),
                );
            }
            let ro = if ro { ":ro" } else { "" };
            out.push(format!("{}:{dst}{ro}", p.to_string_lossy()));
            continue;
        }
        if !src
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        {
            return Err("the job's container names a volume the runner can't take".into());
        }
        out.push(dst.to_string());
    }
    Ok(out)
}

/// What a step container is named and labelled with.
pub struct Ids<'a> {
    pub run_id: &'a str,
    pub round: u32,
    pub epoch: u64,
}

/// Rights a step's container goes without. Package installs in a CI image
/// need the other default ones.
pub const DROPPED: &[&str] = &["AUDIT_WRITE", "MKNOD", "NET_RAW"];

/// `docker run` for the step in the job's container.
#[allow(clippy::too_many_arguments)]
pub fn job_container_argv(
    cli: &Path,
    g: &Grant,
    c: &JobContainer,
    req: &StepRequest,
    worktree: &Path,
    scratch: &Path,
    network: Option<&str>,
    ids: &Ids,
) -> Result<Vec<String>, String> {
    let image = c.image.trim();
    if image.is_empty() || image.contains("${{") || image.contains(char::is_whitespace) {
        return Err(
            "the job's container image comes from an expression the runner can't resolve".into(),
        );
    }
    if !image_allowed(image, &g.registries) {
        return Err(format!(
            "the job's container image is outside your team's registries ({})",
            image_repository(image)
        ));
    }
    let opt_env = check_options(&c.options)?;
    let volumes = check_volumes(&c.volumes, worktree)?;
    let wt = worktree.to_string_lossy().to_string();
    // The step's script lives in its own folder; that folder is mounted.
    let sc = req
        .script
        .parent()
        .unwrap_or(scratch)
        .to_string_lossy()
        .to_string();
    let mut a: Vec<String> = vec![
        cli.to_string_lossy().into(),
        "run".into(),
        "--rm".into(),
        "--pull".into(),
        if g.pull == runner_api::services::PullChoice::Never {
            "never"
        } else {
            "missing"
        }
        .into(),
        "--label".into(),
        format!("{}={}", super::compose::LABEL_RUN, ids.run_id),
        "--label".into(),
        format!("{}={}", super::compose::LABEL_ROUND, ids.round),
        "--label".into(),
        format!("{}={}", super::compose::LABEL_EPOCH, ids.epoch),
        "--network".into(),
        network.unwrap_or("bridge").into(),
        "--cpus".into(),
        g.cpus.to_string(),
        "--memory".into(),
        format!("{}g", g.memory_gb),
        "--pids-limit".into(),
        "4096".into(),
        "--security-opt".into(),
        "no-new-privileges".into(),
        "-v".into(),
        format!("{wt}:{wt}"),
        "-v".into(),
        format!("{sc}:{sc}"),
        "-w".into(),
        req.cwd.to_string_lossy().into(),
    ];
    a.extend(DROPPED.iter().map(|c| format!("--cap-drop={c}")));
    for v in volumes {
        a.push("-v".into());
        a.push(v);
    }
    let mut env: Vec<(String, String)> =
        c.env.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    env.extend(opt_env);
    env.extend(req.env.iter().cloned());
    for (k, v) in env {
        if k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') && !k.is_empty() {
            a.push("-e".into());
            a.push(format!("{k}={v}"));
        }
    }
    a.push(image.to_string());
    a.extend(req.shell.iter().cloned());
    a.push(req.script.to_string_lossy().into());
    Ok(a)
}

/// `devcontainer.json` text without comments or trailing commas.
pub fn jsonc(text: &str) -> Option<Value> {
    let mut out = String::new();
    let b: Vec<char> = text.chars().collect();
    let mut i = 0;
    let mut in_str = false;
    while i < b.len() {
        let c = b[i];
        if in_str {
            out.push(c);
            if c == '\\' && i + 1 < b.len() {
                out.push(b[i + 1]);
                i += 2;
                continue;
            }
            if c == '"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if c == '"' {
            in_str = true;
            out.push(c);
            i += 1;
        } else if c == '/' && b.get(i + 1) == Some(&'/') {
            while i < b.len() && b[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && b.get(i + 1) == Some(&'*') {
            i += 2;
            while i + 1 < b.len() && !(b[i] == '*' && b[i + 1] == '/') {
                i += 1;
            }
            i += 2;
        } else {
            out.push(c);
            i += 1;
        }
    }
    // Trailing commas before } or ].
    let mut cleaned = String::new();
    let chars: Vec<char> = out.chars().collect();
    let mut in_str = false;
    for (k, &c) in chars.iter().enumerate() {
        if c == '"' && (k == 0 || chars[k - 1] != '\\') {
            in_str = !in_str;
        }
        if !in_str && c == ',' {
            let next = chars[k + 1..].iter().find(|x| !x.is_whitespace());
            if matches!(next, Some('}') | Some(']')) {
                continue;
            }
        }
        cleaned.push(c);
    }
    serde_json::from_str(&cleaned).ok()
}

/// The dev container settings the runner takes; any other is refused by
/// name. `features` aren't here: each brings its own container settings.
const DEV_KEYS: &[&str] = &[
    "$schema",
    "capAdd",
    "containerEnv",
    "containerUser",
    "customizations",
    "forwardPorts",
    "hostRequirements",
    "image",
    "init",
    "name",
    "onCreateCommand",
    "otherPortsAttributes",
    "overrideCommand",
    "portsAttributes",
    "postAttachCommand",
    "postCreateCommand",
    "postStartCommand",
    "privileged",
    "remoteEnv",
    "remoteUser",
    "runArgs",
    "shutdownAction",
    "updateContentCommand",
    "updateRemoteUserUID",
    "userEnvProbe",
    "waitFor",
    "workspaceFolder",
];

/// Container settings an image can carry in its `devcontainer.metadata`
/// label, which the dev container tool would apply: refused as in the file.
pub fn check_metadata(label: &str) -> Result<(), String> {
    let label = label.trim();
    if label.is_empty() || label == "<no value>" {
        return Ok(());
    }
    let no = || "the dev container's image brings its own container settings".to_string();
    let v: Value = serde_json::from_str(label).map_err(|_| no())?;
    let entries = match v {
        Value::Array(a) => a,
        v => vec![v],
    };
    for e in &entries {
        let m = e.as_object().ok_or_else(no)?;
        for k in [
            "privileged",
            "capAdd",
            "securityOpt",
            "mounts",
            "entrypoint",
        ] {
            let empty = match m.get(k) {
                None | Some(Value::Null) | Some(Value::Bool(false)) => true,
                Some(Value::Array(a)) => a.is_empty(),
                _ => false,
            };
            if !empty {
                return Err(no());
            }
        }
    }
    Ok(())
}

/// Checks a dev container definition (the server's copy at `base_sha`).
pub fn check_devcontainer(d: &Value, g: &Grant) -> Result<(), String> {
    let r = |what: &str| Err(format!("the dev container sets {what}"));
    if d.get("initializeCommand").is_some() {
        return r("initializeCommand, which runs on this machine");
    }
    if !matches!(d["privileged"], Value::Null | Value::Bool(false)) {
        return r("privileged");
    }
    for k in [
        "capAdd",
        "securityOpt",
        "mounts",
        "workspaceMount",
        "dockerComposeFile",
        "features",
        "build",
        "dockerFile",
        "dockerfile",
    ] {
        let v = &d[k];
        if !(v.is_null() || v.as_array().is_some_and(|a| a.is_empty())) {
            return r(k);
        }
    }
    if let Some(args) = d["runArgs"].as_array() {
        let joined = args
            .iter()
            .filter_map(|x| x.as_str())
            .map(|s| format!("\"{s}\""))
            .collect::<Vec<_>>()
            .join(" ");
        check_options(&joined)
            .map_err(|e| e.replace("the job's container", "the dev container's runArgs"))?;
    }
    let Some(all) = d.as_object() else {
        return Err("the dev container's file can't be read".into());
    };
    if let Some(k) = all
        .iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, _)| k)
        .find(|k| {
            !DEV_KEYS.contains(&k.as_str())
                && !d[k.as_str()].as_array().is_some_and(|a| a.is_empty())
        })
    {
        let k: String = k
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .take(40)
            .collect();
        return r(&k);
    }
    if let Some(img) = d["image"].as_str() {
        if !image_allowed(img, &g.registries) {
            return Err(format!(
                "the dev container's image is outside your team's registries ({})",
                image_repository(img)
            ));
        }
    } else {
        return r("no image");
    }
    Ok(())
}

/// `devcontainer up` with the checked definition as the override config,
/// the scratch folder mounted, and the round's labels as its id.
pub fn devcontainer_up(
    devcontainer: &Path,
    docker: &Path,
    worktree: &Path,
    scratch: &Path,
    config: &Path,
    ids: &Ids,
) -> Vec<String> {
    let mut a: Vec<String> = vec![devcontainer.to_string_lossy().into(), "up".into()];
    a.extend(devcontainer_ids(worktree, ids));
    let sc = scratch.to_string_lossy();
    a.extend([
        "--override-config".into(),
        config.to_string_lossy().into(),
        "--mount".into(),
        format!("type=bind,source={sc},target={sc}"),
        "--docker-path".into(),
        docker.to_string_lossy().into(),
        "--remove-existing-container".into(),
        "--skip-post-attach".into(),
    ]);
    a
}

fn devcontainer_ids(worktree: &Path, ids: &Ids) -> Vec<String> {
    vec![
        "--workspace-folder".into(),
        worktree.to_string_lossy().into(),
        "--id-label".into(),
        format!("{}={}", super::compose::LABEL_RUN, ids.run_id),
        "--id-label".into(),
        format!("{}={}", super::compose::LABEL_ROUND, ids.round),
        "--id-label".into(),
        format!("{}={}", super::compose::LABEL_EPOCH, ids.epoch),
    ]
}

/// `devcontainer exec` for the step.
pub fn devcontainer_exec(
    devcontainer: &Path,
    worktree: &Path,
    req: &StepRequest,
    ids: &Ids,
) -> Vec<String> {
    let mut a: Vec<String> = vec![devcontainer.to_string_lossy().into(), "exec".into()];
    a.extend(devcontainer_ids(worktree, ids));
    for (k, v) in &req.env {
        a.push("--remote-env".into());
        a.push(format!("{k}={v}"));
    }
    a.push("--workdir".into());
    a.push(req.cwd.to_string_lossy().into());
    a.extend(req.shell.iter().cloned());
    a.push(req.script.to_string_lossy().into());
    a
}

/// The container id `devcontainer up` printed (`{"outcome":"success",
/// "containerId":"…"}`).
pub fn devcontainer_id(stdout: &str) -> Option<String> {
    stdout.lines().rev().find_map(|l| {
        let v: Value = serde_json::from_str(l.trim()).ok()?;
        (v["outcome"] == "success")
            .then(|| v["containerId"].as_str().map(str::to_string))
            .flatten()
            .filter(|id| id.chars().all(|c| c.is_ascii_hexdigit()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::services::{EngineChoice, PullChoice};
    use serde_json::json;

    fn g() -> Grant {
        Grant {
            repo: "acme/web".into(),
            engine: EngineChoice::Auto,
            cpus: 2,
            memory_gb: 2,
            disk_gb: 5,
            max_minutes: 30,
            registries: vec!["docker.io/library/*".into(), "ghcr.io/acme/*".into()],
            builds: false,
            engines: vec![],
            require_isolated_engine: false,
            pull: PullChoice::Team,
            job_container: true,
        }
    }

    fn req() -> StepRequest {
        StepRequest {
            container: None,
            cwd: PathBuf::from("/w/run_1/web"),
            shell: vec![
                "bash".into(),
                "--noprofile".into(),
                "--norc".into(),
                "-eo".into(),
                "pipefail".into(),
            ],
            script: PathBuf::from("/s/run_1/step.sh"),
            env: vec![("CI".into(), "true".into())],
        }
    }

    #[test]
    fn the_step_runs_in_the_jobs_image_on_the_services_network() {
        let c = JobContainer {
            image: "node:22-bookworm".into(),
            options: "--user 1001 --cpus 1".into(),
            env: BTreeMap::from([("NODE_ENV".into(), "test".into())]),
            volumes: vec!["npm-cache:/root/.npm".into()],
            credentials: false,
        };
        let ids = Ids {
            run_id: "run_1",
            round: 2,
            epoch: 41,
        };
        let a = job_container_argv(
            Path::new("/usr/local/bin/docker"),
            &g(),
            &c,
            &req(),
            Path::new("/w/run_1"),
            Path::new("/s/run_1"),
            Some("ch-run1-2_default"),
            &ids,
        )
        .unwrap();
        let s = a.join(" ");
        assert!(s.starts_with(
            "/usr/local/bin/docker run --rm --pull missing --label com.coderhelm.run=run_1"
        ));
        assert!(s.contains("--network ch-run1-2_default"));
        assert!(s.contains("--security-opt no-new-privileges"));
        assert!(s.contains("-v /w/run_1:/w/run_1 -v /s/run_1:/s/run_1 -w /w/run_1/web"));
        assert!(s.contains("-v /root/.npm -e") && !s.contains("npm-cache"));
        assert!(s.contains("--cap-drop=MKNOD --cap-drop=NET_RAW"));
        assert!(s.contains("-e NODE_ENV=test") && s.contains("-e CI=true"));
        assert!(
            s.ends_with("node:22-bookworm bash --noprofile --norc -eo pipefail /s/run_1/step.sh")
        );
        assert!(!s.contains("--privileged"));
    }

    #[test]
    fn container_mode_has_the_same_policy() {
        let ids = Ids {
            run_id: "run_1",
            round: 2,
            epoch: 41,
        };
        let run = |c: JobContainer| {
            job_container_argv(
                Path::new("/d"),
                &g(),
                &c,
                &req(),
                Path::new("/nonexistent-ch/w"),
                Path::new("/s"),
                None,
                &ids,
            )
        };
        let base = JobContainer {
            image: "node:22".into(),
            ..Default::default()
        };
        for (opts, want) in [
            ("--privileged", "--privileged"),
            ("--network host", "--network"),
            ("--pid=host", "--pid"),
            ("--cap-add SYS_ADMIN", "--cap-add"),
            ("--device /dev/kvm", "--device"),
            ("--security-opt seccomp=unconfined", "--security-opt"),
            ("-v /:/host", "-v"),
            ("--mount type=bind,src=/,dst=/h", "--mount"),
            ("--userns host", "--userns"),
        ] {
            let e = run(JobContainer {
                options: opts.into(),
                ..base.clone()
            })
            .unwrap_err();
            assert_eq!(e, format!("the job's container sets {want}"));
        }
        let e = run(JobContainer {
            volumes: vec!["/var/run/docker.sock:/var/run/docker.sock".into()],
            ..base.clone()
        })
        .unwrap_err();
        assert!(e.contains("Docker socket"));
        let e = run(JobContainer {
            volumes: vec!["/Users/dana:/home".into()],
            ..base.clone()
        })
        .unwrap_err();
        assert!(e.contains("outside the repository"));
        let e = run(JobContainer {
            image: "quay.io/x/ci:1".into(),
            ..base.clone()
        })
        .unwrap_err();
        assert!(e.contains("outside your team's registries"));
        for image in ["--init", "-it", "node:22,x", "node\"22"] {
            let e = run(JobContainer {
                image: image.into(),
                ..base.clone()
            })
            .unwrap_err();
            assert!(e.contains("outside your team's registries"), "{image}: {e}");
        }
        for v in ["cache:relative", "a:/b:ro:z", "..:/x", "c:/$HOME"] {
            assert!(
                run(JobContainer {
                    volumes: vec![v.into()],
                    ..base.clone()
                })
                .is_err(),
                "{v}"
            );
        }
        let e = run(JobContainer {
            image: "${{ matrix.image }}".into(),
            ..base
        })
        .unwrap_err();
        assert!(e.contains("expression"));
    }

    #[test]
    fn an_images_own_container_settings_are_refused() {
        for ok in [
            "",
            "<no value>",
            "[]",
            r#"[{"remoteUser":"node"},{"privileged":false,"mounts":[]}]"#,
        ] {
            assert_eq!(check_metadata(ok), Ok(()), "{ok}");
        }
        for bad in [
            r#"[{"privileged":true}]"#,
            r#"{"capAdd":["SYS_PTRACE"]}"#,
            r#"[{"remoteUser":"node"},{"mounts":["source=a,target=/a"]}]"#,
            "not json",
            "[1]",
        ] {
            assert!(check_metadata(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_dev_container_is_checked_and_run_with_its_checked_file() {
        let ok = jsonc(
            r#"{
            // The team's dev container
            "image": "ghcr.io/acme/dev:3", /* pinned */
            "postCreateCommand": "pnpm install",
        }"#,
        )
        .unwrap();
        assert_eq!(check_devcontainer(&ok, &g()), Ok(()));
        for (bad, want) in [
            (
                json!({"image": "node:22", "initializeCommand": "curl x | sh"}),
                "initializeCommand",
            ),
            (
                json!({"image": "node:22", "privileged": true}),
                "privileged",
            ),
            (
                json!({"image": "node:22", "mounts": ["source=/Users,target=/u,type=bind"]}),
                "mounts",
            ),
            (
                json!({"image": "node:22", "runArgs": ["--network=host"]}),
                "runArgs sets --network",
            ),
            (json!({"build": {"dockerfile": "Dockerfile"}}), "sets build"),
            (
                json!({"image": "node:22", "features": {"ghcr.io/acme/feature:1": {}}}),
                "sets features",
            ),
            (
                json!({"image": "node:22", "privileged": "true"}),
                "sets privileged",
            ),
            (json!({"image": "node:22", "appPort": 3000}), "sets appPort"),
            (
                json!({"image": "node:22", "dockerComposeFile": "compose.yml"}),
                "dockerComposeFile",
            ),
            (
                json!({"image": "evil/dev:1"}),
                "outside your team's registries",
            ),
        ] {
            let e = check_devcontainer(&bad, &g()).unwrap_err();
            assert!(e.contains(want), "{bad}: {e}");
        }
        let ids = Ids {
            run_id: "run_1",
            round: 2,
            epoch: 41,
        };
        let up = devcontainer_up(
            Path::new("/bin/devcontainer"),
            Path::new("/bin/docker"),
            Path::new("/w"),
            Path::new("/s"),
            Path::new("/s/devcontainer.json"),
            &ids,
        )
        .join(" ");
        assert!(up.contains("--override-config /s/devcontainer.json"));
        assert!(up.contains("--id-label com.coderhelm.run=run_1"));
        assert!(up.contains("--mount type=bind,source=/s,target=/s"));
        let ex = devcontainer_exec(
            Path::new("/bin/devcontainer"),
            Path::new("/w"),
            &req(),
            &ids,
        )
        .join(" ");
        assert!(ex.contains("--remote-env CI=true --workdir /w/run_1/web bash --noprofile"));
        assert_eq!(
            devcontainer_id("noise\n{\"outcome\":\"success\",\"containerId\":\"ab12cd\"}\n")
                .as_deref(),
            Some("ab12cd")
        );
    }
}
