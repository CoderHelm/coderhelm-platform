//! Which container engine this machine has, and what it means for a round
//! (section 4.6): not installed, not running, Docker Desktop (and its
//! Enhanced Container Isolation), Colima (and whether its profile mounts
//! only the runner's folder), OrbStack, Podman, rootless Docker on Linux
//! (whose limits need cgroup v2 and systemd), and amd64-only images on
//! Apple Silicon. The fields that tell engines apart aren't documented, so
//! the socket path decides first, `docker info` second. The runner never
//! starts or installs an engine: the person's machine, the person's call.

use std::path::{Path, PathBuf};
use std::time::Duration;

use runner_api::services::{Engine, EngineChoice, Grant};
use serde_json::Value;

use super::docker::{args, json_rows, DockerCli};

/// An engine the runner can use.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EngineInfo {
    pub engine: Option<Engine>,
    /// As people read it: `Docker Desktop 4.52`.
    pub label: String,
    /// The context `docker` should use (empty: the current one).
    pub context: String,
    /// The engine's architecture (`arm64`, `amd64`).
    pub arch: String,
    pub rootless: bool,
    /// CPU and memory limits apply (cgroup v2 with systemd on rootless
    /// Linux; always on the desktop engines).
    pub limits_apply: bool,
    /// Docker Desktop's Enhanced Container Isolation is on.
    pub eci: bool,
    /// The Colima profile, when it is Colima.
    pub colima_profile: String,
    /// The engine can't see the person's files beyond the runner's folder.
    pub isolated: bool,
}

/// What detection found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    NotInstalled,
    NotRunning(Option<Engine>),
    Ready(EngineInfo),
}

/// One `docker context ls --format json` row.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Context {
    pub name: String,
    pub current: bool,
    pub endpoint: String,
}

pub fn parse_contexts(text: &str) -> Vec<Context> {
    json_rows(text)
        .iter()
        .map(|r| Context {
            name: r["Name"].as_str().unwrap_or("").to_string(),
            current: r["Current"].as_bool().unwrap_or(false),
            endpoint: r["DockerEndpoint"].as_str().unwrap_or("").to_string(),
        })
        .collect()
}

/// The engine behind a socket or context, from its path and name.
pub fn engine_of(endpoint: &str, context: &str, home: &Path) -> Option<Engine> {
    let e = endpoint.trim_start_matches("unix://");
    let h = home.to_string_lossy();
    let ctx = context.to_ascii_lowercase();
    if ctx == "desktop-linux" || e == format!("{h}/.docker/run/docker.sock") {
        return Some(Engine::DockerDesktop);
    }
    if ctx == "colima" || ctx.starts_with("colima-") || e.starts_with(&format!("{h}/.colima/")) {
        return Some(Engine::Colima);
    }
    if ctx == "orbstack" || e.starts_with(&format!("{h}/.orbstack/")) {
        return Some(Engine::Orbstack);
    }
    if ctx.contains("podman") || e.contains("/podman/") || e.contains("podman.sock") {
        return Some(Engine::Podman);
    }
    if e.starts_with("/run/user/") {
        return Some(Engine::Rootless);
    }
    if e == "/var/run/docker.sock" || e == "/run/docker.sock" {
        if cfg!(target_os = "macos") {
            // Docker Desktop links it there when allowed.
            return Some(Engine::DockerDesktop);
        }
        return Some(Engine::DockerEngine);
    }
    None
}

/// The Colima profile from its socket path or context name.
pub fn colima_profile(endpoint: &str, context: &str) -> String {
    if let Some(p) = context.strip_prefix("colima-") {
        return p.to_string();
    }
    let e = endpoint.trim_start_matches("unix://");
    if let Some(i) = e.find("/.colima/") {
        let rest = &e[i + "/.colima/".len()..];
        let p = rest.split('/').next().unwrap_or("default");
        if p != "docker.sock" && !p.is_empty() && p != "_lima" {
            return p.to_string();
        }
    }
    "default".into()
}

/// A Colima profile is isolated when it lists its mounts and each is inside
/// the runner's folder (the default, no mounts, shares `$HOME` writable).
pub fn colima_isolated(yaml: &str, root: &Path) -> bool {
    let Ok(v) = serde_yaml::from_str::<serde_yaml::Value>(yaml) else {
        return false;
    };
    let Some(mounts) = v.get("mounts").and_then(|m| m.as_sequence()) else {
        return false;
    };
    if mounts.is_empty() {
        return false;
    }
    let root = root.to_string_lossy().to_string();
    mounts.iter().all(|m| {
        let loc = m
            .get("location")
            .and_then(|l| l.as_str())
            .or_else(|| m.as_str())
            .unwrap_or("");
        let loc = loc.split(':').next().unwrap_or("").trim_end_matches('/');
        !loc.is_empty() && (loc == root || loc.starts_with(&format!("{root}/")))
    })
}

/// What `docker info --format '{{json .}}'` says that matters here.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Info {
    pub server_version: String,
    pub arch: String,
    pub cgroup_v2: bool,
    pub systemd: bool,
    pub rootless: bool,
    pub eci: bool,
    pub operating_system: String,
}

pub fn parse_info(text: &str) -> Info {
    let v: Value = serde_json::from_str(text.trim()).unwrap_or(Value::Null);
    // Podman's info has another shape.
    if v.get("host").is_some() {
        return Info {
            server_version: v["version"]["Version"].as_str().unwrap_or("").into(),
            arch: norm_arch(v["host"]["arch"].as_str().unwrap_or("")),
            cgroup_v2: v["host"]["cgroupVersion"].as_str() == Some("v2"),
            systemd: v["host"]["cgroupManager"].as_str() == Some("systemd"),
            rootless: v["host"]["security"]["rootless"].as_bool().unwrap_or(false),
            eci: false,
            operating_system: v["host"]["distribution"]["distribution"]
                .as_str()
                .unwrap_or("")
                .into(),
        };
    }
    let sec: Vec<String> = v["SecurityOptions"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|s| s.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    Info {
        server_version: v["ServerVersion"].as_str().unwrap_or("").into(),
        arch: norm_arch(v["Architecture"].as_str().unwrap_or("")),
        cgroup_v2: v["CgroupVersion"].as_str() == Some("2"),
        systemd: v["CgroupDriver"].as_str() == Some("systemd"),
        rootless: sec.iter().any(|s| s.contains("name=rootless")),
        eci: sec
            .iter()
            .any(|s| s.contains("enhanced-container-isolation") || s.contains("name=eci")),
        operating_system: v["OperatingSystem"].as_str().unwrap_or("").into(),
    }
}

/// `aarch64` and `arm64` are one; `x86_64` and `amd64` are one.
pub fn norm_arch(a: &str) -> String {
    match a {
        "aarch64" | "arm64" | "arm64/v8" => "arm64".into(),
        "x86_64" | "amd64" => "amd64".into(),
        other => other.to_string(),
    }
}

/// Docker Desktop's version from `docker version --format json`
/// (`Server.Platform.Name` is "Docker Desktop 4.52.0 (…)").
pub fn desktop_version(text: &str) -> String {
    let v: Value = serde_json::from_str(text.trim()).unwrap_or(Value::Null);
    let name = v["Server"]["Platform"]["Name"].as_str().unwrap_or("");
    let ver = name
        .strip_prefix("Docker Desktop ")
        .unwrap_or("")
        .split_whitespace()
        .next()
        .unwrap_or("");
    // 4.52.0 is shown as 4.52.
    let parts: Vec<&str> = ver.split('.').collect();
    if parts.len() >= 2 {
        format!("{}.{}", parts[0], parts[1])
    } else {
        ver.to_string()
    }
}

/// The words a person reads when the engine isn't running.
pub fn not_running_line(e: Option<Engine>) -> String {
    match e {
        Some(Engine::DockerDesktop) => "Docker Desktop isn't running.".into(),
        Some(Engine::Colima) => "Colima isn't running.".into(),
        Some(Engine::Orbstack) => "OrbStack isn't running.".into(),
        Some(Engine::Podman) => "Podman's machine isn't running.".into(),
        _ => "Docker isn't running on this machine.".into(),
    }
}

pub fn not_installed_line() -> String {
    if cfg!(target_os = "macos") {
        "Docker isn't installed on this Mac".into()
    } else {
        "Docker isn't installed on this machine".into()
    }
}

/// The context to use for the person's choice, from the contexts listed.
pub fn context_for(choice: EngineChoice, contexts: &[Context], home: &Path) -> Option<Context> {
    let want = match choice {
        EngineChoice::Auto => return contexts.iter().find(|c| c.current).cloned(),
        EngineChoice::DockerDesktop => Engine::DockerDesktop,
        EngineChoice::Colima => Engine::Colima,
        EngineChoice::Orbstack => Engine::Orbstack,
        EngineChoice::Podman => Engine::Podman,
    };
    // The current one first, if it is the engine asked for; a Colima
    // profile named `ch` (the isolated profile CoderHelm suggests) next.
    let mut matching: Vec<&Context> = contexts
        .iter()
        .filter(|c| engine_of(&c.endpoint, &c.name, home) == Some(want))
        .collect();
    matching.sort_by_key(|c| (!c.current, c.name != "colima-ch"));
    matching.first().map(|c| (*c).clone())
}

/// Finds and asks the engine. `root` is the runner's folder (a Colima
/// profile mounting only it is isolated).
pub fn detect(cli: &dyn DockerCli, home: &Path, root: &Path, choice: EngineChoice) -> Found {
    let t = Duration::from_secs(20);
    let ctx_out = cli.run(&args(&["context", "ls", "--format", "json"]), t);
    if ctx_out.code == 127 {
        return Found::NotInstalled;
    }
    let contexts = parse_contexts(&ctx_out.stdout);
    let ctx = context_for(choice, &contexts, home).unwrap_or_default();
    let engine = engine_of(&ctx.endpoint, &ctx.name, home).or(match cli.name() {
        "podman" => Some(Engine::Podman),
        _ => None,
    });
    if choice != EngineChoice::Auto && ctx.name.is_empty() {
        return Found::NotRunning(engine);
    }
    let mut ctx_args: Vec<String> = Vec::new();
    if !ctx.name.is_empty() && !ctx.current {
        ctx_args = args(&["--context", &ctx.name]);
    }
    let mut info_args = ctx_args.clone();
    info_args.extend(args(&["info", "--format", "{{json .}}"]));
    let info_out = cli.run(&info_args, t);
    if !info_out.ok() {
        return Found::NotRunning(engine);
    }
    let info = parse_info(&info_out.stdout);
    let engine = engine.or(if info.operating_system.contains("Docker Desktop") {
        Some(Engine::DockerDesktop)
    } else if info.rootless {
        Some(Engine::Rootless)
    } else if cfg!(target_os = "linux") {
        Some(Engine::DockerEngine)
    } else {
        None
    });
    let mut label = engine
        .map(|e| e.name().to_string())
        .unwrap_or_else(|| "Docker".into());
    let mut colima = String::new();
    let mut isolated = false;
    match engine {
        Some(Engine::DockerDesktop) => {
            let mut va = ctx_args.clone();
            va.extend(args(&["version", "--format", "json"]));
            let v = desktop_version(&cli.run(&va, t).stdout);
            if !v.is_empty() {
                label = format!("Docker Desktop {v}");
            }
            isolated = info.eci;
        }
        Some(Engine::Colima) => {
            colima = colima_profile(&ctx.endpoint, &ctx.name);
            label = if colima == "default" {
                "Colima".into()
            } else {
                format!("Colima, profile {colima}")
            };
            let yaml =
                std::fs::read_to_string(home.join(".colima").join(&colima).join("colima.yaml"))
                    .unwrap_or_default();
            isolated = colima_isolated(&yaml, root);
        }
        _ => {
            if !info.server_version.is_empty() {
                label = format!("{label} {}", info.server_version);
            }
        }
    }
    let limits_apply = match engine {
        Some(Engine::Rootless) => info.cgroup_v2 && info.systemd,
        Some(Engine::Podman) if info.rootless => info.cgroup_v2 && info.systemd,
        _ => true,
    };
    Found::Ready(EngineInfo {
        engine,
        label,
        context: if ctx.current { String::new() } else { ctx.name },
        arch: info.arch,
        rootless: info.rootless || engine == Some(Engine::Rootless),
        limits_apply,
        eci: info.eci,
        colima_profile: colima,
        isolated,
    })
}

/// Whether the grant lets this engine run, and why not.
pub fn allowed(info: &EngineInfo, g: &Grant, root: &Path) -> Result<(), String> {
    if let Some(e) = info.engine {
        if !g.engines.contains(&e)
            && !(matches!(e, Engine::Rootless | Engine::DockerEngine)
                && g.engines.contains(&Engine::DockerEngine))
        {
            return Err(format!(
                "Your team doesn't allow {} for local services.",
                e.name()
            ));
        }
    } else if !g.engines.is_empty() {
        return Err("This engine isn't one your team allows for local services.".into());
    }
    if g.require_isolated_engine && !info.isolated {
        return Err(format!(
            "Your team requires an isolated engine: a Colima profile that mounts only {} (colima start ch --mounts {}:w), or Docker Desktop with Enhanced Container Isolation.",
            root.display(),
            root.display()
        ));
    }
    Ok(())
}

/// Notes a round's answer carries about the engine.
pub fn notes(info: &EngineInfo) -> Vec<String> {
    let mut v = Vec::new();
    if !info.limits_apply {
        v.push(
            "CPU and memory limits won't apply on this engine: it needs cgroup v2 with systemd."
                .into(),
        );
    }
    if info.engine == Some(Engine::Colima) && !info.isolated {
        v.push("This Colima profile shares your home folder with containers; a profile that mounts only the runner's folder keeps them apart.".into());
    }
    v
}

/// Where the engine keeps its data on the host, for the free-space check.
pub fn data_dir(info: &EngineInfo, home: &Path) -> PathBuf {
    match info.engine {
        Some(Engine::DockerDesktop) => home.join("Library/Containers/com.docker.docker"),
        Some(Engine::Colima) => home.join(".colima"),
        Some(Engine::Orbstack) => home.join(".orbstack"),
        Some(Engine::Podman) => home.join(".local/share/containers"),
        Some(Engine::Rootless) => home.join(".local/share/docker"),
        _ => PathBuf::from("/var/lib/docker"),
    }
}

/// The image runs under emulation here (an amd64-only image on an arm64
/// engine).
pub fn emulated(image_arch: &str, engine_arch: &str) -> bool {
    let i = norm_arch(image_arch.trim());
    let e = norm_arch(engine_arch.trim());
    !i.is_empty() && !e.is_empty() && i != e
}

/// A pull that failed on TLS: the registry it named, said plainly. Never
/// retried in a loop.
pub fn tls_line(stderr: &str, image: &str) -> Option<String> {
    let s = stderr.to_ascii_lowercase();
    let tls = s.contains("x509:")
        || s.contains("certificate signed by unknown authority")
        || s.contains("tls: failed to verify")
        || s.contains("tls handshake");
    tls.then(|| {
        format!(
            "Docker couldn't reach {}: check Docker Desktop's proxy settings.",
            runner_api::services::image_registry(image)
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::docker::fake::FakeCli;

    const HOME: &str = "/Users/dana";

    fn ctxs(rows: &[(&str, bool, &str)]) -> String {
        rows.iter()
            .map(|(n, c, e)| {
                serde_json::json!({"Name": n, "Current": c, "DockerEndpoint": e}).to_string()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn engines_are_told_apart_by_their_socket() {
        let h = Path::new(HOME);
        assert_eq!(
            engine_of(
                "unix:///Users/dana/.docker/run/docker.sock",
                "desktop-linux",
                h
            ),
            Some(Engine::DockerDesktop)
        );
        assert_eq!(
            engine_of("unix:///Users/dana/.colima/ch/docker.sock", "colima-ch", h),
            Some(Engine::Colima)
        );
        assert_eq!(
            engine_of(
                "unix:///Users/dana/.orbstack/run/docker.sock",
                "orbstack",
                h
            ),
            Some(Engine::Orbstack)
        );
        assert_eq!(
            engine_of(
                "unix:///var/folders/x/podman/podman-machine-default-api.sock",
                "podman-machine-default",
                h
            ),
            Some(Engine::Podman)
        );
        assert_eq!(
            engine_of("unix:///run/user/1000/docker.sock", "rootless", h),
            Some(Engine::Rootless)
        );
        assert_eq!(
            colima_profile("unix:///Users/dana/.colima/ch/docker.sock", "x"),
            "ch"
        );
        assert_eq!(
            colima_profile("unix:///Users/dana/.colima/default/docker.sock", "colima"),
            "default"
        );
    }

    #[test]
    fn a_colima_profile_is_isolated_only_with_the_runners_folder_mounted() {
        let root = Path::new("/Users/dana/.coderhelm");
        assert!(!colima_isolated("cpu: 2\nmounts: []\n", root));
        assert!(!colima_isolated("cpu: 2\n", root));
        assert!(colima_isolated(
            "mounts:\n  - location: /Users/dana/.coderhelm/work\n    writable: true\n",
            root
        ));
        assert!(!colima_isolated(
            "mounts:\n  - location: /Users/dana/.coderhelm/work\n  - location: /Users/dana\n",
            root
        ));
    }

    #[test]
    fn not_installed_and_not_running() {
        let cli = FakeCli::default();
        cli.on(&["context", "ls"], 127, "", "");
        assert_eq!(
            detect(&cli, Path::new(HOME), Path::new("/r"), EngineChoice::Auto),
            Found::NotInstalled
        );
        let cli = FakeCli::default();
        cli.on(
            &["context", "ls"],
            0,
            &ctxs(&[(
                "desktop-linux",
                true,
                "unix:///Users/dana/.docker/run/docker.sock",
            )]),
            "",
        );
        cli.on(&["info"], 1, "", "Cannot connect to the Docker daemon");
        let f = detect(&cli, Path::new(HOME), Path::new("/r"), EngineChoice::Auto);
        assert_eq!(f, Found::NotRunning(Some(Engine::DockerDesktop)));
        assert_eq!(
            not_running_line(Some(Engine::DockerDesktop)),
            "Docker Desktop isn't running."
        );
    }

    #[test]
    fn docker_desktop_with_its_version_and_eci() {
        let cli = FakeCli::default();
        cli.on(
            &["context", "ls"],
            0,
            &ctxs(&[
                ("default", false, "unix:///var/run/docker.sock"),
                (
                    "desktop-linux",
                    true,
                    "unix:///Users/dana/.docker/run/docker.sock",
                ),
            ]),
            "",
        );
        cli.on(
            &["info"],
            0,
            r#"{"ServerVersion":"28.4.0","Architecture":"aarch64","CgroupVersion":"2","OperatingSystem":"Docker Desktop","SecurityOptions":["name=seccomp,profile=builtin","name=enhanced-container-isolation"]}"#,
            "",
        );
        cli.on(
            &["version"],
            0,
            r#"{"Server":{"Platform":{"Name":"Docker Desktop 4.52.0 (210000)"}}}"#,
            "",
        );
        let Found::Ready(i) = detect(&cli, Path::new(HOME), Path::new("/r"), EngineChoice::Auto)
        else {
            panic!("ready")
        };
        assert_eq!(i.engine, Some(Engine::DockerDesktop));
        assert_eq!(i.label, "Docker Desktop 4.52");
        assert_eq!(i.arch, "arm64");
        assert!(i.eci && i.isolated && i.limits_apply);
        assert_eq!(i.context, "");
    }

    #[test]
    fn a_chosen_colima_profile_and_rootless_limits() {
        let cli = FakeCli::default();
        cli.on(
            &["context", "ls"],
            0,
            &ctxs(&[
                (
                    "desktop-linux",
                    true,
                    "unix:///Users/dana/.docker/run/docker.sock",
                ),
                (
                    "colima",
                    false,
                    "unix:///Users/dana/.colima/default/docker.sock",
                ),
                (
                    "colima-ch",
                    false,
                    "unix:///Users/dana/.colima/ch/docker.sock",
                ),
            ]),
            "",
        );
        cli.on(
            &["info"],
            0,
            r#"{"ServerVersion":"27.4.0","Architecture":"aarch64"}"#,
            "",
        );
        let Found::Ready(i) = detect(&cli, Path::new(HOME), Path::new("/r"), EngineChoice::Colima)
        else {
            panic!("ready")
        };
        assert_eq!(i.engine, Some(Engine::Colima));
        assert_eq!(i.context, "colima-ch");
        assert_eq!(i.label, "Colima, profile ch");
        assert!(cli.calls_with(&["--context", "colima-ch", "info"]).len() == 1);
        // Isolation is required and this profile's file isn't there.
        let g = Grant {
            repo: "acme/web".into(),
            engine: EngineChoice::Colima,
            cpus: 2,
            memory_gb: 2,
            disk_gb: 5,
            max_minutes: 30,
            registries: vec![],
            builds: false,
            engines: vec![Engine::Colima],
            require_isolated_engine: true,
            pull: Default::default(),
            job_container: false,
        };
        let why = allowed(&i, &g, Path::new("/Users/dana/.coderhelm")).unwrap_err();
        assert!(why.contains("colima start ch --mounts /Users/dana/.coderhelm:w"));
        let g2 = Grant {
            require_isolated_engine: false,
            engines: vec![Engine::DockerDesktop],
            ..g
        };
        assert!(allowed(&i, &g2, Path::new("/r"))
            .unwrap_err()
            .contains("doesn't allow Colima"));

        let rootless = parse_info(
            r#"{"ServerVersion":"27.4.0","Architecture":"x86_64","CgroupVersion":"1","CgroupDriver":"cgroupfs","SecurityOptions":["name=seccomp","name=rootless"]}"#,
        );
        assert!(rootless.rootless && !rootless.cgroup_v2);
        let podman = parse_info(
            r#"{"host":{"arch":"arm64","cgroupVersion":"v2","cgroupManager":"systemd","security":{"rootless":true}},"version":{"Version":"5.3.1"}}"#,
        );
        assert!(podman.rootless && podman.cgroup_v2 && podman.systemd);
        let info = EngineInfo {
            engine: Some(Engine::Rootless),
            limits_apply: false,
            ..Default::default()
        };
        assert!(notes(&info)[0].contains("cgroup v2"));
    }

    #[test]
    fn emulation_and_proxy_errors_are_named() {
        assert!(emulated("amd64", "aarch64"));
        assert!(!emulated("arm64", "aarch64"));
        assert!(!emulated("", "arm64"));
        let line = tls_line(
            "Error response from daemon: Get \"https://ghcr.io/v2/\": tls: failed to verify certificate: x509: certificate signed by unknown authority",
            "ghcr.io/acme/api:2",
        )
        .unwrap();
        assert_eq!(
            line,
            "Docker couldn't reach ghcr.io: check Docker Desktop's proxy settings."
        );
        assert!(tls_line("manifest unknown", "postgres:16").is_none());
    }
}
