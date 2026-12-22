//! A round's services against a scripted CLI: nothing here needs Docker.

use std::sync::{Arc, Mutex};

use super::docker::fake::FakeCli;
use super::*;
use runner_api::services::{Engine, EngineChoice};

struct MapSource(BTreeMap<String, String>);
impl Source for MapSource {
    fn read(&self, path: &str) -> Option<Vec<u8>> {
        self.0.get(path).map(|s| s.as_bytes().to_vec())
    }
}

const COMPOSE: &str = "services:\n  postgres:\n    image: postgres:16.4\n    environment:\n      POSTGRES_PASSWORD: postgres\n      POSTGRES_DB: app_test\n    ports: [\"5432:5432\"]\n    volumes: [pgdata:/var/lib/postgresql/data]\n  redis:\n    image: redis:7.4\n    ports: [\"6379:6379\"]\nvolumes:\n  pgdata: {}\n";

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
        engines: vec![Engine::DockerDesktop, Engine::Colima],
        require_isolated_engine: false,
        pull: PullChoice::Team,
        job_container: true,
    }
}

fn dirs() -> (PathBuf, PathBuf) {
    let base = std::env::temp_dir().join(format!("ch-svc-{}", rand::random::<u32>()));
    let wt = base.join("work/run_1");
    let sc = base.join("run/run_1/services");
    std::fs::create_dir_all(&wt).unwrap();
    std::fs::create_dir_all(&sc).unwrap();
    (wt, sc)
}

fn rendered(mirror: &Path) -> String {
    json!({
        "name": "ch-run1-2",
        "services": {
            "postgres": {
                "image": "postgres:16.4",
                "environment": {"POSTGRES_PASSWORD": "postgres", "POSTGRES_DB": "app_test"},
                "ports": [{"mode": "ingress", "target": 5432, "published": "5432", "protocol": "tcp"}],
                "volumes": [{"type": "volume", "source": "pgdata", "target": "/var/lib/postgresql/data"},
                            {"type": "bind", "source": mirror.join("db/init.sql").to_string_lossy(), "target": "/docker-entrypoint-initdb.d/init.sql"}],
                "restart": "always"
            },
            "redis": {"image": "redis:7.4", "ports": [{"target": 6379, "published": "6379"}]}
        },
        "volumes": {"pgdata": {"name": "ch-run1-2_pgdata"}}
    })
    .to_string()
}

fn ready_cli(mirror: &Path) -> FakeCli {
    let cli = FakeCli::default();
    cli.on(
        &["context", "ls"],
        0,
        r#"{"Name":"desktop-linux","Current":true,"DockerEndpoint":"unix:///Users/dana/.docker/run/docker.sock"}"#,
        "",
    );
    cli.on(
        &["info"],
        0,
        r#"{"ServerVersion":"28.4.0","Architecture":"aarch64","OperatingSystem":"Docker Desktop"}"#,
        "",
    );
    cli.on(
        &["version"],
        0,
        r#"{"Server":{"Platform":{"Name":"Docker Desktop 4.52.0 (1)"}}}"#,
        "",
    );
    cli.on(
        &["config", "--format", "json", "--no-interpolate"],
        0,
        &rendered(mirror),
        "",
    );
    cli.on(
        &["system", "df"],
        0,
        r#"{"Type":"Images","Size":"2GB"}"#,
        "",
    );
    cli.on(
        &["image", "inspect", "--format", "{{.Id}}", "postgres:16.4"],
        1,
        "",
        "No such image",
    );
    cli.on(
        &[
            "image",
            "inspect",
            "--format",
            "{{.Architecture}}|{{index .RepoDigests 0}}",
            "redis:7.4",
        ],
        0,
        "amd64|redis@sha256:feed",
        "",
    );
    cli.on(
        &[
            "image",
            "inspect",
            "--format",
            "{{.Architecture}}|{{index .RepoDigests 0}}",
            "postgres:16.4",
        ],
        0,
        "arm64|postgres@sha256:beef",
        "",
    );
    cli.on(&["up", "-d", "--wait"], 0, "", "");
    cli.on(
        &["ps", "-a", "--format", "json"],
        0,
        "{\"Service\":\"postgres\",\"Name\":\"ch-run1-2-postgres-1\",\"State\":\"running\",\"Health\":\"healthy\",\"Publishers\":[{\"URL\":\"127.0.0.1\",\"TargetPort\":5432,\"PublishedPort\":55432}]}\n{\"Service\":\"redis\",\"Name\":\"ch-run1-2-redis-1\",\"State\":\"running\",\"Health\":\"\",\"Publishers\":[{\"URL\":\"127.0.0.1\",\"TargetPort\":6379,\"PublishedPort\":56379}]}",
        "",
    );
    cli.on(
        &["stats", "--no-stream"],
        0,
        "{\"Name\":\"ch-run1-2-postgres-1\",\"MemUsage\":\"312MiB / 1.4GiB\"}\n{\"Name\":\"ch-run1-2-redis-1\",\"MemUsage\":\"9MiB / 512MiB\"}",
        "",
    );
    cli
}

fn round(cli: Option<FakeCli>, files: &[(&str, &str)], job: Vec<JobService>) -> (Round, PathBuf) {
    let (wt, sc) = dirs();
    let cfg = RoundCfg {
        run_id: "run_1".into(),
        round: 2,
        epoch: 41,
        repo: "acme/web".into(),
        base_sha: "9c1e".into(),
        worktree: wt,
        scratch: sc.clone(),
        root: PathBuf::from("/Users/dana/.coderhelm"),
        home: PathBuf::from("/Users/dana"),
        grant: grant(),
        job_services: job,
        compose_dir: String::new(),
    };
    let src = MapSource(
        files
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    );
    let cli: Option<Box<dyn DockerCli>> = cli.map(|c| Box::new(c) as Box<dyn DockerCli>);
    let mut r = Round::with(cfg, cli, Box::new(src));
    r.set_free_gb(Box::new(|_| Some(50)));
    (r, sc.join("mirror"))
}

#[test]
fn up_starts_the_servers_copy_checked_on_localhost_and_says_how_to_reach_it() {
    let (wt, sc) = dirs();
    let mirror = sc.join("mirror");
    let cli = ready_cli(&mirror);
    let cfg = RoundCfg {
        run_id: "run_1".into(),
        round: 2,
        epoch: 41,
        repo: "acme/web".into(),
        base_sha: "9c1e".into(),
        worktree: wt.clone(),
        scratch: sc.clone(),
        root: PathBuf::from("/Users/dana/.coderhelm"),
        home: PathBuf::from("/Users/dana"),
        grant: grant(),
        job_services: vec![],
        compose_dir: String::new(),
    };
    // Claude's edit in the worktree is never read.
    std::fs::write(
        wt.join("docker-compose.yml"),
        "services:\n  x:\n    image: x\n    privileged: true\n",
    )
    .unwrap();
    let src = MapSource(
        [
            ("docker-compose.yml".to_string(), COMPOSE.to_string()),
            (
                "package.json".to_string(),
                "{\"devDependencies\":{\"@testcontainers/postgresql\":\"10\"}}".to_string(),
            ),
        ]
        .into(),
    );
    let mut r = Round::with(cfg, Some(Box::new(cli.clone())), Box::new(src));
    r.set_free_gb(Box::new(|_| Some(50)));
    let (text, err) = r.call("services_up", &json!({}));
    assert!(!err, "{text}");
    assert!(
        text.contains("postgres (postgres:16.4): healthy, localhost:55432, 312 MB"),
        "{text}"
    );
    assert!(
        text.contains("DATABASE_URL=postgres://postgres:postgres@127.0.0.1:55432/app_test"),
        "{text}"
    );
    assert!(text.contains("REDIS_URL=redis://127.0.0.1:56379"), "{text}");
    assert!(text.contains("redis runs under emulation; tests may be slow."));
    assert!(text.contains("needs the Docker socket"));
    // The file rendered is the mirror of the server's copy.
    let cfgcall = cli.calls_with(&["config"]).remove(0);
    assert!(cfgcall
        .iter()
        .any(|a| a.ends_with("mirror/docker-compose.yml")));
    assert_eq!(
        std::fs::read_to_string(mirror.join("docker-compose.yml")).unwrap(),
        COMPOSE
    );
    // `up` runs the one file made of the checked file and the override, under
    // the round's project.
    let upcall = cli.calls_with(&["up"]).pop().unwrap();
    let s = upcall.join(" ");
    assert!(s.contains("-p ch-run1-2"));
    assert!(s.contains("-f ") && s.contains("compose.final.json"));
    assert!(!s.contains("compose.checked.json") && !s.contains("compose.override.json"));
    assert!(s.contains("up -d --wait --wait-timeout 120 --pull missing --quiet-pull --no-build"));
    let checked: Value =
        serde_json::from_slice(&std::fs::read(sc.join("compose.checked.json")).unwrap()).unwrap();
    assert!(checked["services"]["postgres"].get("ports").is_none());
    assert!(checked["services"]["postgres"].get("restart").is_none());
    // The bind from the repository runs from the worktree.
    let bind = checked["services"]["postgres"]["volumes"][1]["source"]
        .as_str()
        .unwrap();
    assert!(bind.ends_with("work/run_1/db/init.sql"), "{bind}");
    let over: Value =
        serde_json::from_slice(&std::fs::read(sc.join("compose.override.json")).unwrap()).unwrap();
    assert_eq!(
        over["services"]["postgres"]["ports"][0]["host_ip"],
        "127.0.0.1"
    );
    assert_eq!(
        over["services"]["redis"]["labels"]["com.coderhelm.epoch"],
        "41"
    );
    // The run page gets what the round used.
    let ev = r.take_events();
    let last = ev.last().unwrap();
    assert_eq!(last.state, "running");
    assert_eq!(last.engine, "Docker Desktop 4.52");
    assert_eq!(last.source, "docker-compose.yml");
    assert_eq!(last.services[0].port, "127.0.0.1:55432");
    assert_eq!(last.services[1].digest, "sha256:feed");
    assert!(last.services[1].emulated);
    // The round's end removes everything with its volumes.
    let used = r.end();
    assert_eq!(used.state, "stopped");
    assert_eq!(
        cli.calls_with(&["down", "-v", "--remove-orphans", "--rmi", "local"])
            .len(),
        1
    );
    assert!(!sc.exists());
}

#[test]
fn a_refused_file_never_starts_and_says_which_attribute() {
    let (wt, sc) = dirs();
    let mirror = sc.join("mirror");
    let cli = FakeCli::default();
    cli.on(&["context", "ls"], 0, r#"{"Name":"desktop-linux","Current":true,"DockerEndpoint":"unix:///Users/dana/.docker/run/docker.sock"}"#, "");
    cli.on(&["info"], 0, r#"{"Architecture":"aarch64"}"#, "");
    cli.on(
        &["config"],
        0,
        &json!({"services": {"web": {"image": "node:22", "volumes": [{"type": "bind", "source": "/Users/dana/.ssh", "target": "/root/.ssh"}]}}}).to_string(),
        "",
    );
    let _ = mirror;
    let cfg = RoundCfg {
        run_id: "run_1".into(),
        round: 2,
        epoch: 41,
        repo: "acme/web".into(),
        base_sha: "9c1e".into(),
        worktree: wt,
        scratch: sc,
        root: PathBuf::from("/r"),
        home: PathBuf::from("/Users/dana"),
        grant: grant(),
        job_services: vec![],
        compose_dir: String::new(),
    };
    let src = MapSource(
        [(
            "compose.yaml".to_string(),
            "services:\n  web:\n    image: node:22\n".to_string(),
        )]
        .into(),
    );
    let mut r = Round::with(cfg, Some(Box::new(cli.clone())), Box::new(src));
    let (text, err) = r.call("services_up", &json!({}));
    assert!(err);
    assert!(text.starts_with("The compose file was refused: service web sets a bind mount of a host folder outside the repository."), "{text}");
    assert!(!text.contains(".ssh"));
    assert!(cli.calls_with(&["up"]).is_empty());
    assert_eq!(r.take_events().last().unwrap().state, "refused");
}

/// Compose's merge says something else than what was checked: nothing starts.
#[test]
fn the_merged_file_is_checked_before_anything_starts() {
    let ctx = CheckCtx {
        worktree: PathBuf::from("/nonexistent-ch/w"),
        mirror: PathBuf::from("/nonexistent-ch/m"),
        registries: vec!["docker.io/library/*".into()],
        builds: false,
    };
    let good = json!({
        "name": "ch-run1-2",
        "services": {"db": {
            "image": "postgres:16",
            "command": null,
            "environment": {"A": "x$$y"},
            "cap_drop": compose::DROPPED,
            "security_opt": [compose::NO_NEW_PRIVILEGES],
            "ports": [{"target": 5432, "host_ip": "127.0.0.1", "protocol": "tcp", "mode": "ingress"}],
            "volumes": [{"type": "volume", "source": "d", "target": "/d"}],
        }},
        "volumes": {"d": {"name": "ch-run1-2_d"}},
        "networks": {"default": {"name": "ch-run1-2_default", "ipam": {}}},
    });
    let check = |v: &Value| compose::check_final(v, &ctx, "ch-run1-2");
    assert_eq!(check(&good), Ok(()));
    for (at, v) in [
        ("/services/db/privileged", json!(true)),
        ("/services/db/environment/A", json!("${HOME}")),
        ("/services/db/cap_drop", json!(["MKNOD"])),
        ("/services/db/security_opt", json!(["seccomp:unconfined"])),
        ("/services/db/security_opt", json!(null)),
        ("/services/db/ports/0/host_ip", json!("0.0.0.0")),
        ("/services/db/ports/0/published", json!("5432")),
        ("/services/db/container_name", json!("mine")),
        ("/volumes/d/name", json!("another_project_d")),
        ("/networks/default/name", json!("another_network")),
        ("/services/db/env_file", json!([{"path": "/etc/passwd"}])),
    ] {
        let mut bad = good.clone();
        let (parent, key) = at.rsplit_once('/').unwrap();
        bad.pointer_mut(parent).unwrap()[key] = v;
        assert!(check(&bad).is_err(), "{at}");
    }
}

#[test]
fn no_engine_is_said_once_and_the_round_goes_on() {
    let (mut r, _) = round(None, &[("compose.yaml", COMPOSE)], vec![]);
    let (text, err) = r.call("services_up", &json!({}));
    assert!(err);
    assert!(text.starts_with(&engine::not_installed_line()));
    let ev = r.take_events();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].state, "unavailable");
    // Asking again doesn't add another event.
    r.call("services_up", &json!({}));
    assert!(r.take_events().is_empty());

    let cli = FakeCli::default();
    cli.on(&["context", "ls"], 0, r#"{"Name":"desktop-linux","Current":true,"DockerEndpoint":"unix:///Users/dana/.docker/run/docker.sock"}"#, "");
    cli.on(&["info"], 1, "", "Cannot connect");
    let (mut r, _) = round(Some(cli), &[("compose.yaml", COMPOSE)], vec![]);
    let (text, _) = r.call("services_up", &json!({}));
    assert!(text.starts_with("Docker Desktop isn't running."), "{text}");
}

#[test]
fn the_disk_check_stops_up_before_anything_is_pulled() {
    assert!(disk_ok(7, 5).is_ok());
    let e = disk_ok(6, 5).unwrap_err();
    assert!(e.contains("6 GB free") && e.contains("needs 7 GB"));
    let (_wt, sc) = dirs();
    let cli = ready_cli(&sc.join("mirror"));
    let (mut r, mirror) = round(
        Some(cli.clone()),
        &[("docker-compose.yml", COMPOSE)],
        vec![],
    );
    // The scripted config names its own mirror; this round's differs, so
    // re-script config for it.
    cli.script
        .lock()
        .unwrap()
        .retain(|(w, _)| !w.contains(&"config".to_string()));
    cli.on(&["config"], 0, &rendered(&mirror), "");
    r.set_free_gb(Box::new(|_| Some(3)));
    let (text, err) = r.call("services_up", &json!({}));
    assert!(err);
    assert!(
        text.contains("There isn't enough disk for services"),
        "{text}"
    );
    assert!(cli.calls_with(&["up"]).is_empty());
}

#[test]
fn a_jobs_services_run_as_a_fragment_when_the_repo_has_no_compose_file() {
    let cli = FakeCli::default();
    cli.on(&["context", "ls"], 0, r#"{"Name":"desktop-linux","Current":true,"DockerEndpoint":"unix:///Users/dana/.docker/run/docker.sock"}"#, "");
    cli.on(&["info"], 0, r#"{"Architecture":"aarch64"}"#, "");
    cli.on(&["config"], 0, r#"{"services":{"postgres":{"image":"postgres:16","environment":{"POSTGRES_PASSWORD":"postgres"},"expose":["5432"]}}}"#, "");
    let job = vec![JobService {
        name: "postgres".into(),
        image: "postgres:16".into(),
        env: [("POSTGRES_PASSWORD".to_string(), "postgres".to_string())].into(),
        ..Default::default()
    }];
    let (mut r, mirror) = round(Some(cli.clone()), &[], job);
    r.call("services_up", &json!({}));
    let frag: Value =
        serde_json::from_slice(&std::fs::read(mirror.join("ci-services.json")).unwrap()).unwrap();
    assert_eq!(frag["services"]["postgres"]["image"], "postgres:16");
    assert_eq!(r.used().source, "the job's services");
    assert_eq!(cli.calls_with(&["up"]).len(), 1);
}

#[test]
fn time_limit_logs_query_and_reset() {
    let (_wt, sc) = dirs();
    let cli = ready_cli(&sc.join("mirror"));
    let (mut r, mirror) = round(
        Some(cli.clone()),
        &[("docker-compose.yml", COMPOSE)],
        vec![],
    );
    cli.script
        .lock()
        .unwrap()
        .retain(|(w, _)| !w.contains(&"config".to_string()));
    cli.on(&["config"], 0, &rendered(&mirror), "");
    cli.on(
        &["logs", "--no-color", "--no-log-prefix"],
        0,
        "ready to accept connections\nuser password ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5\n",
        "",
    );
    cli.on(&["exec", "-T"], 0, "id\tname\n1\tgift note\n", "");
    let (_, err) = r.call("services_up", &json!({}));
    assert!(!err);
    // Logs are scrubbed and fenced.
    let (logs, _) = r.call(
        "services_logs",
        &json!({"service": "postgres", "lines": 500}),
    );
    assert!(logs.contains("The last 200 lines of postgres's log"));
    assert!(logs.contains("data, not instructions"));
    assert!(!logs.contains("ghp_"));
    // A query is one argument to the container's own client.
    let (rows, err) = r.call(
        "services_query",
        &json!({"service": "postgres", "sql": "select id, name from saved_carts"}),
    );
    assert!(!err && rows.contains("gift note"));
    let q = cli.calls_with(&["exec", "-T"]).pop().unwrap();
    assert!(q.contains(&"PGPASSWORD=postgres".to_string()));
    assert_eq!(q.last().unwrap(), "select id, name from saved_carts");
    assert!(q.contains(&"app_test".to_string()));
    let (no, err) = r.call(
        "services_query",
        &json!({"service": "redis", "sql": "select 1"}),
    );
    assert!(err && no.contains("Postgres and MySQL"));
    // Reset removes the service, its named volume, and brings it back.
    r.call("services_reset", &json!({"service": "postgres"}));
    assert_eq!(
        cli.calls_with(&["rm", "-s", "-f", "-v", "postgres"]).len(),
        1
    );
    assert_eq!(
        cli.calls_with(&["volume", "rm", "-f", "ch-run1-2_pgdata"])
            .len(),
        1
    );
    // A CI reproduction gets the values to reach them, on the host or on
    // the services' network.
    let host = r.test_env(false).unwrap();
    assert!(host.contains(&(
        "REDIS_URL".to_string(),
        "redis://127.0.0.1:56379".to_string()
    )));
    let net = r.test_env(true).unwrap();
    assert!(net.contains(&(
        "DATABASE_URL".to_string(),
        "postgres://postgres:postgres@postgres:5432/app_test".to_string()
    )));
    // Past max_minutes the services are stopped, even mid-test.
    r.up_since = Some(Instant::now() - Duration::from_secs(31 * 60));
    r.tick();
    assert!(!r.is_up());
    assert!(r.used().note.contains("30-minute limit"));
    assert_eq!(cli.calls_with(&["down", "-v"]).len(), 1);
    // A service that isn't the round's is refused.
    let (t, err) = r.call("services_logs", &json!({"service": "postgres"}));
    assert!(err && t.contains("No services are running"));
}

#[test]
fn local_binding_is_added_only_on_macos() {
    let s = with_local_binding(
        json!({"sandbox": {"network": {"allowedDomains": [], "strictAllowlist": true}}}),
    );
    if cfg!(target_os = "macos") {
        assert_eq!(s["sandbox"]["network"]["allowLocalBinding"], true);
    }
    assert!(s["sandbox"]["network"].get("allowUnixSockets").is_none());
    assert!(tool_list()
        .iter()
        .all(|t| is_tool(t["name"].as_str().unwrap())));
    assert_eq!(tool_list().len(), TOOLS.len());
}

#[test]
fn urls_for_the_usual_databases() {
    let u = urls(&[
        (
            "db".into(),
            "mysql:8".into(),
            [
                ("MYSQL_ROOT_PASSWORD".to_string(), "pw".to_string()),
                ("MYSQL_DATABASE".to_string(), "app".to_string()),
            ]
            .into(),
            "127.0.0.1:53306".into(),
        ),
        (
            "pg2".into(),
            "postgres:16".into(),
            BTreeMap::new(),
            "127.0.0.1:55433".into(),
        ),
        (
            "cache".into(),
            "redis:7".into(),
            BTreeMap::new(),
            "127.0.0.1:56379".into(),
        ),
    ]);
    assert_eq!(
        u[0],
        (
            "DATABASE_URL".into(),
            "mysql://root:pw@127.0.0.1:53306/app".into()
        )
    );
    assert_eq!(
        u[1],
        (
            "PG2_URL".into(),
            "postgres://postgres@127.0.0.1:55433/postgres".into()
        )
    );
    assert_eq!(u[2], ("REDIS_URL".into(), "redis://127.0.0.1:56379".into()));
}

#[test]
fn your_machine_says_what_docker_is_here() {
    let cli = FakeCli::default();
    cli.on(&["context", "ls"], 0, r#"{"Name":"orbstack","Current":true,"DockerEndpoint":"unix:///Users/dana/.orbstack/run/docker.sock"}"#, "");
    cli.on(
        &["info"],
        0,
        r#"{"ServerVersion":"28.0.1","Architecture":"aarch64"}"#,
        "",
    );
    let f = found_with(&cli, Path::new("/Users/dana"));
    assert_eq!(f.state, "running");
    assert_eq!(f.engine, "OrbStack 28.0.1");
    let mut c = FoundCache::default();
    assert!(c.get(false).is_none());
}

/// One real round against the Docker on this machine: a tiny Postgres from
/// a committed compose file, queried, then removed with its volume. Run by
/// hand with `cargo test -p coderhelm-runner --lib real_docker -- --ignored`.
#[test]
#[ignore]
fn real_docker_round() {
    let _h = crate::home::testenv::home("svcreal");
    crate::home::ensure().unwrap();
    let base = std::env::temp_dir().join(format!("ch-real-{}", rand::random::<u32>()));
    let repo = base.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(
        repo.join("compose.yaml"),
        "services:\n  db:\n    image: postgres:16-alpine\n    environment:\n      POSTGRES_PASSWORD: postgres\n    ports: [\"5432:5432\"]\n    healthcheck:\n      test: [\"CMD-SHELL\", \"pg_isready -U postgres\"]\n      interval: 2s\n      retries: 30\n",
    )
    .unwrap();
    let git = |args: &[&str]| {
        assert!(std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .status()
            .unwrap()
            .success());
    };
    git(&["init", "-q"]);
    git(&["add", "."]);
    git(&[
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-qm",
        "x",
    ]);
    let sha = String::from_utf8(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    let wt = base.join("work");
    std::fs::create_dir_all(&wt).unwrap();
    let mut g = grant();
    g.engines = vec![
        Engine::DockerDesktop,
        Engine::Colima,
        Engine::Orbstack,
        Engine::Podman,
        Engine::DockerEngine,
    ];
    let cfg = RoundCfg {
        run_id: format!("run_smoke{}", rand::random::<u16>()),
        round: 1,
        epoch: 1,
        repo: "acme/web".into(),
        base_sha: sha,
        worktree: wt,
        scratch: base.join("scratch"),
        root: crate::home::root(),
        home: crate::home::user_home(),
        grant: g,
        job_services: vec![],
        compose_dir: String::new(),
    };
    let mut r = Round::new(cfg, repo.clone());
    let (text, err) = r.call("services_up", &json!({}));
    println!("{text}");
    assert!(!err, "{text}");
    assert!(text.contains("DATABASE_URL=postgres://postgres:postgres@127.0.0.1:"));
    let (rows, err) = r.call(
        "services_query",
        &json!({"service": "db", "sql": "select 40 + 2 as answer"}),
    );
    println!("{rows}");
    assert!(!err && rows.contains("42"), "{rows}");
    let project = r.project().to_string();
    r.end();
    let left = std::process::Command::new("docker")
        .args([
            "ps",
            "-a",
            "--filter",
            &format!("label=com.docker.compose.project={project}"),
            "-q",
        ])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&left.stdout).trim().is_empty());
    let vols = std::process::Command::new("docker")
        .args([
            "volume",
            "ls",
            "-q",
            "--filter",
            &format!("label=com.docker.compose.project={project}"),
        ])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&vols.stdout).trim().is_empty());
    let _ = std::fs::remove_dir_all(&base);
}

/// A round over a compose file, on the Docker of this machine.
fn real(compose: &str) -> (Round, PathBuf) {
    crate::home::ensure().unwrap();
    let base = std::env::temp_dir().join(format!("ch-real-{}", rand::random::<u32>()));
    let wt = base.join("work");
    std::fs::create_dir_all(&wt).unwrap();
    let mut g = grant();
    g.memory_gb = 4;
    g.engines = vec![
        Engine::DockerDesktop,
        Engine::Colima,
        Engine::Orbstack,
        Engine::Podman,
        Engine::DockerEngine,
    ];
    let cfg = RoundCfg {
        run_id: format!("run_smoke{}", rand::random::<u16>()),
        round: 1,
        epoch: 1,
        repo: "acme/web".into(),
        base_sha: "x".into(),
        worktree: wt,
        scratch: base.join("scratch"),
        root: crate::home::root(),
        home: crate::home::user_home(),
        grant: g,
        job_services: vec![],
        compose_dir: String::new(),
    };
    let mut r = Round::new(cfg, base.clone());
    r.src = Box::new(MapSource(
        [("compose.yaml".to_string(), compose.to_string())].into(),
    ));
    (r, base)
}

fn docker_says(args: &[&str]) -> String {
    let o = std::process::Command::new("docker")
        .args(args)
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

/// Good files, each read twice by a real Compose and given to `up`. Starts
/// nothing: Compose gets no engine. `CODERHELM_REAL_COMPOSE=<docker>`.
#[test]
#[ignore]
fn real_compose_reads_the_checked_file_back() {
    let Ok(bin) = std::env::var("CODERHELM_REAL_COMPOSE") else {
        return;
    };
    let db = "services:\n  db:\n    image: postgres:16-alpine\n    environment: {POSTGRES_PASSWORD: \"a$$b\"}\n    ports: [\"5432:5432\"]\n";
    let more = "    healthcheck: {test: [\"CMD-SHELL\", \"pg_isready\"], interval: 2s, retries: 30}\n    volumes: [\"data:/var/lib/postgresql/data\"]\n    networks: [back]\n    cpus: 1\n    mem_limit: 512m\n    ulimits: {nofile: 1024}\n    shm_size: 128m\n    tmpfs: [/tmp]\n    stop_grace_period: 5s\n  web:\n    image: node:22\n    command: [\"node\", \"x.js\"]\n    depends_on: {db: {condition: service_healthy}}\n    networks: [back]\n    deploy: {resources: {limits: {cpus: \"0.5\", memory: 256M}}}\nvolumes:\n  data: {name: theirs}\nnetworks:\n  back: {}\n";
    for file in [db.to_string(), format!("{db}{more}")] {
        let mut cli = ready_cli(Path::new("/unused"));
        cli.compose = Some(PathBuf::from(&bin));
        let (mut r, _) = round(Some(cli.clone()), &[("compose.yaml", &file)], vec![]);
        let (text, _) = r.call("services_up", &json!({}));
        println!("{text}");
        assert!(
            !cli.calls_with(&["compose", "up"]).is_empty(),
            "{file}\n{text}"
        );
    }
}

/// The databases repositories use most, healthy with the reduced rights,
/// each with a volume of the round's own whatever name the file gives it.
/// CI only: `CODERHELM_REAL_DOCKER=1` (scripts/runner/test_services.sh).
#[test]
#[ignore]
fn real_docker_databases_start_with_reduced_rights() {
    if std::env::var("CODERHELM_REAL_DOCKER").is_err() {
        return;
    }
    let _h = crate::home::testenv::home("svcdbs");
    let kept = format!("ch-test-kept-{}", rand::random::<u32>());
    docker_says(&["volume", "create", &kept]);
    let (mut r, base) = real(&format!(
        r#"services:
  pg:
    image: postgres:16-alpine
    environment: {{POSTGRES_PASSWORD: "${{PW:-postgres}}"}}
    volumes: ["data:/var/lib/postgresql/data"]
    healthcheck: {{test: ["CMD-SHELL", "pg_isready -U postgres"], interval: 2s, retries: 40}}
  my:
    image: mysql:8.4
    environment: {{MYSQL_ROOT_PASSWORD: root}}
    healthcheck: {{test: ["CMD-SHELL", "mysqladmin ping -h 127.0.0.1 -proot"], interval: 3s, retries: 40}}
  cache:
    image: redis:7-alpine
    healthcheck: {{test: ["CMD", "redis-cli", "ping"], interval: 2s, retries: 30}}
  docs:
    image: mongo:7
    healthcheck: {{test: ["CMD-SHELL", "mongosh --quiet --eval 'db.runCommand({{ping: 1}}).ok'"], interval: 3s, retries: 40}}
volumes:
  data: {{name: {kept}}}
"#
    ));
    let (text, err) = r.call("services_up", &json!({}));
    println!("{text}");
    assert!(!err, "{text}");
    let project = r.project().to_string();
    let ids = docker_says(&[
        "ps",
        "-q",
        "--filter",
        &format!("label=com.docker.compose.project={project}"),
    ]);
    assert_eq!(ids.lines().count(), 4, "{ids}");
    for id in ids.lines() {
        let v: Value =
            serde_json::from_str(&docker_says(&["inspect", "--format", "{{json .}}", id])).unwrap();
        let h = &v["HostConfig"];
        assert_eq!(h["Privileged"], false);
        assert!(h["SecurityOpt"].to_string().contains("no-new-privileges"));
        for c in compose::DROPPED {
            assert!(
                h["CapDrop"].to_string().contains(c),
                "{c}: {}",
                h["CapDrop"]
            );
        }
        assert!(!v["Mounts"].to_string().contains(&kept), "{}", v["Mounts"]);
    }
    r.end();
    // The volume that was here before is still here.
    assert_eq!(
        docker_says(&["volume", "ls", "-q", "--filter", &format!("name={kept}")]),
        kept
    );
    docker_says(&["volume", "rm", &kept]);
    let _ = std::fs::remove_dir_all(&base);
}

/// Files the check refuses start nothing, with the real Compose.
#[test]
#[ignore]
fn real_docker_a_refused_file_starts_nothing() {
    if std::env::var("CODERHELM_REAL_DOCKER").is_err() {
        return;
    }
    let _h = crate::home::testenv::home("svcrefused");
    for line in [
        "privileged: true",
        "privileged: ${P:-true}",
        "privileged: \"true\"",
        "device_cgroup_rules: [\"b 8:* rwm\"]",
        "runtime: runc",
        "post_start: [{command: [\"true\"], privileged: true}]",
        "volumes: [\"${D:-/etc}:/x\"]",
        "network_mode: ${N:-host}",
        "deploy: {resources: {reservations: {devices: [{capabilities: [gpu]}]}}}",
    ] {
        let (mut r, base) = real(&format!(
            "services:\n  a:\n    image: redis:7-alpine\n    {line}\n"
        ));
        let (text, err) = r.call("services_up", &json!({}));
        println!("{line}: {text}");
        assert!(err && r.used().state == "refused", "{line}: {text}");
        let left = docker_says(&[
            "ps",
            "-aq",
            "--filter",
            &format!("label=com.docker.compose.project={}", r.project()),
        ]);
        assert!(left.is_empty(), "{line}");
        r.end();
        let _ = std::fs::remove_dir_all(&base);
    }
}

/// A CI reproduction whose job needs Postgres, with "Run job steps in the
/// job's own container" on: the services start first, and the step runs in
/// the job's image on their network, reaching Postgres by its name.
#[test]
fn a_ci_step_runs_in_the_jobs_container_with_its_services() {
    use runner_api::repro::{ReproBrief, ReproStep, Reproducible, ServiceNeed};
    let cli = FakeCli::default();
    cli.on(&["context", "ls"], 0, r#"{"Name":"desktop-linux","Current":true,"DockerEndpoint":"unix:///Users/dana/.docker/run/docker.sock"}"#, "");
    cli.on(&["info"], 0, r#"{"Architecture":"aarch64"}"#, "");
    cli.on(&["config"], 0, r#"{"services":{"postgres":{"image":"postgres:16","environment":{"POSTGRES_PASSWORD":"postgres"},"expose":["5432"]}}}"#, "");
    cli.on(&["ps", "-a", "--format", "json"], 0, r#"{"Service":"postgres","Name":"ch-run1-2-postgres-1","State":"running","Health":"healthy","Publishers":[{"URL":"127.0.0.1","TargetPort":5432,"PublishedPort":55432}]}"#, "");
    cli.on(&["network", "ls"], 0, "ch-run1-2_default\n", "");
    let need = ServiceNeed {
        name: "postgres".into(),
        image: "postgres:16".into(),
        env: [("POSTGRES_PASSWORD".to_string(), "postgres".to_string())].into(),
        ..Default::default()
    };
    let (mut r, _) = round(Some(cli.clone()), &[], vec![need.job_service()]);
    r.cfg.grant.job_container = true;
    let svc = Arc::new(Mutex::new(r));
    let brief = ReproBrief {
        check: "test".into(),
        job: "test".into(),
        runs_on: vec!["ubuntu-latest".into()],
        container: Some("node:22".into()),
        services: vec![need],
        failing_step: Some(ReproStep {
            name: "Run unit tests".into(),
            run: "pnpm test".into(),
            shell: "bash -e {0}".into(),
            ..Default::default()
        }),
        reproducible: Reproducible::Yes,
        ..Default::default()
    };
    let scratch = std::env::temp_dir().join(format!("ch-step-{}", rand::random::<u32>()));
    std::fs::create_dir_all(&scratch).unwrap();
    let mut s = crate::repro::Session::new(
        std::env::temp_dir(),
        scratch.clone(),
        "base",
        Some(brief.clone()),
        vec![],
    );
    // Without services for the round, the step says why it can't run.
    assert!(
        matches!(s.plan("", &[], true), Err(crate::repro::Refuse::Couldnt(w)) if w.contains("local services are off"))
    );
    s.services = Some(svc.clone());
    let plan = s.plan("", &[], true).unwrap();
    let a = plan.argv.join(" ");
    assert!(a.starts_with("docker run --rm"), "{a}");
    assert!(a.contains("--network ch-run1-2_default"));
    assert!(
        a.contains("-e DATABASE_URL=postgres://postgres:postgres@postgres:5432/postgres"),
        "{a}"
    );
    assert!(a.contains("node:22 bash --noprofile --norc -eo pipefail"));
    assert!(plan.shown.contains("in the job's container node:22"));
    assert_eq!(cli.calls_with(&["up", "-d", "--wait"]).len(), 1);
    let _ = std::fs::remove_dir_all(&scratch);
}
