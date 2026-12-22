//! The container engine's CLI, behind a trait so every rule above it is
//! tested without Docker. The runner calls it outside Claude's sandbox,
//! with a fixed, small environment: `PATH`, `HOME`, and the engine's
//! `DOCKER_HOST` or `DOCKER_CONTEXT` when the person picked one. Nothing
//! from the repository or Claude reaches it but the checked file.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

/// What one CLI call came to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Out {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl Out {
    pub fn ok(&self) -> bool {
        self.code == 0
    }
}

/// `docker` (or `podman`), as the runner calls it.
pub trait DockerCli: Send {
    /// Runs the CLI with `args`; past `timeout`, the call is killed and
    /// answers code 124.
    fn run(&self, args: &[String], timeout: Duration) -> Out;
    /// The CLI's own name (`docker`, `podman`), for messages.
    fn name(&self) -> &str {
        "docker"
    }
}

/// The real CLI.
pub struct RealCli {
    pub bin: PathBuf,
    pub env: Vec<(String, String)>,
}

/// Output kept per stream, from the end.
const OUTPUT_MAX: usize = 2 * 1024 * 1024;

impl DockerCli for RealCli {
    fn run(&self, args: &[String], timeout: Duration) -> Out {
        let mut cmd = Command::new(&self.bin);
        cmd.args(args)
            .env_clear()
            .envs(self.env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(_) => {
                return Out {
                    code: 127,
                    ..Default::default()
                }
            }
        };
        let read = |r: Option<Box<dyn Read + Send>>| {
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                if let Some(mut r) = r {
                    let mut chunk = [0u8; 8192];
                    while let Ok(n) = r.read(&mut chunk) {
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if buf.len() > OUTPUT_MAX {
                            let cut = buf.len() - OUTPUT_MAX;
                            buf.drain(..cut);
                        }
                    }
                }
                String::from_utf8_lossy(&buf).to_string()
            })
        };
        let out_t = read(
            child
                .stdout
                .take()
                .map(|s| Box::new(s) as Box<dyn Read + Send>),
        );
        let err_t = read(
            child
                .stderr
                .take()
                .map(|s| Box::new(s) as Box<dyn Read + Send>),
        );
        let started = Instant::now();
        let code = loop {
            match child.try_wait() {
                Ok(Some(st)) => break st.code().unwrap_or(1),
                Ok(None) if started.elapsed() > timeout => {
                    let _ = child.kill();
                    let _ = child.wait();
                    break 124;
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(100)),
                Err(_) => break 1,
            }
        };
        Out {
            code,
            stdout: out_t.join().unwrap_or_default(),
            stderr: err_t.join().unwrap_or_default(),
        }
    }

    fn name(&self) -> &str {
        self.bin
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("docker")
    }
}

/// Where engines put their CLI when it isn't on the daemon's `PATH`
/// (launchd gives a short one).
pub fn cli_dirs(home: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::env::var("PATH")
        .unwrap_or_default()
        .split(':')
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .collect();
    for d in [
        "/usr/local/bin",
        "/opt/homebrew/bin",
        "/usr/bin",
        "/Applications/Docker.app/Contents/Resources/bin",
        "/opt/podman/bin",
    ] {
        v.push(PathBuf::from(d));
    }
    v.push(home.join(".docker/bin"));
    v.push(home.join(".orbstack/bin"));
    v.push(home.join(".rd/bin"));
    v
}

/// The first `name` in `dirs`.
pub fn find_in(dirs: &[PathBuf], name: &str) -> Option<PathBuf> {
    dirs.iter().map(|d| d.join(name)).find(|p| p.is_file())
}

/// The CLI's environment: a plain `PATH` (with the CLI's own folder, so
/// compose plugins and credential helpers are found), `HOME`, and the
/// engine's host or context when one is set.
pub fn cli_env(bin: &Path, home: &Path, docker_host: &str, context: &str) -> Vec<(String, String)> {
    let mut path: Vec<String> = Vec::new();
    if let Some(d) = bin.parent() {
        path.push(d.to_string_lossy().into());
    }
    for d in cli_dirs(home) {
        let s = d.to_string_lossy().to_string();
        if !path.contains(&s) {
            path.push(s);
        }
    }
    let mut env = vec![
        ("PATH".to_string(), path.join(":")),
        ("HOME".to_string(), home.to_string_lossy().to_string()),
    ];
    if !docker_host.is_empty() {
        env.push(("DOCKER_HOST".into(), docker_host.into()));
    } else if !context.is_empty() {
        env.push(("DOCKER_CONTEXT".into(), context.into()));
    }
    env
}

/// JSON the CLI printed as one array or as one object per line.
pub fn json_rows(text: &str) -> Vec<Value> {
    let t = text.trim();
    if t.starts_with('[') {
        return serde_json::from_str::<Vec<Value>>(t).unwrap_or_default();
    }
    t.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l.trim()).ok())
        .collect()
}

/// One container of the project, from `compose ps --format json`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PsRow {
    pub service: String,
    pub name: String,
    /// `running`, `exited`, `created`.
    pub state: String,
    /// `healthy`, `unhealthy`, `starting`, or empty without a check.
    pub health: String,
    /// (container port, `127.0.0.1:<host port>`).
    pub ports: Vec<(u16, String)>,
    pub image: String,
}

pub fn parse_ps(text: &str) -> Vec<PsRow> {
    json_rows(text)
        .iter()
        .map(|r| {
            let mut ports = Vec::new();
            for p in r["Publishers"].as_array().cloned().unwrap_or_default() {
                let target = p["TargetPort"].as_u64().unwrap_or(0) as u16;
                let published = p["PublishedPort"].as_u64().unwrap_or(0);
                let url = p["URL"].as_str().unwrap_or("");
                if target > 0 && published > 0 && (url == "127.0.0.1" || url.is_empty()) {
                    let host = format!("127.0.0.1:{published}");
                    if !ports.iter().any(|(t, h)| *t == target && *h == host) {
                        ports.push((target, host));
                    }
                }
            }
            PsRow {
                service: r["Service"].as_str().unwrap_or("").to_string(),
                name: r["Name"].as_str().unwrap_or("").to_string(),
                state: r["State"].as_str().unwrap_or("").to_lowercase(),
                health: r["Health"].as_str().unwrap_or("").to_lowercase(),
                ports,
                image: r["Image"].as_str().unwrap_or("").to_string(),
            }
        })
        .collect()
}

/// A size as the CLI prints it (`312MiB`, `1.5GB`, `0B`), in MB.
pub fn size_mb(s: &str) -> u64 {
    let t = s.trim();
    let split = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(t.len());
    let n: f64 = t[..split].parse().unwrap_or(0.0);
    let unit = t[split..].trim().to_ascii_lowercase();
    let mb = match unit.as_str() {
        "b" | "" => n / 1_000_000.0,
        "kb" | "kib" | "k" => n / 1000.0,
        "mb" | "mib" | "m" => n,
        "gb" | "gib" | "g" => n * 1000.0,
        "tb" | "tib" | "t" => n * 1_000_000.0,
        _ => 0.0,
    };
    mb.round() as u64
}

/// Memory in use per container name, from `stats --no-stream --format
/// json` (`MemUsage` is "312MiB / 2GiB").
pub fn parse_stats(text: &str) -> Vec<(String, u64)> {
    json_rows(text)
        .iter()
        .map(|r| {
            let used = r["MemUsage"]
                .as_str()
                .unwrap_or("")
                .split('/')
                .next()
                .unwrap_or("")
                .to_string();
            (r["Name"].as_str().unwrap_or("").to_string(), size_mb(&used))
        })
        .collect()
}

/// Space the engine already uses, from `system df --format json`, in MB.
pub fn parse_df_used_mb(text: &str) -> u64 {
    json_rows(text)
        .iter()
        .map(|r| size_mb(r["Size"].as_str().unwrap_or("0B")))
        .sum()
}

/// `--format` arguments, spelled once.
pub fn args(words: &[&str]) -> Vec<String> {
    words.iter().map(|s| s.to_string()).collect()
}

#[cfg(test)]
pub mod fake {
    //! A CLI that answers from a script and records what it was asked.
    use super::*;
    use std::sync::{Arc, Mutex};

    type Script = Arc<Mutex<Vec<(Vec<String>, Out)>>>;

    #[derive(Clone, Default)]
    pub struct FakeCli {
        /// (words the call must contain in order, the answer). The first
        /// match answers; unmatched calls answer code 0 with no output.
        pub script: Script,
        pub calls: Arc<Mutex<Vec<Vec<String>>>>,
        /// A real `docker` that answers `compose config` (which needs no
        /// engine, and is given none); nothing else reaches it.
        pub compose: Option<PathBuf>,
    }

    impl FakeCli {
        pub fn on(&self, words: &[&str], code: i32, stdout: &str, stderr: &str) -> &Self {
            self.script.lock().unwrap().push((
                words.iter().map(|s| s.to_string()).collect(),
                Out {
                    code,
                    stdout: stdout.into(),
                    stderr: stderr.into(),
                },
            ));
            self
        }

        pub fn calls(&self) -> Vec<Vec<String>> {
            self.calls.lock().unwrap().clone()
        }

        /// Calls whose words include all of `words`.
        pub fn calls_with(&self, words: &[&str]) -> Vec<Vec<String>> {
            self.calls()
                .into_iter()
                .filter(|c| words.iter().all(|w| c.iter().any(|a| a == w)))
                .collect()
        }
    }

    fn contains_in_order(call: &[String], words: &[String]) -> bool {
        let mut it = call.iter();
        words.iter().all(|w| it.any(|a| a == w))
    }

    fn merge(a: &mut Value, b: Value) {
        match (a, b) {
            (Value::Object(a), Value::Object(b)) => {
                for (k, v) in b {
                    merge(a.entry(k).or_insert(Value::Null), v);
                }
            }
            (a, b) => *a = b,
        }
    }

    /// What `docker compose config` makes of the two files it is given:
    /// the second over the first, volumes named after the project.
    fn merged(args: &[String]) -> Option<Out> {
        let files: Vec<&String> = args
            .windows(2)
            .filter(|w| w[0] == "-f")
            .map(|w| &w[1])
            .collect();
        if files.len() != 2 || !args.iter().any(|a| a == "config") {
            return None;
        }
        let project = &args[args.iter().position(|a| a == "-p")? + 1];
        let mut out = Value::Null;
        for f in files {
            merge(
                &mut out,
                serde_json::from_slice(&std::fs::read(f).ok()?).ok()?,
            );
        }
        for (k, v) in out["volumes"].as_object_mut().into_iter().flatten() {
            v["name"] = Value::String(format!("{project}_{k}"));
        }
        Some(Out {
            code: 0,
            stdout: out.to_string(),
            stderr: String::new(),
        })
    }

    impl DockerCli for FakeCli {
        fn run(&self, args: &[String], timeout: Duration) -> Out {
            self.calls.lock().unwrap().push(args.to_vec());
            if let Some(bin) = &self.compose {
                let at = args.iter().position(|a| a == "compose");
                if let Some(at) = at.filter(|_| args.iter().any(|a| a == "config")) {
                    return RealCli {
                        bin: bin.clone(),
                        env: [
                            ("PATH", "/usr/bin:/bin"),
                            ("HOME", &std::env::temp_dir().to_string_lossy()),
                            ("DOCKER_HOST", "unix:///nonexistent"),
                        ]
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .to_vec(),
                    }
                    .run(&args[at..], timeout);
                }
            }
            if let Some(out) = merged(args) {
                return out;
            }
            self.script
                .lock()
                .unwrap()
                .iter()
                .find(|(w, _)| contains_in_order(args, w))
                .map(|(_, o)| o.clone())
                .unwrap_or_default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_clis_json_is_read_either_way() {
        let lines = "{\"Service\":\"postgres\",\"Name\":\"ch-run12345-2-postgres-1\",\"State\":\"running\",\"Health\":\"healthy\",\"Image\":\"postgres:16.4\",\"Publishers\":[{\"URL\":\"127.0.0.1\",\"TargetPort\":5432,\"PublishedPort\":55432,\"Protocol\":\"tcp\"}]}\n{\"Service\":\"redis\",\"Name\":\"ch-run12345-2-redis-1\",\"State\":\"running\",\"Health\":\"\",\"Publishers\":[]}";
        let rows = parse_ps(lines);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].ports, vec![(5432, "127.0.0.1:55432".to_string())]);
        assert_eq!(rows[0].health, "healthy");
        let arr = format!("[{}]", lines.replace('\n', ","));
        assert_eq!(parse_ps(&arr), rows);
        // A publisher on every address is never shown as ours.
        let wide = r#"{"Service":"x","Publishers":[{"URL":"0.0.0.0","TargetPort":80,"PublishedPort":8080}]}"#;
        assert!(parse_ps(wide)[0].ports.is_empty());
    }

    #[test]
    fn sizes_and_memory() {
        assert_eq!(size_mb("312MiB"), 312);
        assert_eq!(size_mb("1.5GB"), 1500);
        assert_eq!(size_mb("0B"), 0);
        assert_eq!(size_mb("9.1MiB"), 9);
        let s = parse_stats(r#"{"Name":"ch-a-1-postgres-1","MemUsage":"312MiB / 2GiB"}"#);
        assert_eq!(s, vec![("ch-a-1-postgres-1".to_string(), 312)]);
        let df = "{\"Type\":\"Images\",\"Size\":\"4.2GB\"}\n{\"Type\":\"Containers\",\"Size\":\"20MB\"}\n{\"Type\":\"Local Volumes\",\"Size\":\"1.1GB\"}\n{\"Type\":\"Build Cache\",\"Size\":\"0B\"}";
        assert_eq!(parse_df_used_mb(df), 5320);
    }

    #[test]
    fn the_cli_gets_a_small_environment() {
        let env = cli_env(
            Path::new("/usr/local/bin/docker"),
            Path::new("/Users/dana"),
            "",
            "colima-ch",
        );
        let keys: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, vec!["PATH", "HOME", "DOCKER_CONTEXT"]);
        assert!(env[0].1.starts_with("/usr/local/bin"));
    }
}
