//! The environment CoderHelm proposes for a repository, read from the
//! repository: the CI job that runs its tests, its compose file, its lock
//! files and the files that pin a language version. Every line says where it
//! came from, and what can't run here is listed, never dropped quietly.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_yaml::Value;

use super::{CloudEnv, Service, ServiceKind, Step, LANGUAGES};
use crate::test_env::{self, is_install, join, lines_of, own_steps, runs_checks, s, TestEnv};

/// One line of the proposal and the file it came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reason {
    pub what: String,
    pub from: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Proposal {
    pub env: CloudEnv,
    pub reasons: Vec<Reason>,
    /// What the repository uses that this can't start, in one line each.
    pub left_out: Vec<Reason>,
    /// Secrets the CI job reads, by name: a step may need one.
    pub secrets_seen: Vec<String>,
}

/// The files besides workflows a proposal reads, from a tree.
pub fn files_to_read(tree: &[String], dir: &str) -> Vec<String> {
    let mut out = Vec::new();
    for name in COMPOSE.iter().chain(VERSION_FILES) {
        for d in [dir, ""] {
            let p = join(d, name);
            if tree.contains(&p) && !out.contains(&p) {
                out.push(p);
            }
        }
    }
    out
}

const COMPOSE: &[&str] = &[
    "compose.yaml",
    "compose.yml",
    "docker-compose.yaml",
    "docker-compose.yml",
];
const VERSION_FILES: &[&str] = &[
    ".tool-versions",
    ".nvmrc",
    ".node-version",
    ".python-version",
    ".ruby-version",
    ".java-version",
    "go.mod",
    "rust-toolchain.toml",
    "rust-toolchain",
];

/// A version as a tool manager takes it: "v20.11.0" is 20.11.0, "3.12.x" is
/// 3.12. `None` for a range, an alias or an expression.
fn version(v: &str) -> Option<String> {
    let v = v.trim().trim_matches(['"', '\'']).trim_start_matches('v');
    let v = v.strip_suffix(".x").unwrap_or(v);
    let v = v.strip_suffix(".x").unwrap_or(v);
    (!v.is_empty()
        && v.len() <= 40
        && v.starts_with(|c: char| c.is_ascii_digit())
        && v.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+' | '_')))
    .then(|| v.to_string())
}

/// The versions a repository's own file pins.
fn pinned(path: &str, text: &str) -> Vec<(&'static str, String)> {
    let first = text
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('#'))
        .unwrap_or("");
    let one = |lang: &'static str, v: &str| version(v).map(|v| (lang, v)).into_iter().collect();
    match path.rsplit('/').next().unwrap_or(path) {
        ".nvmrc" | ".node-version" => one("node", first),
        ".python-version" => one("python", first),
        ".ruby-version" => one("ruby", first.trim_start_matches("ruby-")),
        ".java-version" => one("java", first),
        "go.mod" => text
            .lines()
            .find_map(|l| l.trim().strip_prefix("go "))
            .map(|v| one("go", v))
            .unwrap_or_default(),
        "rust-toolchain" | "rust-toolchain.toml" => text
            .lines()
            .find_map(|l| l.trim().strip_prefix("channel"))
            .map(|l| l.trim_start_matches([' ', '=']))
            .or(Some(first))
            .map(|v| one("rust", v))
            .unwrap_or_default(),
        ".tool-versions" => text
            .lines()
            .filter_map(|l| {
                let mut w = l.split_whitespace();
                let name = match w.next()? {
                    "nodejs" => "node",
                    "golang" => "go",
                    n => n,
                };
                let lang = LANGUAGES.into_iter().find(|x| *x == name)?;
                Some((lang, version(w.next()?)?))
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn plain(v: Option<&Value>) -> String {
    let v = s(v);
    if v.contains("${") || v.contains('\n') {
        String::new()
    } else {
        v
    }
}

/// A service's settings, from a map or a compose list of `NAME=value`.
fn settings(v: Option<&Value>) -> BTreeMap<String, String> {
    match v {
        Some(Value::Mapping(m)) => m
            .iter()
            .map(|(k, v)| (s(Some(k)), plain(Some(v))))
            .collect(),
        Some(Value::Sequence(l)) => l
            .iter()
            .filter_map(|x| {
                let t = plain(Some(x));
                let (k, v) = t.split_once('=')?;
                Some((k.to_string(), v.to_string()))
            })
            .collect(),
        _ => BTreeMap::new(),
    }
}

/// One service as a workflow or a compose file declares it. `named`: other
/// parts reach it by its name instead of localhost.
fn service(name: &str, v: &Value, named: bool) -> Option<Service> {
    let image = s(v.get("image"));
    let kind = ServiceKind::of_image(&image)?;
    let e = settings(v.get("environment").or(v.get("env")));
    let get = |k: &str| e.get(k).cloned().unwrap_or_default();
    let tag = image
        .split('@')
        .next()
        .and_then(|i| i.rsplit('/').next())
        .and_then(|i| i.split_once(':'))
        .map(|(_, t)| t.to_string())
        .unwrap_or_default();
    let mut out = Service::new(kind);
    match kind {
        ServiceKind::Postgres => {
            let main: String = tag.chars().take_while(char::is_ascii_digit).collect();
            if main.parse::<u32>().is_ok_and(|v| v >= 10) {
                out.version = main;
            }
            out.user = get("POSTGRES_USER");
            out.password = get("POSTGRES_PASSWORD");
            out.database = get("POSTGRES_DB");
        }
        ServiceKind::Mysql => {
            out.user = get("MYSQL_USER");
            out.password = if out.user.is_empty() {
                get("MYSQL_ROOT_PASSWORD")
            } else {
                get("MYSQL_PASSWORD")
            };
            out.database = get("MYSQL_DATABASE");
        }
        ServiceKind::Redis => {}
    }
    if named && !name.contains(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_')) {
        out.host = name.to_string();
    } else {
        // "5433:5432": the tests reach it on the first one.
        out.port = v
            .get("ports")
            .and_then(|p| p.as_sequence())
            .into_iter()
            .flatten()
            .filter_map(|p| {
                let p = s(Some(p));
                let p = p.split('/').next()?.to_string();
                let (host, inside) = p.rsplit_once(':')?;
                (inside.parse::<u16>().ok()? == kind.port())
                    .then(|| host.rsplit(':').next()?.parse::<u16>().ok())?
            })
            .find(|p| *p != kind.port())
            .unwrap_or(0);
    }
    Some(out)
}

/// The services a workflow's job or a compose file declares: the ones this
/// can run, and the names of the ones it can't.
fn services(v: Option<&Value>, named: bool) -> (Vec<Service>, Vec<String>) {
    let (mut can, mut cannot): (Vec<Service>, Vec<String>) = Default::default();
    for (name, x) in v.and_then(|v| v.as_mapping()).into_iter().flatten() {
        let name = s(Some(name));
        match service(&name, x, named) {
            Some(sv) if !can.iter().any(|c| c.kind == sv.kind) => can.push(sv),
            Some(sv) => cannot.push(format!("{name} (a second {})", sv.kind.as_str())),
            // Without an image it is the repository's own program.
            None if s(x.get("image")).is_empty() => {}
            None => cannot.push(format!("{name} ({})", s(x.get("image")))),
        }
    }
    (can, cannot)
}

/// The job `source` ("path (job)") names, with its workflow's path.
fn job_of(workflows: &[(String, String)], source: &str) -> Option<(String, Value)> {
    let (path, name) = source.strip_suffix(')')?.rsplit_once(" (")?;
    let text = &workflows.iter().find(|(p, _)| p == path)?.1;
    let doc: Value = serde_yaml::from_str(text).ok()?;
    let job = doc.get("jobs")?.get(name)?.clone();
    Some((path.to_string(), job))
}

/// The services the CI job of `env` declares: a run whose team set nothing
/// starts them beside its tests, as CI does.
pub fn ci_services(workflows: &[(String, String)], env: &TestEnv) -> Vec<Service> {
    job_of(workflows, &env.source)
        .map(|(_, job)| services(job.get("services"), job.get("container").is_some()).0)
        .unwrap_or_default()
}

/// The names of the secrets a workflow text reads.
fn secrets_in(v: &Value) -> Vec<String> {
    let text = serde_yaml::to_string(v).unwrap_or_default();
    let mut out: Vec<String> = text
        .split("secrets.")
        .skip(1)
        .map(|r| {
            r.chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect::<String>()
        })
        .filter(|n| !n.is_empty() && super::check_name(n).is_ok())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// A step's folder: its own, or the job's default. `None` when it leaves the
/// repository or is an expression.
fn step_dir(step: &Value, job: &Value) -> Option<String> {
    let of = |v: Option<&Value>| {
        s(v).trim_start_matches("./")
            .trim_end_matches('/')
            .trim_end_matches('.')
            .to_string()
    };
    let own = of(step.get("working-directory"));
    let dir = if own.is_empty() {
        of(job
            .get("defaults")
            .and_then(|d| d.get("run"))
            .and_then(|r| r.get("working-directory")))
    } else {
        own
    };
    super::folder(&dir).then_some(dir)
}

fn short(run: &str) -> String {
    let l = lines_of(run).into_iter().next().unwrap_or_default();
    let mut t: String = l.chars().take(60).collect();
    if l.chars().count() > 60 {
        t.push_str("...");
    }
    t
}

/// The proposal. `read` gives a file's text; `focus` is the files a run
/// changes, or none for the repository as a whole.
pub fn propose(
    workflows: &[(String, String)],
    tree: &[String],
    focus: &[String],
    read: &dyn Fn(&str) -> Option<String>,
) -> Proposal {
    let mut out = Proposal::default();
    let ci = test_env::from_workflows_for(workflows, tree, focus);
    let dir = ci.as_ref().map(|c| c.dir.clone()).unwrap_or_default();
    let mut because = |what: String, from: &str| {
        out.reasons.push(Reason {
            what,
            from: from.to_string(),
        })
    };
    let job = ci.as_ref().and_then(|c| job_of(workflows, &c.source));
    let mut from_ci: Vec<Service> = Vec::new();
    if let (Some(ci), Some((path, job))) = (&ci, &job) {
        let steps: Vec<Value> = job
            .get("steps")
            .and_then(|x| x.as_sequence())
            .map(|x| own_steps(x, workflows, 0))
            .unwrap_or_default();
        let mut tested = false;
        for step in &steps {
            let uses = s(step.get("uses")).to_ascii_lowercase();
            for (action, lang, key) in [
                ("actions/setup-node", "node", "node-version"),
                ("actions/setup-python", "python", "python-version"),
                ("actions/setup-go", "go", "go-version"),
                ("actions/setup-java", "java", "java-version"),
                ("ruby/setup-ruby", "ruby", "ruby-version"),
                ("oven-sh/setup-bun", "bun", "bun-version"),
                ("denoland/setup-deno", "deno", "deno-version"),
            ] {
                if uses.starts_with(action) && !out.env.tools.contains_key(lang) {
                    if let Some(v) = version(&s(step.get("with").and_then(|w| w.get(key)))) {
                        because(format!("{lang} {v}"), path);
                        out.env.tools.insert(lang.to_string(), v);
                    }
                }
            }
            let run = s(step.get("run"));
            let Some(dir) = step_dir(step, job) else {
                continue;
            };
            if run.is_empty() {
                continue;
            }
            let tests = lines_of(&run)
                .iter()
                .any(|l| runs_checks(l) && !is_install(l));
            // A step that reads an expression means nothing outside CI.
            if run.contains("${{") {
                continue;
            }
            if tests {
                tested = true;
                let cmd = lines_of(&run).join("\n");
                out.env.checks.push(if dir.is_empty() {
                    cmd
                } else {
                    format!("cd '{dir}'\n{cmd}")
                });
            } else if !tested {
                let name = s(step.get("name"));
                let name = if name.is_empty() || name.contains("${{") {
                    short(&run)
                } else {
                    name.chars().take(80).collect()
                };
                because(name.clone(), path);
                out.env.steps.push(Step {
                    name,
                    run: lines_of(&run).join("\n"),
                    dir,
                    secrets: Vec::new(),
                });
            }
        }
        out.env.env = ci.env.iter().cloned().collect();
        out.env.env.retain(|k, v| {
            super::check_name(k).is_ok() && !crate::codegen_env::value_looks_secret(v)
        });
        let (can, cannot) = services(job.get("services"), job.get("container").is_some());
        for c in cannot {
            out.left_out.push(Reason {
                what: c,
                from: path.clone(),
            });
        }
        for sv in &can {
            because(service_words(sv), path);
        }
        from_ci = can;
        out.secrets_seen = secrets_in(job);
    }
    let files: Vec<(String, String)> = files_to_read(tree, &dir)
        .into_iter()
        .filter_map(|p| read(&p).map(|t| (p, t)))
        .collect();
    for (path, text) in &files {
        for (lang, v) in pinned(path, text) {
            if !out.env.tools.contains_key(lang) {
                because(format!("{lang} {v}"), path);
                out.env.tools.insert(lang.to_string(), v);
            }
        }
    }
    // The compose file says what a developer runs; CI's own list wins.
    if from_ci.is_empty() {
        let compose = files
            .iter()
            .find(|(p, _)| COMPOSE.contains(&p.rsplit('/').next().unwrap_or(p)));
        if let Some((path, text)) = compose {
            if let Ok(doc) = serde_yaml::from_str::<Value>(text) {
                let (can, cannot) = services(doc.get("services"), false);
                for sv in &can {
                    because(service_words(sv), path);
                }
                from_ci = can;
                for c in cannot {
                    out.left_out.push(Reason {
                        what: c,
                        from: path.clone(),
                    });
                }
            }
        }
    }
    out.env.services = from_ci;
    // A repository without an install in CI still needs its packages.
    if !out.env.steps.iter().any(|x| is_install(&x.run)) {
        for d in [dir.as_str(), ""] {
            let found = test_env::lock_install(tree, d)
                .filter(|l| !l.starts_with("(cd"))
                .map(|l| (l, join(d, "lock file")))
                .or_else(|| {
                    let p = join(d, "requirements.txt");
                    tree.contains(&p)
                        .then(|| ("python3 -m pip install -r requirements.txt".to_string(), p))
                });
            if let Some((run, from)) = found {
                because("Install packages".into(), &from);
                out.env.steps.insert(
                    0,
                    Step {
                        name: "Install packages".into(),
                        run,
                        dir: d.to_string(),
                        secrets: Vec::new(),
                    },
                );
                break;
            }
        }
    }
    // What a person couldn't save as it stands isn't proposed.
    out.env.steps.truncate(super::MAX_STEPS);
    out.env.checks.truncate(super::MAX_CHECKS);
    out.env.steps.retain(|x| {
        CloudEnv {
            steps: vec![x.clone()],
            ..Default::default()
        }
        .validate(&Default::default())
        .is_ok()
    });
    out
}

fn service_words(sv: &Service) -> String {
    let name = match sv.kind {
        ServiceKind::Mysql => "MySQL",
        ServiceKind::Postgres => "Postgres",
        ServiceKind::Redis => "Redis",
    };
    format!("{name} {}", sv.version).trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    const CI: &str = r#"
name: ci
on: [pull_request]
env:
  TZ: UTC
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:16-alpine
        env: { POSTGRES_USER: shop, POSTGRES_PASSWORD: shop, POSTGRES_DB: shop_test }
        ports: ["5433:5432"]
      cache: { image: "redis:7" }
      queue: { image: "rabbitmq:3-management" }
    env:
      DATABASE_URL: postgres://shop:shop@localhost:5433/shop_test
      PAY_KEY: ${{ secrets.PAY_KEY }}
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with: { node-version: "22.x" }
      - run: npm ci
      - name: Prepare the database
        run: npx prisma migrate deploy
      - run: echo ${{ github.sha }} > sha
      - name: Unit tests
        run: npm test
      - name: Upload
        run: ./upload.sh
"#;

    fn of(ci: &str, files: &[(&str, &str)]) -> Proposal {
        let wf = if ci.is_empty() {
            vec![]
        } else {
            vec![(".github/workflows/ci.yml".to_string(), ci.to_string())]
        };
        let tree: Vec<String> = files.iter().map(|f| f.0.to_string()).collect();
        propose(&wf, &tree, &[], &|p| {
            files.iter().find(|f| f.0 == p).map(|f| f.1.to_string())
        })
    }

    #[test]
    fn a_repository_with_ci_needs_nothing_written() {
        let p = of(CI, &[("package-lock.json", ""), ("package.json", "{}")]);
        assert_eq!(p.env.tools, BTreeMap::from([("node".into(), "22".into())]));
        let steps: Vec<(&str, &str)> = p
            .env
            .steps
            .iter()
            .map(|x| (x.name.as_str(), x.run.as_str()))
            .collect();
        assert_eq!(
            steps,
            [
                ("npm ci", "npm ci"),
                ("Prepare the database", "npx prisma migrate deploy")
            ]
        );
        assert_eq!(p.env.checks, ["npm test"]);
        let pg = &p.env.services[0];
        assert_eq!(
            (pg.kind, pg.version.as_str(), pg.database.as_str(), pg.port),
            (ServiceKind::Postgres, "16", "shop_test", 5433)
        );
        assert_eq!(p.env.services[1].kind, ServiceKind::Redis);
        assert_eq!(p.left_out[0].what, "queue (rabbitmq:3-management)");
        assert_eq!(p.secrets_seen, ["PAY_KEY"]);
        assert!(p.env.env.contains_key("DATABASE_URL") && !p.env.env.contains_key("PAY_KEY"));
        assert!(p.env.validate(&Default::default()).is_ok());
        assert!(p
            .reasons
            .iter()
            .any(|r| r.what == "Postgres 16" && r.from == ".github/workflows/ci.yml"));
    }

    #[test]
    fn without_ci_the_repositorys_own_files_say_it() {
        let p = of(
            "",
            &[
                (".tool-versions", "nodejs 20.11.0\npython 3.12\nterraform 1.9\n"),
                (".nvmrc", "lts/*"),
                ("pnpm-lock.yaml", ""),
                ("docker-compose.yml", "services:\n  web: { build: . }\n  db:\n    image: postgres:15\n    environment: [POSTGRES_PASSWORD=dev]\n    ports: ['5432:5432']\n  search: { image: 'opensearchproject/opensearch:2' }\n"),
            ],
        );
        assert_eq!(p.env.tools["node"], "20.11.0");
        assert_eq!(p.env.tools["python"], "3.12");
        assert_eq!(p.env.tools.len(), 2);
        assert_eq!(p.env.services.len(), 1);
        assert_eq!(
            (p.env.services[0].password.as_str(), p.env.services[0].port),
            ("dev", 0)
        );
        assert_eq!(p.left_out.len(), 1);
        assert_eq!(p.env.steps[0].run, "pnpm install --frozen-lockfile");
        assert_eq!(of("", &[("README.md", "")]), Proposal::default());
    }

    #[test]
    fn a_job_in_a_container_reaches_its_services_by_name() {
        let ci = CI.replace("    services:", "    container: node:22\n    services:");
        let p = of(&ci, &[]);
        assert_eq!(
            (p.env.services[0].host.as_str(), p.env.services[0].port),
            ("postgres", 0)
        );
        assert_eq!(p.env.services[1].host, "cache");
    }

    #[test]
    fn a_monorepos_steps_keep_their_folder() {
        let ci = "on: [pull_request]\njobs:\n  web:\n    defaults: { run: { working-directory: ./apps/web } }\n    steps:\n      - run: npm ci\n      - { run: make deps, working-directory: tools }\n      - run: npm test\n";
        let p = of(
            ci,
            &[
                ("apps/web/package-lock.json", ""),
                ("apps/web/.nvmrc", "v20"),
            ],
        );
        assert_eq!(p.env.steps[0].dir, "apps/web");
        assert_eq!(p.env.steps[1].dir, "tools");
        assert_eq!(p.env.checks, ["cd 'apps/web'\nnpm test"]);
        assert_eq!(p.env.tools["node"], "20");
    }

    #[test]
    fn versions_are_taken_only_when_they_are_one() {
        assert_eq!(version("v20.11.0").as_deref(), Some("20.11.0"));
        assert_eq!(version("3.12.x").as_deref(), Some("3.12"));
        for v in ["lts/*", ">=18", "${{ matrix.node }}", "latest", ""] {
            assert_eq!(version(v), None, "{v}");
        }
        assert_eq!(
            pinned("go.mod", "module x\n\ngo 1.23.4\n"),
            [("go", "1.23.4".to_string())]
        );
        assert_eq!(
            pinned("rust-toolchain.toml", "[toolchain]\nchannel = \"1.84\"\n"),
            [("rust", "1.84".to_string())]
        );
    }
}
