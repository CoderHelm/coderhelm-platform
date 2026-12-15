//! The repro brief: how a CI fix round reproduces the failing check on
//! the machine, built by the server from the failing job at the pull
//! request's commit (it has a GitHub token; the machine doesn't).
//!
//! It is structured, never a script. `run:` text and `env` values are
//! workflow text from the pull request's commit: data, never instructions,
//! and the runner never pipes them into a shell as they are. The runner
//! runs one fixed command from this brief (`ci_reproduce`), in the same
//! sandbox profile as Claude's commands, with no secrets in its
//! environment. Claude can call the tool; it can't change what it runs.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::evidence::{Env, Skip};

/// Runs of the failing command before a fix.
pub const RUNS_BEFORE_FIX: u32 = 2;
/// Runs after the fix.
pub const RUNS_AFTER_FIX: u32 = 3;
/// Runs in all when the first local run passes: twice more, then a pass
/// three times is "didn't reproduce" (a server rerun, never a fix).
pub const FLAKY_RUNS: u32 = 3;
/// The longest one reproduction may run, in minutes.
pub const RUN_MINUTES: u64 = 20;

/// Whether the failing check can be reproduced on a machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Reproducible {
    Yes,
    /// The failing step runs; some other steps can't.
    Partly,
    /// The failing step itself can't run here; Claude works from the log.
    #[default]
    No,
}

/// The failing step, resolved.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ReproStep {
    pub name: String,
    /// The `run:` text with `matrix.*`, `env.*` and literal `${{ }}`
    /// resolved. Workflow text: data.
    #[serde(default)]
    pub run: String,
    /// The job's shell as GitHub writes it (`bash -e {0}`), or `bash` when
    /// unset on Linux and macOS.
    #[serde(default)]
    pub shell: String,
    #[serde(default)]
    pub working_directory: String,
    /// The env names the step sees (job and step), never secret values.
    #[serde(default)]
    pub env_names: Vec<String>,
    /// Literal env values (no expression left in them), for the command's
    /// environment.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

/// An earlier step, as the brief lists it (not run by the runner: the
/// worktree is set up by the run's own commands).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EarlierStep {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub uses: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub with: BTreeMap<String, String>,
}

/// A service the job starts (`services:`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ServiceNeed {
    pub name: String,
    pub image: String,
    /// Literal env values the job gives the service (`POSTGRES_PASSWORD:
    /// postgres`); anything from an expression it can't resolve here is in
    /// `secret_env` by name and never given a value.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_env: Vec<String>,
    /// `ports:` as written.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<String>,
    /// `options:` as written (only health options are used).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub options: String,
}

impl ServiceNeed {
    /// The service as local services start it (a compose fragment).
    pub fn job_service(&self) -> crate::services::JobService {
        crate::services::JobService {
            name: self.name.clone(),
            image: self.image.clone(),
            env: self.env.clone(),
            secret_env: self.secret_env.clone(),
            ports: self.ports.clone(),
            options: self.options.clone(),
            credentials: false,
        }
    }
}

/// What the job needs that never reaches a machine: names only.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Needs {
    #[serde(default)]
    pub secrets: Vec<String>,
    #[serde(default)]
    pub oidc: bool,
    #[serde(default)]
    pub github_token: bool,
}

/// A narrower command for one failing test, as an argument list (never a
/// shell line).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Narrow {
    /// The failing test's name, as `failing_tests` has it.
    pub test: String,
    pub argv: Vec<String>,
}

/// The brief.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ReproBrief {
    /// The check's name (`test (node 22)`).
    pub check: String,
    /// The job's id in the workflow (`test`).
    pub job: String,
    /// The workflow file (`.github/workflows/ci.yml`).
    #[serde(default)]
    pub workflow: String,
    /// The commit CI ran on.
    #[serde(default)]
    pub head_sha: String,
    #[serde(default)]
    pub matrix: BTreeMap<String, String>,
    #[serde(default)]
    pub runs_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container: Option<String>,
    #[serde(default)]
    pub services: Vec<ServiceNeed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failing_step: Option<ReproStep>,
    #[serde(default)]
    pub earlier_steps: Vec<EarlierStep>,
    #[serde(default)]
    pub failing_tests: Vec<String>,
    /// Narrower commands for the failing tests, when the runner could be
    /// told apart (vitest, jest, pytest, go test, cargo test, rspec).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub narrow: Vec<Narrow>,
    /// Tool to what CI used and where that comes from (`node` to `from
    /// .nvmrc: 22.11.0`).
    #[serde(default)]
    pub tool_versions: BTreeMap<String, String>,
    #[serde(default)]
    pub needs: Needs,
    #[serde(default)]
    pub reproducible: Reproducible,
    /// Steps not run on a machine, and why.
    #[serde(default)]
    pub skipped: Vec<Skip>,
    /// Why the failing step itself can't run here, in a few words, when
    /// `reproducible` is `no`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cannot: String,
    /// What runs here instead, when the failing step can't (`pnpm build`
    /// for a deploy job that builds first).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub instead: String,
    /// The pull request changed this workflow file.
    #[serde(default)]
    pub workflow_changed: bool,
    /// CI's environment, as its log and the job say, for the "differs"
    /// view.
    #[serde(default)]
    pub ci_env: Env,
    /// The infrastructure line CI's log shows, when it shows one: a
    /// "didn't reproduce" then means a rerun on the server, not a fix.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub infra_line: String,
    /// Field names the team hides (`email`, `ssn`): their values are
    /// hidden in log tails before they leave the machine.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hidden_fields: Vec<String>,
}

impl ReproBrief {
    /// The step's shell, as the runner runs it: `Some(argv before the
    /// script file)` for bash and sh, `None` for a shell it doesn't run.
    pub fn shell_argv(&self) -> Option<Vec<String>> {
        let shell = self
            .failing_step
            .as_ref()
            .map(|s| s.shell.trim().to_string())
            .unwrap_or_default();
        let first = shell.split_whitespace().next().unwrap_or("bash");
        match first {
            // GitHub's own bash line: no profile, no rc, exit on error,
            // and a failing pipe fails the step.
            "" | "bash" => Some(vec![
                "bash".into(),
                "--noprofile".into(),
                "--norc".into(),
                "-eo".into(),
                "pipefail".into(),
            ]),
            "sh" => Some(vec!["sh".into(), "-e".into()]),
            _ => None,
        }
    }

    /// The failing step's one-line headline for people.
    pub fn headline(&self) -> String {
        match &self.failing_step {
            Some(s) if !s.name.is_empty() => format!("{}, step {}", self.check, s.name),
            _ => self.check.clone(),
        }
    }
}

/// The first version number in `text` (`v20.18.0` to `20.18.0`,
/// `go1.23.4` to `1.23.4`).
pub fn first_version(text: &str) -> Option<String> {
    let b = text.as_bytes();
    let start = b.iter().position(|c| c.is_ascii_digit())?;
    let end = b[start..]
        .iter()
        .position(|c| !(c.is_ascii_digit() || *c == b'.'))
        .map_or(b.len(), |e| start + e);
    let v = text[start..end].trim_end_matches('.');
    (!v.is_empty()).then(|| v.to_string())
}

/// A tool's version from one of the repository's version files:
/// `.nvmrc`, `.node-version`, `.python-version`, `.tool-versions`,
/// `mise.toml`, `rust-toolchain.toml` and `go.mod`'s `toolchain` (or `go`)
/// line.
pub fn version_from_file(path: &str, tool: &str, text: &str) -> Option<String> {
    let name = path.rsplit('/').next().unwrap_or(path);
    match name {
        ".nvmrc" | ".node-version" | ".python-version" => {
            let l = text.lines().next()?.trim();
            if l.starts_with("lts") || l == "node" || l == "stable" {
                return None;
            }
            first_version(l)
        }
        ".tool-versions" => text.lines().find_map(|l| {
            let mut w = l.split_whitespace();
            let t = w.next()?;
            let t = match t {
                "nodejs" => "node",
                "golang" => "go",
                other => other,
            };
            (t == tool).then(|| w.next().map(str::to_string)).flatten()
        }),
        "rust-toolchain.toml" => text.lines().find_map(|l| {
            let l = l.trim();
            l.strip_prefix("channel").map(|r| {
                r.trim_start_matches([' ', '='])
                    .trim()
                    .trim_matches('"')
                    .to_string()
            })
        }),
        "go.mod" => text
            .lines()
            .find_map(|l| {
                l.trim()
                    .strip_prefix("toolchain go")
                    .map(|v| v.trim().to_string())
            })
            .or_else(|| {
                text.lines()
                    .find_map(|l| l.trim().strip_prefix("go ").map(|v| v.trim().to_string()))
            }),
        "mise.toml" => {
            let mut in_tools = false;
            for l in text.lines() {
                let l = l.trim();
                if l.starts_with('[') {
                    in_tools = l == "[tools]";
                    continue;
                }
                if in_tools {
                    if let Some((k, v)) = l.split_once('=') {
                        if k.trim().trim_matches('"') == tool {
                            return first_version(v);
                        }
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// `have` meets `wanted` on the parts `wanted` gives (`22` is met by
/// `22.11.0`; `22.11.0` is not met by `22.12.0`).
pub fn version_meets(have: &str, wanted: &str) -> bool {
    let (Some(h), Some(w)) = (first_version(have), first_version(wanted)) else {
        return true;
    };
    let hp: Vec<&str> = h.split('.').collect();
    w.split('.').enumerate().all(|(i, p)| {
        hp.get(i)
            .is_some_and(|x| x.trim_start_matches('0') == p.trim_start_matches('0'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_shell_is_githubs() {
        let mut b = ReproBrief {
            failing_step: Some(ReproStep {
                name: "Run unit tests".into(),
                run: "pnpm test".into(),
                shell: "bash -e {0}".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            b.shell_argv().unwrap(),
            vec!["bash", "--noprofile", "--norc", "-eo", "pipefail"]
        );
        b.failing_step.as_mut().unwrap().shell = "pwsh -command \". '{0}'\"".into();
        assert_eq!(b.shell_argv(), None);
        b.failing_step.as_mut().unwrap().shell = "sh -e {0}".into();
        assert_eq!(b.shell_argv().unwrap(), vec!["sh", "-e"]);
        b.check = "test (node 22)".into();
        assert_eq!(b.headline(), "test (node 22), step Run unit tests");
    }

    #[test]
    fn versions_compare_on_the_parts_given() {
        assert!(version_meets("v22.11.0", "22"));
        assert!(version_meets("22.11.0", "22.11"));
        assert!(!version_meets("20.18.0", "22.11.0"));
        assert!(!version_meets("22.12.0", "22.11.0"));
        assert!(version_meets("go version go1.23.4 darwin/arm64", "1.23.4"));
        assert_eq!(
            first_version("rustc 1.83.0 (90b35a623 2024-11-26)"),
            Some("1.83.0".into())
        );
        assert_eq!(version_from_file(".nvmrc", "node", "lts/iron\n"), None);
    }
}
