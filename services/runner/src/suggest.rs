//! What runs may do in each repository, listed on Your machine: the
//! repository's own scripts (`package.json` scripts, `Makefile` targets),
//! which runs have by default and the person may remove, and suggestions
//! to confirm from the person's own Claude allow rules (`~/.claude/settings.json` and
//! the repository's `.claude/settings.json`). Only `Bash(...)` allow
//! rules are read, never denials, modes, hooks or extra directories, and
//! every suggestion passes the hard denials (`profile::hard_denied`).
//! A suggestion is used only once the person confirms it, when it becomes
//! an allowed command like any other; one runs already have
//! (`profile::COMMON_DEV`) isn't suggested.

use std::path::Path;

use runner_api::asks::Suggestion;
use serde_json::Value;

use crate::profile;

/// The most suggestions per repository.
pub const PER_REPO: usize = 30;

/// A shape when it may be listed: one plain command the hard denials pass
/// and, for a suggestion to confirm, the common list doesn't already cover
/// (`covered_ok` keeps the repository's own scripts, which runs have by
/// default and the person may remove).
fn shape(cmd: &str, covered_ok: bool) -> Option<String> {
    let c = cmd.split_whitespace().collect::<Vec<_>>().join(" ");
    let c = c
        .trim_end_matches(":*")
        .trim_end_matches(" *")
        .trim()
        .to_string();
    if c.is_empty() || profile::hard_denied(&c).is_some() {
        return None;
    }
    let covered = profile::COMMON_DEV
        .iter()
        .any(|d| c == *d || c.starts_with(&format!("{d} ")));
    if covered && !covered_ok {
        return None;
    }
    Some(format!("{c} *"))
}

/// The package manager a repository uses, by its lockfile.
fn runner_of(clone: &Path) -> &'static str {
    if clone.join("pnpm-lock.yaml").is_file() {
        "pnpm"
    } else if clone.join("yarn.lock").is_file() {
        "yarn"
    } else if clone.join("bun.lockb").is_file() || clone.join("bun.lock").is_file() {
        "bun"
    } else {
        "npm"
    }
}

/// `package.json` scripts, as `<manager> run <name>`.
fn package_scripts(clone: &Path) -> Vec<(String, &'static str)> {
    let Ok(text) = std::fs::read_to_string(clone.join("package.json")) else {
        return Vec::new();
    };
    let v: Value = serde_json::from_str(&text).unwrap_or_default();
    let pm = runner_of(clone);
    v["scripts"]
        .as_object()
        .map(|o| {
            o.keys()
                .filter(|k| {
                    k.chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, ':' | '-' | '_' | '.'))
                })
                .map(|k| (format!("{pm} run {k}"), "package.json"))
                .collect()
        })
        .unwrap_or_default()
}

/// `Makefile` targets, as `make <target>`.
fn make_targets(clone: &Path) -> Vec<(String, &'static str)> {
    let Ok(text) = std::fs::read_to_string(clone.join("Makefile")) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|l| {
            let (name, rest) = l.split_once(':')?;
            if rest.starts_with('=') || l.starts_with(['\t', ' ', '.', '#']) {
                return None;
            }
            let name = name.trim();
            (!name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_')))
            .then(|| (format!("make {name}"), "Makefile"))
        })
        .collect()
}

/// The `Bash(...)` allow rules of one Claude settings file.
pub fn claude_allow_rules(text: &str) -> Vec<String> {
    let v: Value = serde_json::from_str(text).unwrap_or_default();
    v["permissions"]["allow"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .filter_map(|r| r.strip_prefix("Bash(")?.strip_suffix(')'))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// The suggestions for one repository from its clone and the person's own
/// Claude settings.
pub fn for_repo(repo: &str, clone: &Path, user_home: &Path) -> Vec<Suggestion> {
    let mut found: Vec<(String, String, bool)> = Vec::new();
    for (c, from) in package_scripts(clone)
        .into_iter()
        .chain(make_targets(clone))
    {
        found.push((c, from.into(), true));
    }
    for (file, from) in [
        (
            clone.join(".claude").join("settings.json"),
            "the repository's Claude settings",
        ),
        (
            user_home.join(".claude").join("settings.json"),
            "your Claude settings",
        ),
    ] {
        if let Ok(text) = std::fs::read_to_string(&file) {
            for r in claude_allow_rules(&text) {
                found.push((r, from.into(), false));
            }
        }
    }
    let mut out: Vec<Suggestion> = Vec::new();
    for (c, from, default) in found {
        let Some(shape) = shape(&c, default) else {
            continue;
        };
        if out.iter().any(|s| s.shape == shape) {
            continue;
        }
        out.push(Suggestion {
            repo: repo.to_string(),
            shape,
            from,
            default,
        });
        if out.len() >= PER_REPO {
            break;
        }
    }
    out
}

/// Every picked repository's suggestions, from the runner's clones.
pub fn all(repos: &[String]) -> Vec<Suggestion> {
    let home = crate::home::user_home();
    repos
        .iter()
        .flat_map(|r| for_repo(r, &crate::home::clone_dir(r), &home))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scripts_targets_and_allow_rules_pass_the_hard_denials() {
        let dir = std::env::temp_dir().join(format!("ch-suggest-{}", std::process::id()));
        let home = dir.join("home");
        let clone = dir.join("clone");
        std::fs::create_dir_all(home.join(".claude")).unwrap();
        std::fs::create_dir_all(clone.join(".claude")).unwrap();
        std::fs::write(clone.join("pnpm-lock.yaml"), "").unwrap();
        std::fs::write(
            clone.join("package.json"),
            r#"{"scripts":{"test:e2e":"playwright test","build":"next build","evil;x":"rm -rf /"}}"#,
        )
        .unwrap();
        std::fs::write(
            clone.join("Makefile"),
            "VERSION := 1\n.PHONY: test\ntest-integration: build\n\tgo test ./...\nlint:\n",
        )
        .unwrap();
        std::fs::write(
            clone.join(".claude/settings.json"),
            r#"{"permissions":{"allow":["Bash(./scripts/seed.sh)","Bash(just check:*)"],"deny":["Read(./x)"],"defaultMode":"bypassPermissions"}}"#,
        )
        .unwrap();
        std::fs::write(
            home.join(".claude/settings.json"),
            r#"{"permissions":{"allow":["Bash(curl:*)","Bash(docker compose up:*)","Read(~/**)","Bash(terraform plan)"]},"hooks":{"PreToolUse":[]}}"#,
        )
        .unwrap();
        let s = for_repo("larkspur/checkout", &clone, &home);
        let shapes: Vec<&str> = s.iter().map(|x| x.shape.as_str()).collect();
        // The repository's own scripts and targets are listed as allowed
        // by default (removable); from Claude settings only what runs
        // don't already have is suggested. Paths, curl and docker never
        // are, nor anything but allow rules.
        assert_eq!(
            shapes,
            vec![
                "pnpm run build *",
                "pnpm run test:e2e *",
                "make test-integration *",
                "make lint *",
                "just check *",
                "terraform plan *",
            ]
        );
        assert!(s[..4].iter().all(|x| x.default));
        assert_eq!(s[0].from, "package.json");
        assert_eq!(s[2].from, "Makefile");
        assert!(!s[4].default && !s[5].default);
        assert_eq!(s[4].from, "the repository's Claude settings");
        assert_eq!(s[5].from, "your Claude settings");
        assert_eq!(
            package_scripts(&clone).len(),
            2,
            "a name with shell syntax is skipped"
        );
        assert_eq!(make_targets(&clone).len(), 2);
        // A repository on a package manager outside the common list.
        std::fs::remove_file(clone.join("pnpm-lock.yaml")).unwrap();
        assert_eq!(runner_of(&clone), "npm");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
