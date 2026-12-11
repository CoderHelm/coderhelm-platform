//! Whether a package's test script is a unit suite the sandbox can run, or a
//! browser suite only CI can.
//!
//! A fix edited a page helper in a repository's top-level `e2e/` package. The
//! sandbox took the package's `test` script for its unit suite and ran
//! Playwright, which has no deployed app and no reference screenshots there:
//! it could only fail, and a fix CI never saw was held on it. Every place
//! that picks a package's suite for the sandbox asks here.
//!
//! A suite is a browser suite by its script (it names Playwright, Cypress or
//! an end-to-end run), by its package's folder (`e2e/`), or by a dependency
//! on a browser runner when the script names no runner of its own. A package
//! that keeps unit tests beside its end-to-end ones still runs them: its own
//! unit script first, a browser part of a chained script left out, a flag
//! that only excludes the end-to-end folder never read as running it.

use serde_json::Value;

/// The scripts read for a package's unit suite, in order.
const UNIT_SCRIPTS: &[&str] = &["test:unit", "unit", "test"];

/// Words that say a command drives a browser or deployed services.
const BROWSER_WORDS: &[&str] = &["playwright", "cypress", "wdio", "testcafe", "e2e"];

/// Runners that need neither.
const UNIT_WORDS: &[&str] = &[
    "vitest", "jest", "mocha", "ava", "tap", "uvu", "jasmine", "karma", "turbo", "nx", "lerna",
];

/// Packages that are a browser runner.
const BROWSER_DEPS: &[&str] = &[
    "@playwright/test",
    "playwright",
    "cypress",
    "@wdio/cli",
    "webdriverio",
    "testcafe",
];

/// Packages that are a unit runner.
const UNIT_DEPS: &[&str] = &[
    "vitest", "jest", "mocha", "ava", "tap", "uvu", "jasmine", "karma",
];

/// Flags whose value is what a runner leaves out.
const EXCLUDES: &[&str] = &[
    "--exclude",
    "--ignore",
    "--ignore-pattern",
    "--testpathignorepatterns",
    "--modulepathignorepatterns",
    "--coveragepathignorepatterns",
];

/// What a package's test scripts are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Suite {
    /// A unit suite, run as this script of the manifest (its name, its body).
    Unit { name: String, body: String },
    /// The unit commands of a script that also runs a browser suite, each as
    /// the script writes it.
    Parts(Vec<String>),
    /// Only a browser suite: CI runs it.
    Browser,
    /// No test script.
    None,
}

impl Suite {
    /// The sandbox can run it.
    pub fn runs_here(&self) -> bool {
        matches!(self, Suite::Unit { .. } | Suite::Parts(_))
    }
}

/// Whether a package folder (from the repository root) holds an end-to-end
/// suite, by its name: `e2e`, `apps/web-e2e`, `tests/playwright`.
pub fn is_browser_dir(dir: &str) -> bool {
    crate::e2e_proof::is_e2e_path(dir)
        || dir.to_ascii_lowercase().split('/').any(|s| {
            s.ends_with("-e2e") || s.starts_with("e2e-") || s == "end-to-end" || s == "e2e_tests"
        })
}

/// Whether a file (its full path from the repository root) belongs to an
/// end-to-end suite: a spec, or a page helper or fixture beside one.
pub fn is_browser_file(path: &str) -> bool {
    let dir = path.rsplit_once('/').map_or("", |(d, _)| d);
    crate::e2e_proof::is_e2e_path(path) || is_browser_dir(dir)
}

fn words(cmd: &str) -> Vec<String> {
    cmd.split(|c: char| c.is_whitespace() || matches!(c, '/' | '"' | '\'' | '=' | '@'))
        .filter(|w| !w.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
}

/// `cmd` without what it only leaves out.
fn without_excludes(cmd: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    let mut skip = false;
    for t in cmd.split_whitespace() {
        if std::mem::take(&mut skip) {
            continue;
        }
        let low = t.to_ascii_lowercase();
        let flag = low.split('=').next().unwrap_or("");
        if EXCLUDES.contains(&flag) {
            skip = !low.contains('=');
            continue;
        }
        if t.trim_matches(|c| c == '"' || c == '\'').starts_with('!') {
            continue;
        }
        out.push(t);
    }
    out.join(" ")
}

/// Whether a command drives a browser or a deployed app.
pub fn runs_browser(cmd: &str) -> bool {
    let low = without_excludes(cmd).to_ascii_lowercase();
    BROWSER_WORDS.iter().any(|w| low.contains(w))
}

/// Whether a command names a unit runner, or a script that is one.
fn runs_unit(cmd: &str) -> bool {
    words(cmd).iter().any(|w| {
        UNIT_WORDS.contains(&w.as_str()) || w.contains("unit") || w == "--test" || w == "test"
    })
}

/// A command that hands the run to another script of the same manifest.
fn referenced<'a>(cmd: &str, scripts: &'a Value) -> Option<&'a str> {
    let t: Vec<&str> = cmd.split_whitespace().collect();
    let name = match t.as_slice() {
        ["npm" | "pnpm" | "yarn" | "bun", "run", n, ..] => n,
        ["pnpm" | "yarn", n, ..] if !n.starts_with('-') => n,
        _ => return None,
    };
    scripts.get(*name)?.as_str()
}

/// Whether a script's command is a browser suite, read through the scripts
/// it calls.
fn browser_command(cmd: &str, scripts: &Value, depth: u8) -> bool {
    runs_browser(cmd)
        || (depth > 0
            && referenced(cmd, scripts).is_some_and(|body| {
                let parts: Vec<&str> = body.split("&&").collect();
                parts.iter().any(|p| browser_command(p, scripts, depth - 1))
            }))
}

/// The suite the sandbox runs for the package in `dir` ("" for the root),
/// from its `package.json`.
pub fn suite_of(dir: &str, manifest: &str) -> Suite {
    let Ok(m) = serde_json::from_str::<Value>(manifest) else {
        return Suite::None;
    };
    let scripts = &m["scripts"];
    let depends = |names: &[&str]| {
        [
            "dependencies",
            "devDependencies",
            "peerDependencies",
            "optionalDependencies",
        ]
        .iter()
        .any(|k| names.iter().any(|n| m[*k].get(*n).is_some()))
    };
    let mut browser = false;
    for name in UNIT_SCRIPTS {
        let Some(body) = scripts.get(*name).and_then(Value::as_str) else {
            continue;
        };
        if body.trim().is_empty() || body.contains("no test specified") {
            continue;
        }
        // An end-to-end package's plain `test` is its end-to-end suite,
        // whatever runs it; a script named for unit tests is not.
        if *name == "test" && is_browser_dir(dir) {
            browser = true;
            continue;
        }
        let parts: Vec<&str> = body.split("&&").map(str::trim).collect();
        if parts.iter().any(|p| browser_command(p, scripts, 3)) {
            browser = true;
            // A part that runs both, or that isn't a plain chain, isn't split.
            let plain = !body.contains("||") && !body.contains(';') && !body.contains('|');
            let unit: Vec<String> = parts
                .iter()
                .filter(|p| !browser_command(p, scripts, 3))
                .map(|p| p.to_string())
                .collect();
            if plain && unit.iter().any(|p| runs_unit(p)) {
                return Suite::Parts(unit);
            }
            continue;
        }
        // Its script names no runner (`node run.mjs`): what the package
        // depends on says what it runs.
        let named = runs_unit(body)
            || referenced(body, scripts).is_some_and(runs_unit)
            || name.contains("unit");
        if !named && depends(BROWSER_DEPS) && !depends(UNIT_DEPS) {
            browser = true;
            continue;
        }
        return Suite::Unit {
            name: name.to_string(),
            body: body.to_string(),
        };
    }
    if browser {
        Suite::Browser
    } else {
        Suite::None
    }
}

/// One unit part of a chained script, as a command in the package's folder:
/// a script or a package manager's own command as it is, a binary through
/// the package manager `pm`.
pub fn part_command(pm: &str, part: &str) -> String {
    let mut env = Vec::new();
    let mut rest: Vec<&str> = Vec::new();
    for t in part.split_whitespace() {
        if rest.is_empty() && t.contains('=') && !t.starts_with('-') {
            env.push(t);
        } else {
            rest.push(t);
        }
    }
    let first = rest.first().copied().unwrap_or("");
    let mut cmd = rest.join(" ");
    if !matches!(
        first,
        "npm" | "pnpm" | "yarn" | "bun" | "npx" | "node" | "cd" | "echo"
    ) {
        cmd = match pm {
            "npm" => format!("npm exec -- {cmd}"),
            _ => format!("{pm} exec {cmd}"),
        };
    }
    if env.is_empty() {
        cmd
    } else {
        format!("{} {cmd}", env.join(" "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unit(dir: &str, manifest: &str) -> Option<String> {
        match suite_of(dir, manifest) {
            Suite::Unit { name, .. } => Some(name),
            _ => None,
        }
    }

    #[test]
    fn a_browser_suite_is_known_by_its_script_its_folder_or_its_dependency() {
        for (dir, manifest) in [
            ("qa", r#"{"scripts":{"test":"playwright test"}}"#),
            ("qa", r#"{"scripts":{"test":"cypress run"}}"#),
            (
                "qa",
                r#"{"scripts":{"test":"pnpm run browser","browser":"playwright test"}}"#,
            ),
            ("e2e", r#"{"scripts":{"test":"node run.mjs"}}"#),
            ("apps/shop-e2e", r#"{"scripts":{"test":"vitest run"}}"#),
            (
                "qa",
                r#"{"scripts":{"test":"node run.mjs"},"devDependencies":{"@playwright/test":"1"}}"#,
            ),
            ("qa", r#"{"scripts":{"test":"tsc && playwright test"}}"#),
        ] {
            assert_eq!(suite_of(dir, manifest), Suite::Browser, "{dir} {manifest}");
        }
    }

    #[test]
    fn a_package_with_unit_tests_beside_its_browser_ones_still_runs_them() {
        // A web app with a browser runner for its e2e folder.
        assert_eq!(
            unit(
                "apps/shop",
                r#"{"scripts":{"test":"vitest"},"devDependencies":{"@playwright/test":"1"}}"#
            )
            .as_deref(),
            Some("test")
        );
        // Leaving the end-to-end folder out is not running it.
        assert!(unit(
            "",
            r#"{"scripts":{"test":"vitest run --exclude 'e2e/**'"}}"#
        )
        .is_some());
        assert!(unit(
            "",
            r#"{"scripts":{"test":"jest --testPathIgnorePatterns=e2e"}}"#
        )
        .is_some());
        // Its own unit script, in an end-to-end package too.
        assert_eq!(
            unit(
                "e2e",
                r#"{"scripts":{"test":"playwright test","test:unit":"vitest run"}}"#
            )
            .as_deref(),
            Some("test:unit")
        );
        // The unit part of a chained script.
        let s = suite_of(
            "",
            r#"{"scripts":{"test":"NODE_ENV=test vitest run && playwright test"}}"#,
        );
        assert_eq!(s, Suite::Parts(vec!["NODE_ENV=test vitest run".into()]));
        assert!(s.runs_here());
        assert_eq!(
            part_command("pnpm", "NODE_ENV=test vitest run"),
            "NODE_ENV=test pnpm exec vitest run"
        );
        assert_eq!(part_command("npm", "jest"), "npm exec -- jest");
        // A script that names no runner, in a package with none: its own.
        assert!(unit("api", r#"{"scripts":{"test":"node --test"}}"#).is_some());
        assert!(unit("api", r#"{"scripts":{"test":"./run.sh"}}"#).is_some());
        assert_eq!(suite_of("api", "{}"), Suite::None);
    }

    #[test]
    fn a_page_helper_is_an_end_to_end_file_by_its_whole_path() {
        assert!(is_browser_file("e2e/pages/cart.ts"));
        assert!(is_browser_file("apps/shop/e2e/cart.spec.ts"));
        assert!(is_browser_file("apps/shop-e2e/src/cart.ts"));
        assert!(!is_browser_file("apps/shop/src/cart.ts"));
        assert!(!is_browser_file("pages/cart.ts"));
    }
}
