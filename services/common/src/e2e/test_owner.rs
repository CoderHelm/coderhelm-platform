//! Which test runner runs a test file, read from the runners' own configs.
//!
//! The review's verification used to call a file an end-to-end spec by where
//! it sat: anything in a package whose dependencies name Playwright, or under
//! the folder that holds the Playwright config. A package of end-to-end
//! tests often keeps fast unit tests beside its specs (`e2e/unit/*.test.ts`
//! run by Vitest or Node, `e2e/tests/**/*.spec.ts` run by Playwright), and
//! those unit tests were never run: "it runs against a preview".
//!
//! Now the runner that picks the file up decides. Each runner config at or
//! above the file (`playwright.config.*`, `cypress.config.*`,
//! `vitest.config.*`, a `vite.config.*` with a `test` block, `jest.config.*`,
//! a manifest's `jest` key) claims the file when its folder and patterns
//! (`testDir`, `testMatch`, `testIgnore`, `specPattern`, `include`,
//! `exclude`, `roots`) cover it, the runner's defaults standing in for what
//! the config leaves out. A claim from a pattern the config names beats one
//! from a default. A file only Playwright or Cypress picks up runs against a
//! preview; a file a unit runner picks up, or that no end-to-end config
//! picks up, runs in the sandbox.

use super::test_package::{package_dir, Runner};

/// What runs a test file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    /// An end-to-end runner (Playwright, Cypress, WebdriverIO): it runs
    /// against a preview.
    EndToEnd(Runner),
    /// A unit runner (Vitest, Jest, or Node's own `--test` when `None`), or
    /// no end-to-end config picks it up: it runs in the sandbox.
    Unit(Option<Runner>),
}

const CODE: &[&str] = &["ts", "js", "mjs", "cjs", "mts", "cts"];

/// The runner a config file's name says, if it is one.
fn config_runner(name: &str) -> Option<Runner> {
    if name == "cypress.json" {
        return Some(Runner::Cypress);
    }
    let (stem, ext) = name.rsplit_once('.')?;
    if !CODE.contains(&ext) {
        return None;
    }
    match stem {
        "playwright.config" => Some(Runner::Playwright),
        "cypress.config" => Some(Runner::Cypress),
        "vitest.config" | "vite.config" => Some(Runner::Vitest),
        "jest.config" => Some(Runner::Jest),
        "wdio.conf" => Some(Runner::Wdio),
        _ => None,
    }
}

fn parent(path: &str) -> &str {
    path.rsplit_once('/').map(|(d, _)| d).unwrap_or("")
}

/// The runner configs at or above `file`, nearest folder first: what the
/// planner reads to tell who runs it.
pub fn configs_for(tree: &[String], file: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut dir = parent(file).to_string();
    loop {
        for p in tree {
            if parent(p) == dir
                && !p.contains("node_modules/")
                && config_runner(p.rsplit('/').next().unwrap_or(p)).is_some()
            {
                out.push(p.clone());
            }
        }
        if dir.is_empty() {
            return out;
        }
        dir = parent(&dir).to_string();
    }
}

/// The index just past the `close` that matches the `open` at the start of
/// `src`, skipping brackets inside quoted strings (a glob's `[jt]` class)
/// and nested pairs. `None` when it never closes.
fn closing(src: &str, open: char, close: char) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (i, c) in src.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '\'' | '"' | '`' => quote = Some(c),
            c if c == open => depth += 1,
            c if c == close => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(i + c.len_utf8());
                }
            }
            _ => {}
        }
    }
    None
}

/// The string literals of `key`'s value in a config's source: one string,
/// or each string of an array. A `path.join(__dirname, 'tests')` gives its
/// last literal. `None` when the config doesn't name the key.
fn literals(src: &str, key: &str) -> Option<Vec<String>> {
    let bytes = src.as_bytes();
    let mut from = 0;
    while let Some(at) = src[from..].find(key) {
        let start = from + at;
        from = start + key.len();
        let before_ok = start == 0 || {
            let c = bytes[start - 1] as char;
            !(c.is_ascii_alphanumeric() || c == '_' || c == '.')
        };
        let rest = src[from..].trim_start();
        let rest = rest
            .strip_prefix('"')
            .or_else(|| rest.strip_prefix('\''))
            .map(|r| r.trim_start())
            .unwrap_or(rest);
        if !before_ok || !rest.starts_with(':') {
            continue;
        }
        let value = rest[1..].trim_start();
        // The value up to the end of its array, call or line.
        let end = if value.starts_with('[') {
            closing(value, '[', ']')
        } else if let Some(open) = value.find('(').filter(|o| {
            value[..*o]
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_')
        }) {
            closing(&value[open..], '(', ')').map(|i| open + i)
        } else {
            value.find([',', '\n', '}'])
        }
        .unwrap_or(value.len());
        let value = &value[..end];
        let mut out = Vec::new();
        let mut chars = value.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            if matches!(c, '\'' | '"' | '`') {
                if let Some(j) = value[i + 1..].find(c) {
                    out.push(value[i + 1..i + 1 + j].to_string());
                    while chars.peek().is_some_and(|(k, _)| *k <= i + 1 + j) {
                        chars.next();
                    }
                }
            }
        }
        // A regular expression literal.
        if let Some(re) = value.strip_prefix('/') {
            if let Some(j) = re.rfind('/') {
                out.push(format!("re:{}", &re[..j]));
            }
        }
        if !value.starts_with('[') && value.contains('(') {
            // A call: only its last literal is the folder.
            out = out.split_off(out.len().saturating_sub(1));
        }
        return Some(out);
    }
    None
}

/// Folder `path` relative to the config's folder `base`, with `./` and
/// trailing slashes gone (`""` is the config's own folder).
fn under(base: &str, path: &str) -> String {
    let p = path.trim().trim_start_matches("./").trim_end_matches('/');
    let p = if p == "." { "" } else { p };
    match (base.is_empty(), p.is_empty()) {
        (true, _) => p.to_string(),
        (false, true) => base.to_string(),
        (false, false) => format!("{base}/{p}"),
    }
}

/// `rel` with `dir/` taken off; `None` when it isn't under `dir`.
fn strip<'a>(dir: &str, rel: &'a str) -> Option<&'a str> {
    if dir.is_empty() {
        Some(rel)
    } else {
        rel.strip_prefix(&format!("{dir}/"))
    }
}

/// The alternatives of the first `{a,b}`, `?(a|b)`, `@(a|b)` or `+(a|b)`
/// group in `glob`, expanded; the glob itself when it has none.
fn expand(glob: &str) -> Vec<String> {
    let b = glob.as_bytes();
    for (i, c) in glob.char_indices() {
        let (open, close, sep, empty) = match c {
            '{' => ('{', '}', ',', false),
            '(' if i > 0 && matches!(b[i - 1], b'?' | b'@' | b'+' | b'!') => {
                ('(', ')', '|', b[i - 1] == b'?')
            }
            _ => continue,
        };
        let mut depth = 0;
        let mut end = None;
        for (j, d) in glob[i..].char_indices() {
            if d == '{' || d == '(' {
                depth += 1;
            } else if d == '}' || d == ')' {
                depth -= 1;
                if depth == 0 && d == close {
                    end = Some(i + j);
                    break;
                }
            }
        }
        let Some(end) = end else { continue };
        let pre_end = if open == '(' { i - 1 } else { i };
        let (pre, inner, post) = (&glob[..pre_end], &glob[i + 1..end], &glob[end + 1..]);
        let mut parts: Vec<&str> = inner.split(sep).collect();
        if empty {
            parts.push("");
        }
        return parts
            .into_iter()
            .flat_map(|p| expand(&format!("{pre}{p}{post}")))
            .collect();
    }
    vec![glob.to_string()]
}

/// One path segment against one glob segment (`*`, `?`, `[...]`).
fn seg_match(g: &[u8], s: &[u8]) -> bool {
    match (g.first(), s.first()) {
        (None, None) => true,
        (Some(b'*'), _) => seg_match(&g[1..], s) || (!s.is_empty() && seg_match(g, &s[1..])),
        (Some(b'?'), Some(_)) => seg_match(&g[1..], &s[1..]),
        (Some(b'['), Some(c)) => match g.iter().position(|x| *x == b']') {
            Some(close) => {
                let set = &g[1..close];
                let hit = set
                    .windows(3)
                    .any(|w| w[1] == b'-' && w[0] <= *c && *c <= w[2])
                    || set.contains(c);
                hit && seg_match(&g[close + 1..], &s[1..])
            }
            None => g[0] == *c && seg_match(&g[1..], &s[1..]),
        },
        (Some(a), Some(c)) => a == c && seg_match(&g[1..], &s[1..]),
        _ => false,
    }
}

fn segs_match(g: &[&str], p: &[&str]) -> bool {
    match g.first() {
        None => p.is_empty(),
        Some(&"**") => (0..=p.len()).any(|k| segs_match(&g[1..], &p[k..])),
        Some(first) => {
            !p.is_empty()
                && seg_match(first.as_bytes(), p[0].as_bytes())
                && segs_match(&g[1..], &p[1..])
        }
    }
}

/// Whether `path` (relative to the config's folder) matches a runner's
/// glob or `re:` regular expression. A glob without a slash matches the
/// file's name anywhere, as Playwright reads one.
pub fn glob_match(glob: &str, path: &str) -> bool {
    if let Some(re) = glob.strip_prefix("re:") {
        return regex::Regex::new(re).is_ok_and(|r| r.is_match(path));
    }
    let glob = glob.trim().trim_start_matches("./");
    let parts: Vec<&str> = path.split('/').collect();
    expand(glob).iter().any(|g| {
        let gs: Vec<&str> = g.split('/').filter(|s| !s.is_empty()).collect();
        if gs.len() == 1 && !g.contains('/') {
            return segs_match(&["**", gs[0]], &parts);
        }
        segs_match(&gs, &parts)
    })
}

fn any_match(globs: &[String], path: &str) -> bool {
    globs.iter().any(|g| glob_match(g, path))
}

/// A unit runner's default test file: `*.test.*` or `*.spec.*` code.
fn default_unit(path: &str) -> bool {
    glob_match("**/*.{test,spec}.?(c|m)[jt]s?(x)", path)
}

/// One config's claim on the file: its runner, and whether a pattern the
/// config names covers it (rather than a default).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Claim {
    runner: Runner,
    named: bool,
}

/// What a config says of `file` (from the repository root).
fn claim(config: &str, src: &str, file: &str) -> Option<Claim> {
    let name = config.rsplit('/').next().unwrap_or(config);
    let runner = config_runner(name)?;
    let base = parent(config);
    let rel = strip(base, file)?;
    match runner {
        Runner::Playwright | Runner::Wdio => {
            let dir_lit = literals(src, "testDir").and_then(|v| v.last().cloned());
            let test_dir = under("", dir_lit.as_deref().unwrap_or(""));
            let in_dir = strip(&test_dir, rel)?;
            let matched = literals(src, "testMatch");
            if literals(src, "testIgnore").is_some_and(|i| any_match(&i, in_dir)) {
                return None;
            }
            let hit = match &matched {
                Some(m) if !m.is_empty() => any_match(m, in_dir),
                _ => glob_match("**/*.@(spec|test).?(c|m)[jt]s?(x)", in_dir),
            };
            hit.then_some(Claim {
                runner,
                named: dir_lit.is_some() || matched.is_some_and(|m| !m.is_empty()),
            })
        }
        Runner::Cypress => {
            if name == "cypress.json" {
                let v: serde_json::Value = serde_json::from_str(src).ok()?;
                let dir = v["integrationFolder"]
                    .as_str()
                    .unwrap_or("cypress/integration");
                return strip(&under("", dir), rel).map(|_| Claim {
                    runner,
                    named: v["integrationFolder"].is_string(),
                });
            }
            let named = literals(src, "specPattern").filter(|v| !v.is_empty());
            let hit = match &named {
                Some(p) => any_match(p, rel),
                None => glob_match("cypress/e2e/**/*.cy.{js,jsx,ts,tsx}", rel),
            };
            hit.then_some(Claim {
                runner,
                named: named.is_some(),
            })
        }
        Runner::Vitest => {
            // Only the `test` block is Vitest's: a Vite config's other
            // `include` lists (dependency optimizing) aren't tests.
            // A Vitest config with no `test` block runs the defaults.
            let block = match src.find("test:").or_else(|| src.find("test :")) {
                Some(at) => &src[at..],
                None if name.starts_with("vitest.") => "",
                None => return None,
            };
            if literals(block, "exclude").is_some_and(|e| any_match(&e, rel))
                || rel.split('/').any(|s| s == "node_modules")
            {
                return None;
            }
            let named = literals(block, "include").filter(|v| !v.is_empty());
            let hit = match &named {
                Some(p) => any_match(p, rel),
                None => default_unit(rel),
            };
            hit.then_some(Claim {
                runner,
                named: named.is_some(),
            })
        }
        Runner::Jest => jest_claim(
            literals(src, "testMatch").filter(|v| !v.is_empty()),
            literals(src, "testRegex").map(|v| v.into_iter().map(|r| format!("re:{r}")).collect()),
            literals(src, "roots"),
            rel,
        ),
    }
}

fn jest_claim(
    test_match: Option<Vec<String>>,
    test_regex: Option<Vec<String>>,
    roots: Option<Vec<String>>,
    rel: &str,
) -> Option<Claim> {
    if let Some(roots) = roots.filter(|r| !r.is_empty()) {
        let inside = roots.iter().any(|r| {
            let r = r.trim_start_matches("<rootDir>").trim_start_matches('/');
            strip(&under("", r), rel).is_some()
        });
        if !inside {
            return None;
        }
    }
    let named = test_match.is_some() || test_regex.is_some();
    let hit = match (&test_match, &test_regex) {
        (Some(m), _) => any_match(m, rel),
        (None, Some(r)) => any_match(r, rel),
        (None, None) => {
            glob_match("**/__tests__/**/*.[jt]s?(x)", rel)
                || glob_match("**/?(*.)+(spec|test).[jt]s?(x)", rel)
        }
    };
    hit.then_some(Claim {
        runner: Runner::Jest,
        named,
    })
}

fn is_e2e(r: Runner) -> bool {
    matches!(r, Runner::Playwright | Runner::Cypress | Runner::Wdio)
}

/// The unit runner a package's scripts call, if any (`None` inside
/// `Some`: Node's own `--test`).
fn script_runner(manifest: &str) -> Option<Option<Runner>> {
    let v: serde_json::Value = serde_json::from_str(manifest).ok()?;
    let scripts = v["scripts"].as_object()?;
    let bodies: Vec<String> = scripts
        .values()
        .filter_map(|b| b.as_str().map(str::to_ascii_lowercase))
        .collect();
    let calls = |w: &str| {
        bodies.iter().any(|b| {
            b.split_whitespace()
                .any(|x| x.rsplit('/').next() == Some(w))
        })
    };
    if calls("vitest") {
        Some(Some(Runner::Vitest))
    } else if calls("jest") {
        Some(Some(Runner::Jest))
    } else if bodies.iter().any(|b| b.contains("--test")) {
        Some(None)
    } else {
        None
    }
}

/// Who runs `file`, from the runner configs at or above it (`read` gives
/// their text) and its package's scripts. `None` when nothing read says:
/// the caller keeps its own reading then.
pub fn owner(tree: &[String], file: &str, read: &dyn Fn(&str) -> Option<String>) -> Option<Owner> {
    let mut claims: Vec<Claim> = Vec::new();
    let mut e2e_read = false;
    let mut unread = false;
    for c in configs_for(tree, file) {
        let Some(src) = read(&c) else {
            unread = true;
            continue;
        };
        let name = c.rsplit('/').next().unwrap_or(&c);
        if config_runner(name).is_some_and(is_e2e) {
            e2e_read = true;
        }
        claims.extend(claim(&c, &src, file));
    }
    let dir = package_dir(tree, file);
    let manifest = dir.as_deref().and_then(|d| {
        read(&if d.is_empty() {
            "package.json".to_string()
        } else {
            format!("{d}/package.json")
        })
    });
    // A manifest's own `jest` block.
    if let Some(v) = manifest
        .as_deref()
        .and_then(|m| serde_json::from_str::<serde_json::Value>(m).ok())
        .filter(|v| v["jest"].is_object())
    {
        let d = dir.as_deref().unwrap_or("");
        if let Some(rel) = strip(d, file) {
            let list = |k: &str| {
                v["jest"][k].as_array().map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(str::to_string))
                        .collect::<Vec<_>>()
                })
            };
            let regex = match &v["jest"]["testRegex"] {
                serde_json::Value::String(s) => Some(vec![format!("re:{s}")]),
                _ => None,
            };
            claims.extend(jest_claim(list("testMatch"), regex, list("roots"), rel));
        }
    }
    let pool: Vec<Claim> = if claims.iter().any(|c| c.named) {
        claims.into_iter().filter(|c| c.named).collect()
    } else {
        claims
    };
    if let Some(c) = pool.iter().find(|c| is_e2e(c.runner)) {
        // Claimed by both kinds alike: the end-to-end runner runs it too,
        // so it stays with the preview.
        return Some(Owner::EndToEnd(c.runner));
    }
    if let Some(c) = pool.first() {
        return Some(Owner::Unit(Some(c.runner)));
    }
    // No config picks it up. An end-to-end config that was read and passes
    // it over never runs it: a unit test beside the specs.
    if e2e_read && !unread {
        let by = manifest.as_deref().and_then(script_runner);
        return Some(Owner::Unit(by.flatten()));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn files(list: &[(&str, &str)]) -> (Vec<String>, HashMap<String, String>) {
        (
            list.iter().map(|(p, _)| p.to_string()).collect(),
            list.iter()
                .filter(|(_, t)| !t.is_empty())
                .map(|(p, t)| (p.to_string(), t.to_string()))
                .collect(),
        )
    }

    #[test]
    fn globs_cover_what_the_runners_mean() {
        assert!(glob_match("**/*.spec.ts", "a/b/c.spec.ts"));
        assert!(glob_match("*.spec.ts", "a/b/c.spec.ts"));
        assert!(glob_match("unit/**/*.test.ts", "unit/x.test.ts"));
        assert!(!glob_match("unit/**/*.test.ts", "tests/x.test.ts"));
        assert!(glob_match(
            "**/*.{test,spec}.?(c|m)[jt]s?(x)",
            "unit/x.test.ts"
        ));
        assert!(glob_match(
            "**/*.{test,spec}.?(c|m)[jt]s?(x)",
            "unit/x.spec.tsx"
        ));
        assert!(!glob_match("**/*.{test,spec}.?(c|m)[jt]s?(x)", "unit/x.ts"));
        assert!(glob_match("re:.*\\.e2e\\.ts$", "a/b.e2e.ts"));
    }

    #[test]
    fn literals_read_strings_arrays_and_calls() {
        let src = "export default defineConfig({\n  testDir: path.join(__dirname, './tests'),\n  testMatch: ['**/*.spec.ts', \"**/*.flow.ts\"],\n  use: { baseURL: 'http://localhost:3000' },\n});";
        assert_eq!(literals(src, "testDir"), Some(vec!["./tests".into()]));
        assert_eq!(
            literals(src, "testMatch"),
            Some(vec!["**/*.spec.ts".into(), "**/*.flow.ts".into()])
        );
        assert_eq!(literals(src, "testIgnore"), None);
        assert_eq!(
            literals("{ testDir: './specs' }", "testDir"),
            Some(vec!["./specs".into()])
        );
        // A glob's character class closes no array.
        assert_eq!(
            literals(
                "{ testMatch: ['**/*.e2e.[jt]s', 'flows/*.[jt]sx'], retries: 1 }",
                "testMatch"
            ),
            Some(vec!["**/*.e2e.[jt]s".into(), "flows/*.[jt]sx".into()])
        );
        assert_eq!(
            literals("{ testIgnore: ['**/*.skip.[jt]s'] }", "testIgnore"),
            Some(vec!["**/*.skip.[jt]s".into()])
        );
        assert_eq!(
            literals(
                "{ testDir: path.join(__dirname, 'e2e (smoke)') }",
                "testDir"
            ),
            Some(vec!["e2e (smoke)".into()])
        );
    }

    /// An invented end-to-end package: Playwright specs under `tests/`,
    /// Vitest unit tests under `unit/`.
    fn e2e_package() -> (Vec<String>, HashMap<String, String>) {
        files(&[
            ("package.json", r#"{"name":"shop","private":true}"#),
            ("pnpm-workspace.yaml", "packages:\n  - apps/*\n  - e2e\n"),
            (
                "e2e/package.json",
                r#"{"scripts":{"test":"playwright test","test:unit":"vitest run"},"devDependencies":{"@playwright/test":"1","vitest":"2"}}"#,
            ),
            (
                "e2e/playwright.config.ts",
                "import { defineConfig } from '@playwright/test';\nexport default defineConfig({\n  testDir: './tests',\n  use: { baseURL: process.env.BASE_URL },\n});\n",
            ),
            (
                "e2e/vitest.config.ts",
                "import { defineConfig } from 'vitest/config';\nexport default defineConfig({\n  test: { include: ['unit/**/*.test.ts'], environment: 'node' },\n});\n",
            ),
            ("e2e/unit/cart-total.test.ts", ""),
            ("e2e/tests/checkout/flow.spec.ts", ""),
        ])
    }

    #[test]
    fn a_unit_test_beside_the_specs_is_vitests_and_a_spec_is_playwrights() {
        let (tree, texts) = e2e_package();
        let read = |p: &str| texts.get(p).cloned();
        assert_eq!(
            owner(&tree, "e2e/unit/cart-total.test.ts", &read),
            Some(Owner::Unit(Some(Runner::Vitest)))
        );
        assert_eq!(
            owner(&tree, "e2e/tests/checkout/flow.spec.ts", &read),
            Some(Owner::EndToEnd(Runner::Playwright))
        );
        assert_eq!(
            configs_for(&tree, "e2e/unit/cart-total.test.ts"),
            ["e2e/playwright.config.ts", "e2e/vitest.config.ts"]
        );
    }

    #[test]
    fn a_node_test_runner_beside_playwright_is_a_unit_owner() {
        let (tree, texts) = files(&[
            (
                "e2e/package.json",
                r#"{"scripts":{"test":"playwright test","test:unit":"node --import tsx --test unit/"}}"#,
            ),
            (
                "e2e/playwright.config.ts",
                "export default { testDir: 'tests' };",
            ),
            ("e2e/unit/a.test.ts", ""),
        ]);
        let read = |p: &str| texts.get(p).cloned();
        assert_eq!(
            owner(&tree, "e2e/unit/a.test.ts", &read),
            Some(Owner::Unit(None))
        );
    }

    #[test]
    fn nothing_read_leaves_the_caller_to_decide() {
        let (tree, _) = e2e_package();
        assert_eq!(owner(&tree, "e2e/unit/cart-total.test.ts", &|_| None), None);
        let (tree, texts) = files(&[("web/package.json", "{}"), ("web/a.test.ts", "")]);
        let read = |p: &str| texts.get(p).cloned();
        assert_eq!(owner(&tree, "web/a.test.ts", &read), None);
    }

    #[test]
    fn a_test_match_with_a_character_class_claims_its_specs() {
        let (tree, texts) = files(&[
            ("qa/package.json", "{}"),
            (
                "qa/playwright.config.ts",
                "export default { testMatch: ['**/*.e2e.[jt]s'] };",
            ),
            ("qa/checkout.e2e.ts", ""),
        ]);
        let read = |p: &str| texts.get(p).cloned();
        assert_eq!(
            owner(&tree, "qa/checkout.e2e.ts", &read),
            Some(Owner::EndToEnd(Runner::Playwright))
        );
    }

    #[test]
    fn playwright_without_a_test_dir_claims_its_default_matches() {
        let (tree, texts) = files(&[
            ("qa/package.json", "{}"),
            ("qa/playwright.config.ts", "export default {};"),
            ("qa/login.spec.ts", ""),
            ("qa/helpers.ts", ""),
        ]);
        let read = |p: &str| texts.get(p).cloned();
        assert_eq!(
            owner(&tree, "qa/login.spec.ts", &read),
            Some(Owner::EndToEnd(Runner::Playwright))
        );
    }

    #[test]
    fn a_manifest_jest_block_claims_its_matches() {
        let (tree, texts) = files(&[
            (
                "api/package.json",
                r#"{"jest":{"testMatch":["**/__checks__/**/*.ts"]}}"#,
            ),
            ("api/src/__checks__/sum.ts", ""),
        ]);
        let read = |p: &str| texts.get(p).cloned();
        assert_eq!(
            owner(&tree, "api/src/__checks__/sum.ts", &read),
            Some(Owner::Unit(Some(Runner::Jest)))
        );
    }
}
