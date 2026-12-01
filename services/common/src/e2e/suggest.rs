//! Tests worth adding: one suggestion per page or user journey that has no
//! E2E test, ranked by risk.
//!
//! A pull request's changed files are kept as a [`Change`]. Each file that
//! runs in the app is placed on the page or journey it feeds ([`place`]):
//! the page file itself, a file the app map traced behind a screen, a file
//! in the page's own folder, or a file named for a sign-in, sign-up,
//! password or checkout journey. Files that never run in a browser
//! ([`is_runtime`] says which) suggest nothing: manifests, lockfiles, env
//! samples, version files, lint, test and build configs, type declarations,
//! scripts, docs, spec text and stylesheets.
//!
//! Every change that lands on one page joins one suggestion, its pull
//! requests listed as evidence. Suggestions are ranked by [`score`]:
//! production errors and alerts that name the page, a payment, sign-in,
//! sign-up or password journey, traffic, how many changes, and bug fixes
//! shipped without a test. [`build`] also counts pages and journeys with and
//! without a test, from the same placement, so the summary and the list
//! always agree. [`sync`] merges a build into what is stored: a dismissed
//! suggestion stays dismissed until new evidence joins it, and suggestions
//! built by older rules are dropped.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::coverage::{route_of, TestMap};
use super::model::{Evidence, PrRef, Recommendation};

/// The rules version. Raised when what counts changes; a stored suggestion
/// built by an older version is rebuilt, and one the new rules don't make is
/// dropped.
pub const RULES: u32 = 2;
/// A file that feeds more pages than this is shared code: a change to it is
/// not evidence for any one page.
pub const SHARED_PAGES: usize = 3;
/// Pull requests listed on one suggestion.
pub const MAX_PRS: usize = 20;

/// One pull request's changes, as kept for coverage.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub pr: u64,
    pub title: String,
    pub url: String,
    #[serde(default)]
    pub at: String,
    /// Changed files that run in the app ([`is_runtime`]).
    pub files: Vec<String>,
    /// The title reads as a bug fix.
    #[serde(default)]
    pub fix: bool,
    /// The pull request changed a test file too.
    #[serde(default)]
    pub tested: bool,
}

/// A page or journey of the app.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page {
    /// The route (`/checkout`), or `journey:<id>` / `area:<name>` / `flow:<id>`.
    pub key: String,
    /// What a person calls it ("Reset password page", "Checkout").
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<String>,
    /// A journey rather than one page.
    #[serde(default)]
    pub journey: bool,
    /// Files that feed it, repository paths.
    #[serde(default)]
    pub files: Vec<String>,
    /// Folders whose files feed it (a route's own folder).
    #[serde(default)]
    pub dirs: Vec<String>,
    /// Requests in the last 7 days.
    #[serde(default)]
    pub requests_7d: u64,
}

/// A production error or alert, as text to find a page in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incident {
    /// `error` (a log finding) or `alert`.
    pub kind: String,
    pub id: String,
    pub title: String,
    /// Everything that might name a page: title, summary, location.
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// What the tests cover, read from the team's test records.
#[derive(Debug, Clone, Default)]
pub struct Tests<'a> {
    pub map: Option<&'a TestMap>,
    /// Test map areas with a test that ran in the last 30 days.
    pub covered_areas: BTreeSet<String>,
    /// Each test's file and title, lower case.
    pub tests: Vec<String>,
}

/// Pages and journeys counted with and without a test.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    pub pages: u32,
    pub pages_covered: u32,
    pub journeys: u32,
    pub journeys_covered: u32,
    /// Suggestions built (pages and journeys without a test that have a
    /// reason to get one).
    pub suggestions: u32,
    /// Runtime files changed that no page or journey takes.
    pub unplaced_files: u32,
}

#[derive(Debug, Clone, Default)]
pub struct Built {
    pub suggestions: Vec<Recommendation>,
    pub summary: Summary,
}

// ── What counts ────────────────────────────────────────────────────────────

const MANIFESTS: &[&str] = &[
    "package.json",
    "package-lock.json",
    "npm-shrinkwrap.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "pnpm-workspace.yaml",
    "bun.lockb",
    "bun.lock",
    "gemfile",
    "gemfile.lock",
    "cargo.toml",
    "cargo.lock",
    "go.mod",
    "go.sum",
    "pyproject.toml",
    "poetry.lock",
    "pipfile",
    "pipfile.lock",
    "composer.json",
    "composer.lock",
    "procfile",
    "makefile",
    "dockerfile",
    "license",
    "version",
];

const VERSION_FILES: &[&str] = &[
    ".nvmrc",
    ".node-version",
    ".python-version",
    ".ruby-version",
    ".tool-versions",
    ".npmrc",
    ".yarnrc",
    ".yarnrc.yml",
    ".editorconfig",
    ".gitignore",
    ".gitattributes",
    ".dockerignore",
    ".browserslistrc",
    ".babelrc",
];

/// Folders whose files never run in a visitor's browser.
const NOT_APP_DIRS: &[&str] = &[
    "docs",
    "doc",
    "scripts",
    "script",
    "bin",
    "tools",
    ".github",
    ".husky",
    ".vscode",
    ".storybook",
    "monitoring",
    "alerts",
    "alerting",
    "infra",
    "infrastructure",
    "terraform",
    "deploy",
    "ops",
    "migrations",
    "fixtures",
    "__mocks__",
    "mocks",
    "e2e",
    "test",
    "tests",
    "__tests__",
    "spec",
    "specs",
    "cypress",
    "playwright",
];

/// Code a browser runs, or a server renders a page from.
const APP_EXTS: &[&str] = &[
    "tsx", "jsx", "ts", "js", "mjs", "cjs", "vue", "svelte", "astro", "html", "erb", "haml",
    "liquid", "hbs", "php", "py", "rb", "mdx",
];

/// Tool configs by the start of their name (`vitest.config.ts`,
/// `.eslintrc.cjs`, `tsconfig.app.json`).
const CONFIG_STEMS: &[&str] = &[
    ".eslintrc",
    "eslint.config",
    ".prettierrc",
    "prettier.config",
    ".stylelintrc",
    "stylelint.config",
    "tsconfig",
    "jsconfig",
    "babel.config",
    "commitlint.config",
    "lint-staged",
    ".lintstagedrc",
    "renovate",
    "turbo.json",
    "nx.json",
    "lerna.json",
    "vercel.json",
    "netlify.toml",
    "docker-compose",
    "instrumentation",
    "sentry.",
    "server.",
    "bootstrap.",
    "setuptests",
    "setup-tests",
    "global-setup",
    "global-teardown",
];

/// Whether a changed file runs in the app, so a change to it can call for an
/// E2E test. Everything else (manifests, lockfiles, env samples, version
/// files, tool configs, type declarations, scripts, docs, spec text,
/// stylesheets, assets) never does.
pub fn is_runtime(path: &str) -> bool {
    let l = path.trim_start_matches("./").to_ascii_lowercase();
    if l.is_empty() {
        return false;
    }
    let segs: Vec<&str> = l.split('/').collect();
    let name = *segs.last().unwrap_or(&"");
    // A test by its name (a `features/` folder is app code here).
    if [".test.", ".spec.", "_test.", "_spec.", ".e2e.", ".cy."]
        .iter()
        .any(|m| name.contains(m))
    {
        return false;
    }
    if segs[..segs.len() - 1]
        .iter()
        .any(|s| NOT_APP_DIRS.contains(s))
    {
        return false;
    }
    if MANIFESTS.contains(&name) || VERSION_FILES.contains(&name) {
        return false;
    }
    // env files and their samples: .env, .env.local, sample.env, env.example
    if name.starts_with(".env")
        || name.ends_with(".env")
        || name.contains(".env.")
        || name.starts_with("env.")
    {
        return false;
    }
    if name.ends_with(".d.ts") || name.ends_with(".d.mts") || name.ends_with(".d.cts") {
        return false;
    }
    if CONFIG_STEMS.iter().any(|s| name.starts_with(s)) {
        return false;
    }
    // `vitest.config.ts`, `next.config.mjs`, `playwright.config.ts`, ...
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() >= 3 && parts[parts.len() - 2] == "config" {
        return false;
    }
    if parts.len() >= 3 && matches!(parts[parts.len() - 2], "stories" | "story") {
        return false;
    }
    let ext = if parts.len() >= 2 {
        parts[parts.len() - 1]
    } else {
        ""
    };
    if !APP_EXTS.contains(&ext) {
        return false;
    }
    // .mdx runs only as a route's page; elsewhere it is docs.
    if ext == "mdx" && route_of(path).is_none() {
        return false;
    }
    true
}

/// Whether a pull request title reads as a bug fix.
pub fn is_fix_title(title: &str) -> bool {
    let l = title.trim().to_ascii_lowercase();
    l.starts_with("fix")
        || l.starts_with("hotfix")
        || l.contains(": fix")
        || l.contains("(fix)")
        || l.contains(" bug")
        || l.starts_with("bug")
}

// ── Names ──────────────────────────────────────────────────────────────────

/// The journeys every app is judged by: where money moves or a person signs
/// in. A file or route named for one is placed on it, and it ranks first.
pub const JOURNEYS: &[(&str, &str, &[&str])] = &[
    (
        "checkout",
        "Checkout",
        &[
            "checkout", "cart", "basket", "payment", "payments", "pay", "billing", "purchase",
        ],
    ),
    (
        "sign-in",
        "Sign in",
        &["login", "signin", "logon", "auth", "sso", "oauth"],
    ),
    (
        "sign-up",
        "Sign up",
        &["signup", "register", "registration", "onboarding"],
    ),
    (
        "password",
        "Reset password",
        &["password", "forgotpassword", "resetpassword"],
    ),
];

/// The words of a path or route: each segment, split on `-`, `_` and `.`,
/// and each segment with those taken out (`sign-in` gives `sign`, `in` and
/// `signin`). Folders in brackets and parentheses are left out.
fn words(path: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for seg in path.to_ascii_lowercase().split('/') {
        if seg.starts_with('[') || seg.starts_with('(') || seg.is_empty() {
            continue;
        }
        let stem = seg.split('.').next().unwrap_or(seg);
        for w in stem.split(['-', '_']) {
            if !w.is_empty() {
                out.insert(w.to_string());
            }
        }
        out.insert(stem.replace(['-', '_'], ""));
    }
    out
}

/// The risky journey a path or route is named for, if any. A word list
/// beats position: `account/reset-password` is the password journey.
pub fn journey_of(path: &str) -> Option<&'static str> {
    let w = words(path);
    JOURNEYS
        .iter()
        .rev()
        .find(|(_, _, keys)| keys.iter().any(|k| w.contains(*k)))
        .map(|(id, _, _)| *id)
}

fn journey_name(id: &str) -> &'static str {
    JOURNEYS
        .iter()
        .find(|(j, _, _)| *j == id)
        .map(|(_, n, _)| *n)
        .unwrap_or("Journey")
}

fn sentence_case(s: &str) -> String {
    let s = s.trim();
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

fn humanize(seg: &str) -> String {
    let seg = seg.trim_matches(|c| c == '[' || c == ']' || c == '.');
    let spaced: String = seg
        .chars()
        .flat_map(|c| {
            if c == '-' || c == '_' {
                vec![' ']
            } else {
                vec![c.to_ascii_lowercase()]
            }
        })
        .collect();
    sentence_case(&spaced.split_whitespace().collect::<Vec<_>>().join(" "))
}

fn singular(word: &str) -> String {
    if let Some(s) = word.strip_suffix("ies") {
        format!("{s}y")
    } else if word.ends_with("ss") {
        word.to_string()
    } else {
        word.strip_suffix('s').unwrap_or(word).to_string()
    }
}

/// What a person calls a route's page: `/` is the Home page,
/// `/account/reset-password` the Reset password page, `/books/[id]` the Book
/// details page. Never empty.
pub fn page_name(route: &str) -> String {
    let segs: Vec<&str> = route
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty() && !s.starts_with('('))
        .collect();
    let Some(last) = segs.last() else {
        return "Home page".into();
    };
    if last.starts_with('[') {
        let parent = segs
            .iter()
            .rev()
            .skip(1)
            .find(|s| !s.starts_with('['))
            .map(|s| singular(&humanize(s)));
        return match parent {
            Some(p) if !p.is_empty() => format!("{p} details page"),
            _ => "Details page".into(),
        };
    }
    let h = humanize(last);
    if h.is_empty() {
        "Home page".into()
    } else {
        format!("{h} page")
    }
}

// ── Pages ──────────────────────────────────────────────────────────────────

fn parent_dir(path: &str) -> &str {
    path.rsplit_once('/').map(|(d, _)| d).unwrap_or("")
}

/// The pages a repository serves, from its route files: each page file, and
/// its own folder (an app-router route's folder holds the page's parts).
/// The home page's folder is the whole app, so it keeps only its file.
pub fn pages_from_tree(tree: &[String]) -> Vec<Page> {
    let mut by: BTreeMap<String, Page> = BTreeMap::new();
    for f in tree {
        let Some(route) = route_of(f) else { continue };
        let p = by.entry(route.clone()).or_insert_with(|| Page {
            key: route.clone(),
            name: page_name(&route),
            route: Some(route.clone()),
            ..Default::default()
        });
        p.files.push(f.clone());
        let name = f.rsplit('/').next().unwrap_or("");
        let app_router = name.starts_with("page.");
        let index = name.starts_with("index.");
        if route != "/" && (app_router || index) {
            p.dirs.push(parent_dir(f).to_string());
        }
    }
    by.into_values().collect()
}

/// A map path (`folder/path`) as a path in `repo`, when it is in that repo.
fn in_repo(path: &str, folder: &str) -> Option<String> {
    path.strip_prefix(folder)
        .and_then(|r| r.strip_prefix('/'))
        .map(str::to_string)
}

/// Pages and journeys the app map traced for one repository: each screen's
/// route, name and the files behind it, and each journey's files.
pub fn pages_from_graph(graph: &Value, repo: &str) -> Vec<Page> {
    let idx = crate::app_map::MapIndex::of(graph);
    let Some(folder) = idx
        .repos
        .iter()
        .find(|(_, r)| r.eq_ignore_ascii_case(repo))
        .map(|(f, _)| f.clone())
    else {
        return Vec::new();
    };
    let list = |v: &Value, k: &str| v[k].as_array().cloned().unwrap_or_default();
    let file_ref = |id: &str| -> Option<String> {
        let p = id.strip_prefix("f:").or_else(|| {
            id.strip_prefix("s:")
                .and_then(|x| x.rsplit_once('#').map(|(p, _)| p))
        })?;
        in_repo(p, &folder)
    };
    let mut out = Vec::new();
    for s in list(graph, "screens") {
        let Some(file) = s["file"].as_str().and_then(|f| in_repo(f, &folder)) else {
            continue;
        };
        let url = s["url"].as_str().unwrap_or("");
        let route = route_of(&file).or_else(|| url.starts_with('/').then(|| url.to_string()));
        let mut files = vec![file.clone()];
        for b in list(&s, "behind") {
            if let Some(f) = b["id"].as_str().and_then(file_ref) {
                files.push(f);
            }
        }
        files.sort();
        files.dedup();
        let name = s["name"]
            .as_str()
            .map(str::trim)
            .filter(|n| n.contains(' '))
            .map(sentence_case)
            .unwrap_or_else(|| route.as_deref().map(page_name).unwrap_or_default());
        let key = route
            .clone()
            .unwrap_or_else(|| format!("screen:{}", s["id"].as_str().unwrap_or(file.as_str())));
        out.push(Page {
            key,
            name: if name.is_empty() {
                page_name("/")
            } else {
                name
            },
            route,
            files,
            ..Default::default()
        });
    }
    for f in list(graph, "flows") {
        let title = f["title"].as_str().map(str::trim).unwrap_or("");
        if title.is_empty() {
            continue;
        }
        let mut files = Vec::new();
        for st in list(&f, "steps") {
            if let Some(p) = st["ref"].as_str().and_then(file_ref) {
                files.push(p);
            }
        }
        files.sort();
        files.dedup();
        if files.is_empty() {
            continue;
        }
        out.push(Page {
            key: format!("flow:{}", f["id"].as_str().unwrap_or(title)),
            name: sentence_case(title),
            journey: true,
            files,
            ..Default::default()
        });
    }
    out
}

/// One list of pages: route files from the tree, the app map's screens and
/// journeys on top (a screen at a known route adds its name and files to
/// that page).
pub fn merge_pages(tree: Vec<Page>, graph: Vec<Page>) -> Vec<Page> {
    let mut by: BTreeMap<String, Page> = tree.into_iter().map(|p| (p.key.clone(), p)).collect();
    for g in graph {
        match by.get_mut(&g.key) {
            Some(p) => {
                if !g.name.is_empty() && g.name != page_name(p.route.as_deref().unwrap_or("/")) {
                    p.name = g.name.clone();
                }
                p.files.extend(g.files);
                p.files.sort();
                p.files.dedup();
            }
            None => {
                by.insert(g.key.clone(), g);
            }
        }
    }
    by.into_values().collect()
}

/// Requests a route with `[param]` segments serves.
pub fn hits_for(route: &str, traffic: &BTreeMap<String, u64>) -> u64 {
    let segs: Vec<&str> = route.trim_matches('/').split('/').collect();
    traffic
        .iter()
        .filter(|(p, _)| {
            let ps: Vec<&str> = p.trim_matches('/').split('/').collect();
            ps.len() == segs.len()
                && ps
                    .iter()
                    .zip(&segs)
                    .all(|(a, b)| b.starts_with('[') || a == b)
        })
        .map(|(_, h)| *h)
        .sum()
}

// ── Placement ──────────────────────────────────────────────────────────────

/// Where one changed file lands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    /// On these pages or journeys (keys).
    Pages(Vec<String>),
    /// In a test map area that has a test: covered.
    Covered,
    /// Feeds too many pages to be evidence for one.
    Shared,
    /// No page or journey takes it.
    Nowhere,
}

fn area_key(name: &str) -> String {
    format!("area:{name}")
}

fn journey_key(id: &str) -> String {
    format!("journey:{id}")
}

/// The page or journey a changed file feeds. In order: a test map area (a
/// covered one means a test already covers it); the pages whose files the
/// file is (a page file, or a file the app map traced behind a screen or a
/// journey), unless it feeds more than [`SHARED_PAGES`] of them; the page
/// whose own folder holds it, the deepest one; the risky journey its path is
/// named for, on that journey's page when the app has one.
pub fn place(file: &str, pages: &[Page], tests: &Tests<'_>) -> Place {
    if let Some(m) = tests.map {
        let areas = m.areas_for(file);
        if areas.iter().any(|a| tests.covered_areas.contains(&a.name)) {
            return Place::Covered;
        }
        if let Some(a) = areas.first() {
            return Place::Pages(vec![area_key(&a.name)]);
        }
        if m.ignored(file) || m.run_all.iter().any(|g| super::coverage::matches(g, file)) {
            return Place::Nowhere;
        }
    }
    let direct: Vec<&Page> = pages
        .iter()
        .filter(|p| p.files.iter().any(|f| f == file))
        .collect();
    if direct.len() > SHARED_PAGES {
        return Place::Shared;
    }
    if !direct.is_empty() {
        return Place::Pages(direct.iter().map(|p| p.key.clone()).collect());
    }
    let mut best: Option<(&Page, usize)> = None;
    for p in pages {
        for d in &p.dirs {
            if !d.is_empty()
                && file.starts_with(d.as_str())
                && file[d.len()..].starts_with('/')
                && best.is_none_or(|(_, n)| d.len() > n)
            {
                best = Some((p, d.len()));
            }
        }
    }
    if let Some((p, _)) = best {
        return Place::Pages(vec![p.key.clone()]);
    }
    if let Some(j) = journey_of(file) {
        // The journey's own page: the route named by its first word
        // (`/checkout` before `/cart`), then the shortest.
        let keys = JOURNEYS
            .iter()
            .find(|(id, _, _)| *id == j)
            .map(|(_, _, k)| *k)
            .unwrap_or(&[]);
        let rank = |p: &Page| {
            let w = words(p.route.as_deref().unwrap_or(""));
            keys.iter()
                .position(|k| w.contains(*k))
                .unwrap_or(keys.len())
        };
        let page = pages
            .iter()
            .filter(|p| p.route.as_deref().and_then(journey_of) == Some(j))
            .min_by_key(|p| (rank(p), p.key.len(), p.key.clone()));
        return Place::Pages(vec![page.map(|p| p.key.clone()).unwrap_or(journey_key(j))]);
    }
    Place::Nowhere
}

/// Whether some test visits a page: its file or title names the page's last
/// fixed route segment (`/account/reset-password`: `reset-password`), or for
/// a journey one of its words. Every test visits the home page.
fn tested_by_name(p: &Page, tests: &[String]) -> bool {
    if tests.is_empty() {
        return false;
    }
    if p.route.as_deref() == Some("/") {
        return true;
    }
    if let Some(j) = p.key.strip_prefix("journey:") {
        let keys = JOURNEYS
            .iter()
            .find(|(id, _, _)| *id == j)
            .map(|(_, _, k)| *k)
            .unwrap_or(&[]);
        return tests
            .iter()
            .any(|t| keys.iter().any(|k| words(t).contains(*k)));
    }
    let slug = p
        .route
        .as_deref()
        .unwrap_or("")
        .split('/')
        .rev()
        .find(|s| !s.is_empty() && !s.starts_with('[') && !s.starts_with('('))
        .map(str::to_ascii_lowercase);
    match slug {
        Some(s) if s.len() >= 3 => tests.iter().any(|t| t.contains(&s)),
        _ => false,
    }
}

/// Whether a page or journey has a test: through the test map (the area its
/// page file is in has a test that ran), or a test named for it.
pub fn is_covered(p: &Page, tests: &Tests<'_>) -> bool {
    if let Some(name) = p.key.strip_prefix("area:") {
        return tests.covered_areas.contains(name);
    }
    if let Some(m) = tests.map {
        let in_covered = p.files.iter().take(1).any(|f| {
            m.areas_for(f)
                .iter()
                .any(|a| tests.covered_areas.contains(&a.name))
        });
        if in_covered {
            return true;
        }
    }
    tested_by_name(p, &tests.tests)
}

// ── Ranking ────────────────────────────────────────────────────────────────

/// What one page's suggestion rests on.
#[derive(Debug, Clone, Default)]
pub struct Signals {
    pub risky: Option<&'static str>,
    pub incidents: Vec<Incident>,
    pub requests_7d: u64,
    pub changes: Vec<Change>,
}

impl Signals {
    fn fixes(&self) -> usize {
        self.changes.iter().filter(|c| c.fix && !c.tested).count()
    }
}

/// The reasons and their weights, strongest first. Each weight is a number
/// beside its reason, shown to people as the reason, never a gate: errors
/// in production, a risky journey, traffic, changes, untested bug fixes.
pub fn score(s: &Signals) -> Vec<(&'static str, u32)> {
    let mut parts: Vec<(&'static str, u32)> = vec![
        ("errors", 25 * s.incidents.len().min(3) as u32),
        ("risky", if s.risky.is_some() { 40 } else { 0 }),
        (
            "busy",
            if s.requests_7d > 0 {
                ((s.requests_7d as f64).log10() * 6.0)
                    .round()
                    .clamp(1.0, 30.0) as u32
            } else {
                0
            },
        ),
        ("changes", 5 * s.changes.len().min(5) as u32),
        ("bug_fix", 20 * s.fixes().min(2) as u32),
    ];
    parts.retain(|(_, w)| *w > 0);
    // Stable: on a tie the order above wins.
    parts.sort_by_key(|p| std::cmp::Reverse(p.1));
    parts
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn thousands(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// One line on why the page is worth a test, strongest reason first.
pub fn why_line(s: &Signals, reasons: &[(&'static str, u32)]) -> String {
    let mut parts = Vec::new();
    for (r, _) in reasons {
        let p = match *r {
            "errors" => {
                let n = s.incidents.len();
                format!(
                    "{} in production {} it",
                    plural(n, "error or alert", "errors or alerts"),
                    if n == 1 { "names" } else { "name" }
                )
            }
            "risky" => match s.risky.unwrap_or("") {
                "checkout" => "payments go through it".into(),
                "sign-in" => "people sign in through it".into(),
                "sign-up" => "new accounts start here".into(),
                "password" => "people get back into their accounts here".into(),
                _ => continue,
            },
            "busy" => format!("{} requests in the last 7 days", thousands(s.requests_7d)),
            "changes" => format!(
                "changed in {}",
                plural(s.changes.len(), "pull request", "pull requests")
            ),
            "bug_fix" => format!(
                "{} shipped without a test",
                plural(s.fixes(), "bug fix", "bug fixes")
            ),
            _ => continue,
        };
        parts.push(p);
    }
    if parts.is_empty() {
        return "No E2E test covers it.".into();
    }
    format!(
        "{}. No E2E test covers it.",
        sentence_case(&parts.join(", "))
    )
}

fn incident_names(i: &Incident, p: &Page) -> bool {
    let text = i.text.to_ascii_lowercase();
    let has_word = |w: &str| {
        text.match_indices(w).any(|(at, _)| {
            let before = text[..at].chars().next_back();
            let after = text[at + w.len()..].chars().next();
            !before.is_some_and(|c| c.is_ascii_alphanumeric())
                && !after.is_some_and(|c| c.is_ascii_alphanumeric())
        })
    };
    if let Some(route) = p.route.as_deref() {
        let fixed: Vec<&str> = route
            .trim_matches('/')
            .split('/')
            .take_while(|s| !s.starts_with('['))
            .filter(|s| !s.starts_with('('))
            .collect();
        let prefix = format!("/{}", fixed.join("/")).to_ascii_lowercase();
        if prefix.len() > 2 && has_word(&prefix) {
            return true;
        }
    }
    if let Some(j) = p.key.strip_prefix("journey:") {
        let keys = JOURNEYS
            .iter()
            .find(|(id, _, _)| *id == j)
            .map(|(_, _, k)| *k)
            .unwrap_or(&[]);
        if keys.iter().filter(|k| k.len() >= 4).any(|k| has_word(k)) {
            return true;
        }
    }
    p.files
        .iter()
        .any(|f| f.len() > 6 && text.contains(&f.to_ascii_lowercase()))
}

// ── Building ───────────────────────────────────────────────────────────────

fn rec_id(repo: &str, key: &str) -> String {
    crate::content_hash(&format!("{repo}|{key}"))[..16].to_string()
}

/// The id a page's or journey's suggestion is kept under.
pub fn suggestion_id(repo: &str, key: &str) -> String {
    rec_id(repo, &format!("page:{key}"))
}

/// Every page and journey known, including the risky journeys and test map
/// areas changes landed on.
fn all_pages(
    pages: &[Page],
    tests: &Tests<'_>,
    placed: &BTreeMap<String, Vec<usize>>,
) -> Vec<Page> {
    let mut out: Vec<Page> = pages.to_vec();
    let known: BTreeSet<String> = out.iter().map(|p| p.key.clone()).collect();
    if let Some(m) = tests.map {
        for a in &m.areas {
            let key = area_key(&a.name);
            if !known.contains(&key) {
                out.push(Page {
                    key,
                    name: sentence_case(&humanize(&a.name)),
                    journey: true,
                    ..Default::default()
                });
            }
        }
    }
    for key in placed.keys() {
        if let Some(j) = key.strip_prefix("journey:") {
            if !known.contains(key) {
                out.push(Page {
                    key: key.clone(),
                    name: journey_name(j).to_string(),
                    journey: true,
                    ..Default::default()
                });
            }
        }
    }
    out
}

/// The suggestions for one repository, ranked, and the counts behind the
/// summary. Pure: the worker reads the inputs and stores the output.
pub fn build(
    repo: &str,
    pages: &[Page],
    changes: &[Change],
    incidents: &[Incident],
    tests: &Tests<'_>,
    now: &str,
) -> Built {
    // Each change's files, placed once per page: five pull requests on one
    // page are one suggestion with five pull requests.
    let mut placed: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    let mut unplaced = BTreeSet::new();
    for (i, c) in changes.iter().enumerate() {
        for f in c.files.iter().filter(|f| is_runtime(f)) {
            match place(f, pages, tests) {
                Place::Pages(keys) => {
                    for k in keys {
                        let v = placed.entry(k).or_default();
                        if v.last() != Some(&i) {
                            v.push(i);
                        }
                    }
                }
                Place::Nowhere | Place::Shared => {
                    unplaced.insert(f.clone());
                }
                Place::Covered => {}
            }
        }
    }
    let every = all_pages(pages, tests, &placed);
    let mut summary = Summary {
        unplaced_files: unplaced.len() as u32,
        ..Default::default()
    };
    let mut out = Vec::new();
    for p in &every {
        let covered = is_covered(p, tests);
        if p.journey {
            summary.journeys += 1;
            summary.journeys_covered += covered as u32;
        } else {
            summary.pages += 1;
            summary.pages_covered += covered as u32;
        }
        if covered {
            continue;
        }
        let risky = if let Some(j) = p.key.strip_prefix("journey:") {
            JOURNEYS
                .iter()
                .find(|(id, _, _)| *id == j)
                .map(|(id, _, _)| *id)
        } else {
            p.route
                .as_deref()
                .and_then(journey_of)
                .or_else(|| journey_of(&p.name.replace(' ', "-")))
        };
        let mut chs: Vec<Change> = placed
            .get(&p.key)
            .map(|ix| ix.iter().map(|i| changes[*i].clone()).collect())
            .unwrap_or_default();
        chs.sort_by(|a, b| b.at.cmp(&a.at).then(b.pr.cmp(&a.pr)));
        let s = Signals {
            risky,
            incidents: incidents
                .iter()
                .filter(|i| incident_names(i, p))
                .cloned()
                .collect(),
            requests_7d: p.requests_7d,
            changes: chs,
        };
        // A page with nothing to say for it is counted, not suggested.
        let reasons = score(&s);
        if reasons.is_empty() {
            continue;
        }
        out.push(suggestion(repo, p, &s, &reasons, now));
    }
    out.sort_by(|a, b| {
        b.score
            .cmp(&a.score)
            .then(b.prs.len().cmp(&a.prs.len()))
            .then(a.title.cmp(&b.title))
    });
    summary.suggestions = out.len() as u32;
    Built {
        suggestions: out,
        summary,
    }
}

fn suggestion(
    repo: &str,
    p: &Page,
    s: &Signals,
    reasons: &[(&'static str, u32)],
    now: &str,
) -> Recommendation {
    let prs: Vec<PrRef> = s
        .changes
        .iter()
        .take(MAX_PRS)
        .map(|c| PrRef {
            number: c.pr,
            title: if c.title.trim().is_empty() {
                format!("Pull request #{}", c.pr)
            } else {
                c.title.trim().to_string()
            },
            url: c.url.clone(),
            at: c.at.clone(),
            fix: c.fix && !c.tested,
        })
        .collect();
    let mut evidence: Vec<Evidence> = s
        .incidents
        .iter()
        .take(3)
        .map(|i| Evidence {
            kind: if i.kind == "alert" { "alert" } else { "error" }.into(),
            text: i.title.clone(),
            url: i.url.clone(),
        })
        .collect();
    if s.requests_7d > 0 {
        evidence.push(Evidence {
            kind: "traffic".into(),
            text: format!("{} requests in the last 7 days", thousands(s.requests_7d)),
            url: None,
        });
    }
    evidence.extend(prs.iter().map(|r| Evidence {
        kind: if r.fix { "bug_fix" } else { "pr" }.into(),
        text: format!("#{} {}", r.number, r.title),
        url: Some(r.url.clone()).filter(|u| !u.is_empty()),
    }));
    let mut fingerprints: Vec<String> = s.changes.iter().map(|c| format!("pr:{}", c.pr)).collect();
    fingerprints.extend(s.incidents.iter().map(|i| format!("{}:{}", i.kind, i.id)));
    fingerprints.sort();
    fingerprints.dedup();
    let name = if p.name.trim().is_empty() {
        p.route
            .as_deref()
            .map(page_name)
            .unwrap_or_else(|| "Home page".into())
    } else {
        p.name.trim().to_string()
    };
    Recommendation {
        id: suggestion_id(repo, &p.key),
        repo: repo.to_string(),
        area: p.key.strip_prefix("area:").map(str::to_string),
        title: name,
        why: why_line(s, reasons),
        evidence,
        status: "open".into(),
        created_at: now.to_string(),
        rules: RULES,
        kind: Some(if p.journey { "journey" } else { "page" }.into()),
        route: p.route.clone(),
        reason: reasons.first().map(|(r, _)| r.to_string()),
        reasons: reasons.iter().map(|(r, _)| r.to_string()).collect(),
        score: reasons.iter().map(|(_, w)| w).sum(),
        prs,
        fingerprints,
        ..Default::default()
    }
}

// ── Keeping ────────────────────────────────────────────────────────────────

/// Statuses with work under way or done: never touched by a rebuild.
fn in_hand(status: &str) -> bool {
    matches!(status, "accepted" | "generating" | "pr_opened")
}

/// What to write and delete to bring the stored suggestions in line with a
/// build.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Sync {
    pub put: Vec<Recommendation>,
    pub delete: Vec<String>,
}

fn pr_of_url(url: &str) -> Option<u64> {
    url.rsplit_once("/pull/")
        .and_then(|(_, n)| n.split(['/', '#', '?']).next())
        .and_then(|n| n.parse().ok())
}

/// The changes an older build kept inside its suggestions (one per pull
/// request, its files as evidence), so a rebuild keeps their history.
pub fn legacy_changes(existing: &[Recommendation]) -> Vec<Change> {
    let mut by: BTreeMap<u64, Change> = BTreeMap::new();
    for r in existing.iter().filter(|r| r.rules < RULES) {
        for e in &r.evidence {
            let Some(pr) = e.url.as_deref().and_then(pr_of_url) else {
                continue;
            };
            let c = by.entry(pr).or_insert_with(|| Change {
                pr,
                url: e.url.clone().unwrap_or_default(),
                at: r.created_at.clone(),
                ..Default::default()
            });
            match e.kind.as_str() {
                "changed_code" => c.files.push(e.text.clone()),
                "bug_ticket" => {
                    c.fix = true;
                    if c.title.is_empty() {
                        c.title = e.text.clone();
                    }
                }
                _ => {}
            }
        }
    }
    by.into_values()
        .map(|mut c| {
            c.files.sort();
            c.files.dedup();
            c
        })
        .collect()
}

/// Brings stored suggestions in line with a build:
///
/// - a new one is written open, unless everything it rests on was dismissed
///   under the older rules;
/// - a dismissed one stays dismissed while its evidence is what was there
///   when it was dismissed, and opens again when something new joins it;
/// - one with work under way keeps its status and its pull request;
/// - an open one the build no longer makes (the page got a test, or its
///   evidence aged out) is deleted, and so is every one older rules built,
///   except work under way.
pub fn sync(existing: &[Recommendation], built: &[Recommendation]) -> Sync {
    let by: BTreeMap<&str, &Recommendation> = existing.iter().map(|r| (r.id.as_str(), r)).collect();
    // Pull requests whose older, per-PR suggestion someone dismissed.
    let dismissed_prs: BTreeSet<String> = existing
        .iter()
        .filter(|r| r.rules < RULES && r.status == "dismissed")
        .flat_map(|r| {
            r.evidence
                .iter()
                .filter_map(|e| e.url.as_deref().and_then(pr_of_url))
        })
        .map(|n| format!("pr:{n}"))
        .collect();
    let mut out = Sync::default();
    let built_ids: BTreeSet<&str> = built.iter().map(|b| b.id.as_str()).collect();
    for b in built {
        let mut n = b.clone();
        match by.get(b.id.as_str()) {
            None => {
                if !n.fingerprints.is_empty()
                    && n.fingerprints.iter().all(|f| dismissed_prs.contains(f))
                {
                    n.status = "dismissed".into();
                    n.seen = n.fingerprints.clone();
                }
            }
            Some(e) if e.status == "dismissed" => {
                n.created_at = e.created_at.clone();
                let seen: BTreeSet<&String> = e.seen.iter().collect();
                if n.fingerprints.iter().all(|f| seen.contains(f)) {
                    n.status = "dismissed".into();
                    n.seen = e.seen.clone();
                } else {
                    n.reopened = true;
                }
            }
            Some(e) if in_hand(&e.status) => {
                // The work's own fields stay; what the build says is new.
                let built = n;
                n = (*e).clone();
                n.title = built.title;
                n.why = built.why;
                n.evidence = built.evidence;
                n.area = built.area;
                n.rules = built.rules;
                n.kind = built.kind;
                n.route = built.route;
                n.reason = built.reason;
                n.reasons = built.reasons;
                n.score = built.score;
                n.prs = built.prs;
                n.fingerprints = built.fingerprints;
            }
            Some(e) => {
                n.created_at = e.created_at.clone();
                n.reopened = e.reopened;
            }
        }
        if by.get(b.id.as_str()).copied() != Some(&n) {
            out.put.push(n);
        }
    }
    for e in existing {
        if built_ids.contains(e.id.as_str()) || in_hand(&e.status) {
            continue;
        }
        if e.rules < RULES || e.status == "open" {
            out.delete.push(e.id.clone());
        }
    }
    out
}

/// What dismissing a suggestion records: the evidence it had, so it comes
/// back only when new evidence arrives.
pub fn dismiss(r: &mut Recommendation) {
    r.status = "dismissed".into();
    r.seen = r.fingerprints.clone();
    r.reopened = false;
}

/// The suggestions a person is shown: built by these rules, not dismissed,
/// highest score first.
pub fn shown(mut recs: Vec<Recommendation>) -> Vec<Recommendation> {
    recs.retain(|r| r.status != "dismissed" && (r.rules >= RULES || in_hand(&r.status)));
    recs.sort_by(|a, b| b.score.cmp(&a.score).then(b.created_at.cmp(&a.created_at)));
    recs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_files_that_run_in_the_app_count() {
        for f in [
            "package.json",
            "apps/web/package.json",
            "pnpm-lock.yaml",
            ".nvmrc",
            "sample.env",
            ".env.example",
            "apps/web/.eslintrc.cjs",
            "eslint.config.mjs",
            "vitest.config.ts",
            "apps/web/next.config.mjs",
            "tsconfig.json",
            "src/types/global.d.ts",
            "scripts/seed.ts",
            "monitoring/alerts/checkout-latency.ts",
            "server.js",
            "docs/setup.md",
            "README.md",
            "e2e/specs/checkout.txt",
            "src/app/globals.css",
            "src/styles/theme.scss",
            "src/app/checkout/page.test.tsx",
            "public/logo.svg",
            "src/components/Button.stories.tsx",
        ] {
            assert!(!is_runtime(f), "{f} should not count");
        }
        for f in [
            "src/app/checkout/page.tsx",
            "src/components/CartLine.tsx",
            "src/lib/prices.ts",
            "src/app/blog/page.mdx",
        ] {
            assert!(is_runtime(f), "{f} should count");
        }
    }

    #[test]
    fn pages_get_plain_names() {
        assert_eq!(page_name("/"), "Home page");
        assert_eq!(page_name("/account/reset-password"), "Reset password page");
        assert_eq!(page_name("/books/[id]"), "Book details page");
        assert_eq!(page_name("/categories/[slug]"), "Category details page");
        assert_eq!(page_name("/[id]"), "Details page");
        assert_eq!(page_name("/checkout"), "Checkout page");
    }

    #[test]
    fn risky_journeys_are_found_by_their_words() {
        assert_eq!(
            journey_of("src/features/checkout/Summary.tsx"),
            Some("checkout")
        );
        assert_eq!(journey_of("src/app/sign-in/page.tsx"), Some("sign-in"));
        assert_eq!(journey_of("/account/reset-password"), Some("password"));
        assert_eq!(journey_of("src/lib/prices.ts"), None);
        assert_eq!(journey_of("src/app/paypal-help/page.tsx"), None);
    }

    #[test]
    fn fix_titles_are_read() {
        assert!(is_fix_title("fix: coupon total rounds the wrong way"));
        assert!(is_fix_title("Checkout: fix the empty cart"));
        assert!(!is_fix_title("Add a gift message box"));
    }

    #[test]
    fn a_dismissed_suggestion_returns_only_on_new_evidence() {
        let mut old = Recommendation {
            id: "a".into(),
            rules: RULES,
            status: "open".into(),
            fingerprints: vec!["pr:1".into()],
            ..Default::default()
        };
        dismiss(&mut old);
        let same = Recommendation {
            status: "open".into(),
            ..old.clone()
        };
        let s = sync(std::slice::from_ref(&old), &[same]);
        assert!(s.put.iter().all(|r| r.status == "dismissed"));
        let more = Recommendation {
            status: "open".into(),
            fingerprints: vec!["pr:1".into(), "pr:2".into()],
            ..old.clone()
        };
        let s = sync(&[old], &[more]);
        assert_eq!(s.put[0].status, "open");
        assert!(s.put[0].reopened);
    }
}
