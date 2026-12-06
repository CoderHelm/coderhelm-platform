//! Whether a base branch that moved past an approved, green head can change
//! what that head builds.
//!
//! The head's checks ran on the base as it was then. Merging the base into
//! the branch restarts every check, and on a busy base the branch never
//! lands. Most of what moves on the base never meets the pull request's
//! change: the merged result builds exactly as the head did. Where the base's
//! new commits can meet it, the base is still merged in and CI runs on that
//! commit before any merge (`incidents::mz_merged_result_passes_before_merge`).
//!
//! [`judge`] reads the base's new files (the base at the pull request's merge
//! base, or the base it last merged in, to the base's tip) against:
//!
//! - the pull request's own files;
//! - its packages: a Cargo crate or npm package reaches it when one package
//!   builds with both (in either direction, so a base change in a package the
//!   pull request's package builds with, and one in a package that builds
//!   with the pull request's package, both count), from `Cargo.toml` path and
//!   workspace dependencies and `package.json` workspace dependencies. A file
//!   inside a package also belongs to the packages around it (their tests can
//!   read it), but not to the workspace root's own package. Where a workspace's
//!   manifests can't be read, or a pull request's file sits in no package,
//!   every base change in that workspace root counts;
//! - workspace-level files: a file in a workspace root that holds one of the
//!   pull request's packages but in none of its packages (the root manifest,
//!   `.config/`, lint settings);
//! - lockfiles, anywhere;
//! - the toolchain (`rust-toolchain*`, `.nvmrc`, `.tool-versions`, ...);
//! - CI config: `.github/` (but its docs and templates), and any file a
//!   workflow or action names by path.
//!
//! Anything it can't read counts as reaching the build.

use std::collections::{BTreeMap, BTreeSet};

use crate::clients::github::GitHubClient;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The shortest time between two of CoderHelm's merges of the base into the
/// same pull request: a base that keeps moving in what the pull request
/// builds with is brought in at most this often, so its checks finish
/// before they are restarted.
pub(crate) const BASE_MERGE_SETTLE_SECS: i64 = 15 * 60;

/// GitHub's compare lists at most this many files: a list this long may be
/// cut, so it is read as unknown.
const COMPARE_FILE_CAP: usize = 300;

/// More manifests than this and the package graph isn't read (unknown).
const MAX_MANIFESTS: usize = 200;

/// How one of the base's new files reaches the pull request's build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Reach {
    /// The pull request changed it too.
    OwnFile(String),
    /// It is in a package that one package builds with together with the
    /// pull request's change.
    Package {
        file: String,
        package: String,
    },
    /// Workspace-level: in the workspace root of the pull request's change,
    /// in none of its packages, or anywhere in it when its graph can't be
    /// read.
    Workspace {
        file: String,
        root: String,
    },
    Lockfile(String),
    Toolchain(String),
    CiConfig(String),
    /// The change itself couldn't be read.
    Unknown(String),
}

impl Reach {
    /// Plain words, for the gate's status line.
    pub(crate) fn words(&self) -> String {
        let root = |r: &str| {
            if r.is_empty() {
                "the repository root".to_string()
            } else {
                format!("`{r}`")
            }
        };
        match self {
            Reach::OwnFile(f) => format!("`{f}`, a file this pull request changes too"),
            Reach::Package { file, package } => {
                format!("`{file}`, in `{package}`, a package built together with this change")
            }
            Reach::Workspace { file, root: r } => {
                format!("`{file}`, workspace-level in {}", root(r))
            }
            Reach::Lockfile(f) => format!("`{f}`, a lockfile"),
            Reach::Toolchain(f) => format!("`{f}`, the toolchain"),
            Reach::CiConfig(f) => format!("`{f}`, CI config"),
            Reach::Unknown(why) => why.clone(),
        }
    }
}

/// What [`judge`] reads.
#[derive(Debug, Clone, Default)]
pub(crate) struct Inputs {
    /// The pull request's own files (since its merge base).
    pub pr_files: Vec<String>,
    /// The base's new files (its merge base to the base's tip).
    pub incoming: Vec<String>,
    /// Every `Cargo.toml`, `package.json` and `pnpm-workspace.yaml` of the
    /// merged result (path to content); `None` when they couldn't be read.
    pub manifests: Option<BTreeMap<String, String>>,
    /// The text of every workflow and action definition.
    pub ci_text: Vec<String>,
}

/// Pure: every way the base's new files reach the pull request's build.
/// Empty: none can, and the head's checks stand for the merged result.
pub(crate) fn judge(i: &Inputs) -> Vec<Reach> {
    if i.pr_files.len() >= COMPARE_FILE_CAP {
        return vec![Reach::Unknown(
            "this pull request's file list is too long to read whole".into(),
        )];
    }
    if i.incoming.len() >= COMPARE_FILE_CAP {
        return vec![Reach::Unknown(
            "the base's new file list is too long to read whole".into(),
        )];
    }
    let graph = i.manifests.as_ref().map(Graph::read);
    let own: BTreeSet<&str> = i.pr_files.iter().map(String::as_str).collect();
    // Workspace roots where the pull request's build can't be traced: its
    // graph didn't read, or one of its files sits in no package.
    let blind: BTreeSet<String> = match &graph {
        None => BTreeSet::from([String::new()]),
        Some(g) => i
            .pr_files
            .iter()
            .filter_map(|f| {
                let root = g.root_of(f);
                (g.unreadable_in(&root) || (g.packages_of(f).is_empty() && !inert(f)))
                    .then_some(root)
            })
            .collect(),
    };
    let pr_pkgs: BTreeSet<String> = graph
        .as_ref()
        .map(|g| i.pr_files.iter().flat_map(|f| g.packages_of(f)).collect())
        .unwrap_or_default();
    let pr_roots: BTreeSet<String> = graph
        .as_ref()
        .map(|g| pr_pkgs.iter().map(|p| g.root_of_dir(p)).collect())
        .unwrap_or_default();
    let mut out = Vec::new();
    for f in &i.incoming {
        let reach = if own.contains(f.as_str()) {
            Some(Reach::OwnFile(f.clone()))
        } else if lockfile(f) {
            Some(Reach::Lockfile(f.clone()))
        } else if toolchain(f) {
            Some(Reach::Toolchain(f.clone()))
        } else if ci_config(f, &i.ci_text) {
            Some(Reach::CiConfig(f.clone()))
        } else if let Some(root) = blind.iter().find(|r| under(f, r)) {
            Some(Reach::Workspace {
                file: f.clone(),
                root: root.clone(),
            })
        } else if let Some(g) = &graph {
            let theirs = g.packages_of(f);
            let together = theirs
                .iter()
                .find(|p| g.built_together(&pr_pkgs, p))
                .map(|package| Reach::Package {
                    file: f.clone(),
                    package: package.clone(),
                });
            // In no package, or only in a workspace root's own package (its
            // manifest, its engines): workspace-level.
            together.or_else(|| {
                theirs
                    .iter()
                    .all(|p| g.roots.contains(p))
                    .then(|| g.workspace_level(f, &pr_roots))
                    .flatten()
                    .map(|root| Reach::Workspace {
                        file: f.clone(),
                        root,
                    })
            })
        } else {
            None
        };
        out.extend(reach);
    }
    out
}

/// Pure: seconds left before CoderHelm merges the base into this pull
/// request again, `None` when it may now. `last` is when it last did.
pub(crate) fn settle_wait(last: Option<i64>, now: i64) -> Option<i64> {
    let since = now - last?;
    (0..BASE_MERGE_SETTLE_SECS)
        .contains(&since)
        .then(|| BASE_MERGE_SETTLE_SECS - since)
}

/// Is `f` at or under directory `dir` (`""` is the repository root)?
fn under(f: &str, dir: &str) -> bool {
    dir.is_empty() || f == dir || f.strip_prefix(dir).is_some_and(|r| r.starts_with('/'))
}

fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(d, _)| d)
}

fn base_name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, b)| b)
}

/// `rel` from directory `dir`, with `.` and `..` folded (`None` when it
/// leaves the repository).
fn join(dir: &str, rel: &str) -> Option<String> {
    let mut parts: Vec<&str> = dir.split('/').filter(|p| !p.is_empty()).collect();
    for p in rel.trim_end_matches('/').split('/') {
        match p {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            p => parts.push(p),
        }
    }
    Some(parts.join("/"))
}

/// A pull request file no build reads: prose and pictures.
fn inert(f: &str) -> bool {
    let name = base_name(f).to_ascii_lowercase();
    let ext = name.rsplit_once('.').map_or("", |(_, e)| e);
    matches!(
        ext,
        "md" | "mdx" | "txt" | "rst" | "png" | "jpg" | "jpeg" | "gif" | "svg" | "webp" | "ico"
    ) || matches!(name.as_str(), "license" | "notice" | "codeowners")
}

fn lockfile(f: &str) -> bool {
    matches!(
        base_name(f),
        "Cargo.lock"
            | "package-lock.json"
            | "npm-shrinkwrap.json"
            | "pnpm-lock.yaml"
            | "yarn.lock"
            | "bun.lock"
            | "bun.lockb"
            | "go.sum"
            | "poetry.lock"
            | "uv.lock"
            | "Pipfile.lock"
            | "Gemfile.lock"
            | "composer.lock"
            | "flake.lock"
            | "gradle.lockfile"
            | "packages.lock.json"
    )
}

fn toolchain(f: &str) -> bool {
    matches!(
        base_name(f),
        "rust-toolchain"
            | "rust-toolchain.toml"
            | ".nvmrc"
            | ".node-version"
            | ".tool-versions"
            | ".python-version"
            | ".ruby-version"
            | ".java-version"
            | ".go-version"
            | ".npmrc"
            | ".yarnrc"
            | ".yarnrc.yml"
            | "go.work"
    ) || parent(f) == ".cargo"
        || parent(f).ends_with("/.cargo")
}

/// `.github/` (but its docs, templates and code owners), or a file a
/// workflow or action names by its path.
fn ci_config(f: &str, ci_text: &[String]) -> bool {
    if let Some(rest) = f.strip_prefix(".github/") {
        let docs = inert(f)
            || rest.starts_with("ISSUE_TEMPLATE/")
            || rest.starts_with("DISCUSSION_TEMPLATE/")
            || base_name(f).starts_with("PULL_REQUEST_TEMPLATE")
            || matches!(
                rest,
                "dependabot.yml" | "dependabot.yaml" | "FUNDING.yml" | "release.yml"
            );
        return !docs;
    }
    ci_text.iter().any(|t| t.contains(f))
}

/// The workspaces and packages of the merged result, from its manifests.
#[derive(Debug, Default)]
struct Graph {
    /// Package directory to the package directories it builds with.
    deps: BTreeMap<String, BTreeSet<String>>,
    /// Workspace root directories.
    roots: BTreeSet<String>,
    /// Directories whose manifest couldn't be read.
    unreadable: BTreeSet<String>,
}

impl Graph {
    fn read(manifests: &BTreeMap<String, String>) -> Graph {
        let mut g = Graph::default();
        // npm names, Cargo workspace dependencies (root, name) to dirs, and
        // the dependencies named by name, resolved once all are read.
        let mut npm_names: BTreeMap<String, String> = BTreeMap::new();
        let mut ws_deps: BTreeMap<(String, String), String> = BTreeMap::new();
        let mut by_name: Vec<(String, String, bool)> = Vec::new();
        for (path, text) in manifests {
            let dir = parent(path).to_string();
            match base_name(path) {
                "Cargo.toml" => match text.parse::<toml::Table>() {
                    Ok(t) => {
                        if let Some(ws) = t.get("workspace").and_then(|w| w.as_table()) {
                            g.roots.insert(dir.clone());
                            for (name, spec) in ws
                                .get("dependencies")
                                .and_then(|d| d.as_table())
                                .into_iter()
                                .flatten()
                            {
                                if let Some(to) = spec
                                    .get("path")
                                    .and_then(|p| p.as_str())
                                    .and_then(|p| join(&dir, p))
                                {
                                    ws_deps.insert((dir.clone(), name.clone()), to);
                                }
                            }
                        }
                        if t.contains_key("package") {
                            let deps = g.deps.entry(dir.clone()).or_default();
                            for (name, spec) in cargo_deps(&t) {
                                if let Some(to) = spec
                                    .get("path")
                                    .and_then(|p| p.as_str())
                                    .and_then(|p| join(&dir, p))
                                {
                                    deps.insert(to);
                                } else if spec.get("workspace").and_then(|w| w.as_bool())
                                    == Some(true)
                                {
                                    by_name.push((dir.clone(), name, true));
                                }
                            }
                        }
                    }
                    Err(_) => {
                        g.unreadable.insert(dir);
                    }
                },
                "package.json" => match serde_json::from_str::<serde_json::Value>(text) {
                    Ok(v) if v.is_object() => {
                        if !v["workspaces"].is_null() {
                            g.roots.insert(dir.clone());
                        }
                        if let Some(name) = v["name"].as_str() {
                            npm_names.insert(name.to_string(), dir.clone());
                            let deps = g.deps.entry(dir.clone()).or_default();
                            for key in [
                                "dependencies",
                                "devDependencies",
                                "peerDependencies",
                                "optionalDependencies",
                            ] {
                                for (dep, spec) in v[key].as_object().into_iter().flatten() {
                                    let spec = spec.as_str().unwrap_or("");
                                    match spec
                                        .strip_prefix("file:")
                                        .or_else(|| spec.strip_prefix("link:"))
                                    {
                                        Some(p) => {
                                            deps.extend(join(&dir, p));
                                        }
                                        None => by_name.push((dir.clone(), dep.clone(), false)),
                                    }
                                }
                            }
                        }
                    }
                    _ => {
                        g.unreadable.insert(dir);
                    }
                },
                "pnpm-workspace.yaml" => {
                    g.roots.insert(dir);
                }
                _ => {}
            }
        }
        for (dir, name, cargo) in by_name {
            let to = if cargo {
                let root = g.root_of_dir(&dir);
                ws_deps.get(&(root, name)).cloned()
            } else {
                npm_names.get(&name).cloned()
            };
            if let Some(to) = to.filter(|t| *t != dir) {
                g.deps.entry(dir).or_default().insert(to);
            }
        }
        g
    }

    /// The packages a file belongs to: the package directories around it,
    /// but a workspace root's own package only for files in none of its
    /// members.
    fn packages_of(&self, f: &str) -> Vec<String> {
        let around: Vec<&String> = self
            .deps
            .keys()
            .filter(|d| under(f, d) && f != d.as_str())
            .collect();
        around
            .iter()
            .filter(|d| {
                !(self.roots.contains(d.as_str())
                    && around.iter().any(|o| o.len() > d.len() && under(o, d)))
            })
            .map(|d| d.to_string())
            .collect()
    }

    /// The deepest workspace root at or around a directory (`""` when none).
    fn root_of_dir(&self, dir: &str) -> String {
        self.roots
            .iter()
            .filter(|r| under(dir, r))
            .max_by_key(|r| r.len())
            .cloned()
            .unwrap_or_default()
    }

    fn root_of(&self, f: &str) -> String {
        self.root_of_dir(parent(f))
    }

    /// A manifest under this workspace root couldn't be read.
    fn unreadable_in(&self, root: &str) -> bool {
        self.unreadable.iter().any(|u| self.root_of_dir(u) == root)
    }

    /// A file in none of the packages: workspace-level when it sits in a
    /// workspace root that holds one of the pull request's packages.
    fn workspace_level(&self, f: &str, pr_roots: &BTreeSet<String>) -> Option<String> {
        let root = self.root_of(f);
        (self.roots.contains(&root) && pr_roots.contains(&root)).then_some(root)
    }

    /// Every package `pkg` builds with, itself included.
    fn closure(&self, pkg: &str) -> BTreeSet<String> {
        let mut seen = BTreeSet::new();
        let mut todo = vec![pkg.to_string()];
        while let Some(p) = todo.pop() {
            if seen.insert(p.clone()) {
                todo.extend(self.deps.get(&p).into_iter().flatten().cloned());
            }
        }
        seen
    }

    /// Does one package build with both one of `ours` and `theirs`?
    fn built_together(&self, ours: &BTreeSet<String>, theirs: &str) -> bool {
        self.deps.keys().any(|p| {
            let c = self.closure(p);
            c.contains(theirs) && ours.iter().any(|o| c.contains(o))
        })
    }
}

/// A crate's dependency tables: `[dependencies]`, `[dev-dependencies]`,
/// `[build-dependencies]` and their `[target.*]` forms, by name.
fn cargo_deps(t: &toml::Table) -> Vec<(String, toml::Table)> {
    let mut tables: Vec<&toml::Table> = Vec::new();
    let kinds = ["dependencies", "dev-dependencies", "build-dependencies"];
    for k in kinds {
        tables.extend(t.get(k).and_then(|v| v.as_table()));
    }
    for target in t
        .get("target")
        .and_then(|v| v.as_table())
        .into_iter()
        .flat_map(|t| t.values())
    {
        for k in kinds {
            tables.extend(target.get(k).and_then(|v| v.as_table()));
        }
    }
    tables
        .into_iter()
        .flat_map(|d| d.iter())
        .filter_map(|(name, spec)| Some((name.clone(), spec.as_table()?.clone())))
        .collect()
}

// ─── Reading it from GitHub ────────────────────────────────────────────────

/// The base's new commits, read against the head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Judged {
    /// The base's tip the judgment is of: a merge without bringing the base
    /// in is made only while the base is still exactly here.
    pub base_tip: String,
    pub reach: Vec<Reach>,
}

/// File names a compare lists: each file, and the name a renamed file had.
fn compare_files(cmp: &serde_json::Value) -> Vec<String> {
    let mut out = Vec::new();
    for f in cmp["files"].as_array().into_iter().flatten() {
        out.extend(f["filename"].as_str().map(str::to_string));
        out.extend(f["previous_filename"].as_str().map(str::to_string));
    }
    out
}

fn manifest(path: &str) -> bool {
    matches!(
        base_name(path),
        "Cargo.toml" | "package.json" | "pnpm-workspace.yaml"
    ) && !path.split('/').any(|p| p == "node_modules")
}

fn ci_definition(path: &str) -> bool {
    let yaml = path.ends_with(".yml") || path.ends_with(".yaml");
    yaml && (parent(path) == ".github/workflows"
        || (path.starts_with(".github/actions/")
            && matches!(base_name(path), "action.yml" | "action.yaml")))
}

/// Reads the base's new files since the head's merge base, and judges them
/// against the head (see the module). An error is never "can't reach": the
/// caller brings the base in.
pub(crate) async fn judge_base(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base: &str,
    head: &str,
) -> Result<Judged, BoxError> {
    let ours = github.get_diff(owner, repo, base, head).await?;
    let text = |p: &str| {
        ours.pointer(p)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let fork = text("/merge_base_commit/sha").ok_or("the compare has no merge base")?;
    let tip = text("/base_commit/sha").ok_or("the compare has no base commit")?;
    let pr_files = compare_files(&ours);
    let theirs = github.get_diff(owner, repo, &fork, &tip).await?;
    let incoming = compare_files(&theirs);
    if pr_files.len() >= COMPARE_FILE_CAP || incoming.len() >= COMPARE_FILE_CAP {
        let reach = judge(&Inputs {
            pr_files,
            incoming,
            ..Default::default()
        });
        return Ok(Judged {
            base_tip: tip,
            reach,
        });
    }
    let tree: Vec<String> = github
        .list_files_with_sizes(owner, repo, &tip)
        .await?
        .into_iter()
        .map(|(p, _)| p)
        .collect();
    let manifests = read_manifests(github, owner, repo, &tree, &pr_files, &tip, head).await;
    let mut ci_text = Vec::new();
    for path in tree.iter().filter(|p| ci_definition(p)) {
        ci_text.push(github.read_file(owner, repo, path, &tip).await?);
    }
    let reach = judge(&Inputs {
        pr_files,
        incoming,
        manifests,
        ci_text,
    });
    Ok(Judged {
        base_tip: tip,
        reach,
    })
}

/// The merged result's manifests: the base tip's, with the pull request's
/// own changed manifests read at its head. `None` when there are too many
/// or one can't be read.
async fn read_manifests(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    tree: &[String],
    pr_files: &[String],
    tip: &str,
    head: &str,
) -> Option<BTreeMap<String, String>> {
    let mut at: BTreeMap<&str, &str> = tree
        .iter()
        .filter(|p| manifest(p))
        .map(|p| (p.as_str(), tip))
        .collect();
    for p in pr_files.iter().filter(|p| manifest(p)) {
        at.insert(p.as_str(), head);
    }
    if at.len() > MAX_MANIFESTS {
        return None;
    }
    let reads = at.iter().map(|(path, r)| async move {
        (
            *path,
            github.read_file_if_exists(owner, repo, path, r).await,
        )
    });
    let mut out = BTreeMap::new();
    for (path, read) in futures::future::join_all(reads).await {
        match read {
            Ok(Some(text)) => {
                out.insert(path.to_string(), text);
            }
            // Deleted at the head: not in the merged result.
            Ok(None) => {}
            Err(_) => return None,
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// acme/web: a Cargo workspace in `services/` (crates `core`, `api` and
    /// `jobs`; `api` and `jobs` both build with `core`), an npm workspace in
    /// `web/` (`@acme/ui` and `@acme/site`, which builds with `@acme/ui`),
    /// and a fixture package inside `api`.
    fn manifests() -> BTreeMap<String, String> {
        let m = [
            (
                "services/Cargo.toml",
                "[workspace]\nmembers = [\"core\", \"api\", \"jobs\"]\n\n[workspace.dependencies]\ncore = { path = \"core\" }\nserde = \"1\"\n",
            ),
            (
                "services/core/Cargo.toml",
                "[package]\nname = \"core\"\n\n[dependencies]\nserde = { workspace = true }\n",
            ),
            (
                "services/api/Cargo.toml",
                "[package]\nname = \"api\"\n\n[dependencies]\ncore = { workspace = true }\n",
            ),
            (
                "services/jobs/Cargo.toml",
                "[package]\nname = \"jobs\"\n\n[dev-dependencies]\ncore = { path = \"../core\" }\n",
            ),
            (
                "services/api/fixtures/shop/package.json",
                r#"{"name": "shop-fixture", "private": true}"#,
            ),
            (
                "web/package.json",
                r#"{"name": "acme-web", "private": true, "workspaces": ["packages/*"], "engines": {"node": ">=20"}}"#,
            ),
            (
                "web/packages/ui/package.json",
                r#"{"name": "@acme/ui", "dependencies": {"react": "^19.0.0"}}"#,
            ),
            (
                "web/packages/site/package.json",
                r#"{"name": "@acme/site", "dependencies": {"@acme/ui": "workspace:*"}}"#,
            ),
            (
                "web/packages/docs/package.json",
                r#"{"name": "@acme/docs", "dependencies": {"react": "^19.0.0"}}"#,
            ),
        ];
        m.iter()
            .map(|(p, t)| (p.to_string(), t.to_string()))
            .collect()
    }

    const CI: &str = "jobs:\n  test:\n    steps:\n      - run: python3 tools/ci/check_links.py\n      - run: cargo test\n        working-directory: services\n";

    fn inputs(pr: &[&str], incoming: &[&str]) -> Inputs {
        Inputs {
            pr_files: pr.iter().map(|s| s.to_string()).collect(),
            incoming: incoming.iter().map(|s| s.to_string()).collect(),
            manifests: Some(manifests()),
            ci_text: vec![CI.to_string()],
        }
    }

    fn reaches(pr: &[&str], incoming: &[&str]) -> Vec<Reach> {
        judge(&inputs(pr, incoming))
    }

    #[test]
    fn the_pull_request_s_own_files_reach_it() {
        assert_eq!(
            reaches(
                &["services/api/src/refund.rs"],
                &["services/api/src/refund.rs"]
            ),
            vec![Reach::OwnFile("services/api/src/refund.rs".into())]
        );
    }

    #[test]
    fn a_package_built_together_with_the_change_reaches_it_in_either_direction() {
        // api builds with core: a base change in core reaches a change in api,
        let r = reaches(
            &["services/api/src/refund.rs"],
            &["services/core/src/invoice.rs"],
        );
        assert_eq!(
            r,
            vec![Reach::Package {
                file: "services/core/src/invoice.rs".into(),
                package: "services/core".into()
            }]
        );
        // and a base change in api reaches a change in core (api builds both).
        assert!(matches!(
            reaches(
                &["services/core/src/invoice.rs"],
                &["services/api/src/refund.rs"]
            )[..],
            [Reach::Package { .. }]
        ));
        // jobs builds with core through a plain path dependency.
        assert!(!reaches(
            &["services/core/src/invoice.rs"],
            &["services/jobs/src/nightly.rs"]
        )
        .is_empty());
        // The same in the npm workspace: site builds with @acme/ui.
        assert!(!reaches(
            &["web/packages/site/src/cart.tsx"],
            &["web/packages/ui/src/button.tsx"]
        )
        .is_empty());
        // A file in a package nested inside api belongs to api too.
        assert!(!reaches(
            &["services/api/src/refund.rs"],
            &["services/api/fixtures/shop/order.json"]
        )
        .is_empty());
    }

    #[test]
    fn packages_nothing_builds_together_never_reach_it() {
        // api and jobs both build with core, but nothing builds with both.
        assert!(reaches(
            &["services/api/src/refund.rs"],
            &["services/jobs/src/nightly.rs"]
        )
        .is_empty());
        // @acme/docs and @acme/site share no workspace package.
        assert!(reaches(
            &["web/packages/site/src/cart.tsx"],
            &["web/packages/docs/src/intro.tsx"]
        )
        .is_empty());
        // The Rust and npm workspaces never meet; prose never builds.
        assert!(reaches(
            &["services/api/src/refund.rs", "docs/refunds.md"],
            &[
                "web/packages/ui/src/button.tsx",
                "README.md",
                "docs/billing.md"
            ]
        )
        .is_empty());
    }

    #[test]
    fn workspace_level_files_reach_the_workspace_s_packages_only() {
        // The Cargo workspace's root manifest and its nextest config.
        assert!(matches!(
            reaches(&["services/api/src/refund.rs"], &["services/Cargo.toml"])[..],
            [Reach::Workspace { .. }]
        ));
        assert!(!reaches(
            &["services/api/src/refund.rs"],
            &["services/.config/nextest.toml"]
        )
        .is_empty());
        // The npm root (its engines) reaches the npm packages, not the crates.
        assert!(!reaches(&["web/packages/ui/src/button.tsx"], &["web/package.json"]).is_empty());
        assert!(reaches(&["services/api/src/refund.rs"], &["web/package.json"]).is_empty());
    }

    #[test]
    fn lockfiles_toolchain_and_ci_config_always_reach_it() {
        let pr = ["services/api/src/refund.rs"];
        assert_eq!(
            reaches(&pr, &["web/package-lock.json"]),
            vec![Reach::Lockfile("web/package-lock.json".into())]
        );
        assert_eq!(
            reaches(&pr, &["services/Cargo.lock"]),
            vec![Reach::Lockfile("services/Cargo.lock".into())]
        );
        assert_eq!(
            reaches(&pr, &["rust-toolchain.toml"]),
            vec![Reach::Toolchain("rust-toolchain.toml".into())]
        );
        assert_eq!(
            reaches(&pr, &["web/.nvmrc"]),
            vec![Reach::Toolchain("web/.nvmrc".into())]
        );
        assert_eq!(
            reaches(&pr, &[".github/workflows/ci.yml"]),
            vec![Reach::CiConfig(".github/workflows/ci.yml".into())]
        );
        // A script a workflow calls, by its path.
        assert_eq!(
            reaches(&pr, &["tools/ci/check_links.py"]),
            vec![Reach::CiConfig("tools/ci/check_links.py".into())]
        );
        // .github's own docs and templates build nothing.
        assert!(reaches(
            &pr,
            &[".github/ISSUE_TEMPLATE/bug.md", ".github/CODEOWNERS"]
        )
        .is_empty());
    }

    #[test]
    fn what_can_t_be_traced_counts() {
        // No manifests read: every base change counts.
        let mut i = inputs(
            &["services/api/src/refund.rs"],
            &["web/packages/docs/src/intro.tsx"],
        );
        i.manifests = None;
        assert!(matches!(judge(&i)[..], [Reach::Workspace { .. }]));
        // One unreadable manifest in the change's workspace: that workspace
        // counts, the other doesn't.
        let mut m = manifests();
        m.insert("services/jobs/Cargo.toml".into(), "[package\nname =".into());
        let mut i = inputs(
            &["services/api/src/refund.rs"],
            &["services/jobs/src/nightly.rs"],
        );
        i.manifests = Some(m.clone());
        assert!(matches!(judge(&i)[..], [Reach::Workspace { .. }]));
        let mut i = inputs(
            &["services/api/src/refund.rs"],
            &["web/packages/docs/src/intro.tsx"],
        );
        i.manifests = Some(m);
        assert!(judge(&i).is_empty());
        // A pull request's code in no package: its whole root counts.
        assert!(!reaches(&["scripts/deploy.py"], &["web/packages/docs/src/intro.tsx"]).is_empty());
        // File lists GitHub may have cut.
        let many: Vec<String> = (0..COMPARE_FILE_CAP)
            .map(|n| format!("web/f{n}.ts"))
            .collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        assert!(matches!(
            reaches(&["services/api/src/refund.rs"], &many)[..],
            [Reach::Unknown(_)]
        ));
    }

    #[test]
    fn the_base_comes_in_at_most_once_a_settle_window() {
        let t0 = 1_000_000;
        assert_eq!(settle_wait(None, t0), None);
        assert_eq!(
            settle_wait(Some(t0), t0 + 60),
            Some(BASE_MERGE_SETTLE_SECS - 60)
        );
        assert_eq!(settle_wait(Some(t0), t0 + BASE_MERGE_SETTLE_SECS), None);
        // A clock that reads earlier than the last merge never holds it.
        assert_eq!(settle_wait(Some(t0), t0 - 5), None);
    }

    #[test]
    fn paths_fold_and_reads_name_their_reason() {
        assert_eq!(
            join("services/jobs", "../core").as_deref(),
            Some("services/core")
        );
        assert_eq!(join("", "../x"), None);
        assert!(under("services/api/src/a.rs", "services/api"));
        assert!(!under("services/apiary/a.rs", "services/api"));
        assert!(Reach::Lockfile("Cargo.lock".into())
            .words()
            .contains("lockfile"));
        let cmp = serde_json::json!({"files": [
            {"filename": "a/new.rs", "previous_filename": "a/old.rs"},
            {"filename": "b.rs"}
        ]});
        assert_eq!(compare_files(&cmp), vec!["a/new.rs", "a/old.rs", "b.rs"]);
        assert!(manifest("web/packages/ui/package.json"));
        assert!(!manifest("web/node_modules/react/package.json"));
        assert!(ci_definition(".github/workflows/ci.yml"));
        assert!(ci_definition(".github/actions/setup/action.yml"));
        assert!(!ci_definition(".github/dependabot.yml"));
    }
}
