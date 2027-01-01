//! Generated files are regenerated before the pull request opens.
//!
//! A pull request in a web repository changed its CMS schema files but not the
//! types generated from them; the repository has a type generation script,
//! and the reviewer had to point out the missing typegen. Generated output is
//! part of a complete change.
//!
//! This module finds the generators a repository uses ([`detect`]): package
//! scripts named like typegen/codegen/generate, Sanity typegen config, GraphQL
//! codegen config, OpenAPI client generators, Prisma, protobuf (buf), and any
//! rule the repository documents ("regenerate after changing X" in AGENTS.md
//! or CONTRIBUTING). Each comes with the inputs it reads and, where known, the
//! files it writes (globs). When the diff touches a generator's inputs, the
//! generator runs in the sandbox and its output is committed with the change
//! ([`after_step`]: the worker runs it right after the implement work, never
//! waiting for the coder to call run_codegen). Before the pull request opens,
//! [`gate`] verifies: a generator whose inputs changed while its outputs did
//! not (or whose run still changes tracked files) blocks it with a plain
//! reason, after one fix round. A step without time for a sandbox build never
//! fails the run: the gate says [`GateStop::NeedsTime`] and the run continues
//! in a fresh step at this gate.

use std::collections::HashMap;

use tracing::{info, warn};

use common::stop_rules::tooling::{self, ToolingFailure};

use crate::clients::github::{FileOp, GitHubClient};
use crate::clients::sandbox::{CodegenOutcome, EgressBlocks};
use crate::passes::plan_coverage::Work;

/// The tool a generator runs (a package script counts as the tool it runs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenKind {
    Sanity,
    GraphqlCodegen,
    Prisma,
    OpenApi,
    Protobuf,
    /// A rule the repository's docs state.
    Documented,
    /// A lockfile, written by the repository's own package manager (a
    /// security fix run's: `common::upgrade_notes::lock_tools`).
    Lockfile,
}

/// One generator, the files it reads and the files it writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generator {
    pub kind: GenKind,
    /// How a person reads it (`npm run typegen`, `graphql-codegen`).
    pub name: String,
    /// The command that regenerates, run from the repository root after the
    /// dependencies are installed.
    pub command: String,
    /// Globs of the files it reads.
    pub inputs: Vec<String>,
    /// Globs of the files it writes (empty when unknown).
    pub outputs: Vec<String>,
}

// ── Globs ─────────────────────────────────────────────────────────────────

fn expand_braces(p: &str) -> Vec<String> {
    let (Some(open), Some(close)) = (p.find('{'), p.find('}')) else {
        return vec![p.to_string()];
    };
    if close < open {
        return vec![p.to_string()];
    }
    let (head, rest) = (&p[..open], &p[close + 1..]);
    p[open + 1..close]
        .split(',')
        .flat_map(|alt| expand_braces(&format!("{head}{alt}{rest}")))
        .collect()
}

fn seg_match(pat: &[char], s: &[char]) -> bool {
    match (pat.first(), s.first()) {
        (None, None) => true,
        (Some('*'), _) => seg_match(&pat[1..], s) || (!s.is_empty() && seg_match(pat, &s[1..])),
        (Some('?'), Some(_)) => seg_match(&pat[1..], &s[1..]),
        (Some(a), Some(b)) if a == b => seg_match(&pat[1..], &s[1..]),
        _ => false,
    }
}

fn parts_match(pat: &[&str], path: &[&str]) -> bool {
    match pat.first() {
        None => path.is_empty(),
        Some(&"**") => (0..=path.len()).any(|i| parts_match(&pat[1..], &path[i..])),
        Some(p) => {
            !path.is_empty()
                && seg_match(
                    &p.chars().collect::<Vec<_>>(),
                    &path[0].chars().collect::<Vec<_>>(),
                )
                && parts_match(&pat[1..], &path[1..])
        }
    }
}

/// A path (or glob) from the repository root in one spelling: `.` and
/// empty segments dropped and `..` resolved, so a generator run from
/// `apps/studio` writing `../web/src/lib/sanity/sanity.types.ts` names
/// `apps/web/src/lib/sanity/sanity.types.ts`, the path the diff, the plan
/// and the scope use. A trailing `/` (a directory) is kept.
pub fn normalize_path(p: &str) -> String {
    let p = p.trim();
    let mut out: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if out.last().is_some_and(|l| *l != "..") {
                    out.pop();
                } else {
                    out.push("..");
                }
            }
            s => out.push(s),
        }
    }
    let mut joined = out.join("/");
    if p.ends_with('/') && !joined.is_empty() {
        joined.push('/');
    }
    joined
}

fn clean(p: &str) -> String {
    normalize_path(p)
}

/// Whether `path` matches the glob (`**`, `*`, `?`, `{a,b}`). A pattern that
/// names a directory (ends in `/`) matches everything under it.
pub fn glob_match(pattern: &str, path: &str) -> bool {
    let path = clean(path);
    expand_braces(&clean(pattern)).iter().any(|p| {
        let p = if p.ends_with('/') {
            format!("{p}**")
        } else {
            p.clone()
        };
        let pat: Vec<&str> = p.split('/').filter(|s| !s.is_empty()).collect();
        let parts: Vec<&str> = path.split('/').collect();
        parts_match(&pat, &parts)
    })
}

fn any_match(globs: &[String], path: &str) -> bool {
    globs.iter().any(|g| glob_match(g, path))
}

/// A glob relative to `dir` (a nested package's directory), as a path from
/// the repository root.
fn under(dir: &str, glob: &str) -> String {
    if dir.is_empty() {
        clean(glob)
    } else {
        // Joined before normalizing: `../web/x.ts` from `apps/studio` is
        // `apps/web/x.ts`.
        clean(&format!("{dir}/{}", glob.trim()))
    }
}

// ── What the repository holds ───────────────────────────────────────────────

/// The repository's file list and the text of the files detection reads.
#[derive(Debug, Clone, Default)]
pub struct RepoFiles {
    pub tree: Vec<String>,
    pub files: HashMap<String, String>,
}

const CODEGEN_CONFIGS: &[&str] = &[
    "codegen.yml",
    "codegen.yaml",
    "codegen.ts",
    "codegen.js",
    "codegen.json",
    ".graphqlrc.yml",
    ".graphqlrc.yaml",
];
const DOC_FILES: &[&str] = &[
    "AGENTS.md",
    "CLAUDE.md",
    "CONTRIBUTING.md",
    ".github/CONTRIBUTING.md",
    "docs/CONTRIBUTING.md",
];

fn base_name(p: &str) -> &str {
    p.rsplit('/').next().unwrap_or(p)
}

fn dir_of(p: &str) -> &str {
    p.rsplit_once('/').map(|(d, _)| d).unwrap_or("")
}

/// The files of `tree` detection reads: package manifests (not under
/// node_modules, at most three folders deep), generator configs and the
/// contribution docs.
pub fn candidate_files(tree: &[String]) -> Vec<String> {
    tree.iter()
        .filter(|p| !p.contains("node_modules/") && p.matches('/').count() <= 3)
        .filter(|p| {
            let b = base_name(p);
            b == "package.json"
                || b == "sanity-typegen.json"
                || b == "schema.prisma"
                || b == "buf.gen.yaml"
                || b == "openapitools.json"
                || b.starts_with("sanity.cli.")
                || b.starts_with("sanity.config.")
                || CODEGEN_CONFIGS.contains(&b)
                || DOC_FILES.contains(&p.as_str())
        })
        .cloned()
        .collect()
}

// ── Config readers (no YAML/TS parser: the few keys these configs use) ──────

fn indent(line: &str) -> usize {
    line.len() - line.trim_start().len()
}

fn unquote(s: &str) -> String {
    s.trim()
        .trim_end_matches(',')
        .trim()
        .trim_matches(|c| c == '\'' || c == '"' || c == '`')
        .to_string()
}

/// The quoted strings in `text`.
fn quoted(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur: Option<(char, String)> = None;
    for c in text.chars() {
        match &mut cur {
            Some((q, s)) if c == *q => {
                out.push(std::mem::take(s));
                cur = None;
            }
            Some((_, s)) => s.push(c),
            None if matches!(c, '\'' | '"' | '`') => cur = Some((c, String::new())),
            None => {}
        }
    }
    out
}

/// The text of `key`'s value: what follows `key:` on its line and every more
/// indented line after it.
fn section<'a>(text: &'a str, key: &str) -> Option<Vec<&'a str>> {
    let lines: Vec<&str> = text.lines().collect();
    for (i, line) in lines.iter().enumerate() {
        let t = line.trim_start();
        let t = t.trim_start_matches(['\'', '"']);
        let Some(rest) = t.strip_prefix(key) else {
            continue;
        };
        let rest = rest.trim_start_matches(['\'', '"']);
        let Some(rest) = rest.strip_prefix(':') else {
            continue;
        };
        let ind = indent(line);
        let mut out = vec![rest];
        for l in &lines[i + 1..] {
            if l.trim().is_empty() {
                continue;
            }
            if indent(l) <= ind && !l.trim_start().starts_with(['-', ']', '}']) {
                break;
            }
            if indent(l) <= ind && l.trim_start().starts_with(['}', ']']) {
                break;
            }
            out.push(l);
        }
        return Some(out);
    }
    None
}

/// The values of a key that holds a path or a list of paths (YAML inline,
/// YAML list, or a JS/JSON string or array).
fn values(text: &str, key: &str) -> Vec<String> {
    let Some(sec) = section(text, key) else {
        return Vec::new();
    };
    let joined = sec.join("\n");
    let mut out = quoted(&joined);
    if out.is_empty() {
        let first = unquote(sec[0]);
        if !first.is_empty() && !first.starts_with(['[', '{']) {
            out.push(first);
        }
        for l in &sec[1..] {
            if let Some(v) = l.trim_start().strip_prefix("- ") {
                out.push(unquote(v));
            }
        }
    }
    out.into_iter()
        .filter(|v| !v.is_empty() && !v.contains("://") && !v.contains(' '))
        .collect()
}

/// The first-level keys under `key` (codegen's `generates:` map).
fn child_keys(text: &str, key: &str) -> Vec<String> {
    let Some(sec) = section(text, key) else {
        return Vec::new();
    };
    let child_indent = sec[1..].iter().map(|l| indent(l)).min();
    let mut out = Vec::new();
    for l in &sec[1..] {
        if Some(indent(l)) != child_indent {
            continue;
        }
        let t = l.trim();
        let k = if t.starts_with(['\'', '"', '`']) {
            quoted(t).into_iter().next()
        } else {
            t.split_once(':').map(|(k, _)| k.trim().to_string())
        };
        if let Some(k) = k.filter(|k| !k.is_empty() && (k.contains('/') || k.contains('.'))) {
            out.push(k);
        }
    }
    out
}

// ── Detection ─────────────────────────────────────────────────────────────

/// Script names that regenerate something.
fn is_generator_script(name: &str) -> bool {
    let n = name.to_lowercase();
    matches!(
        n.as_str(),
        "typegen"
            | "codegen"
            | "generate"
            | "gen"
            | "gen:types"
            | "generate:types"
            | "types:generate"
    ) || n.contains("typegen")
        || n.contains("codegen")
        || n.starts_with("generate:")
        || n.starts_with("gen:")
        || n.ends_with(":generate")
        || n.ends_with(":codegen")
}

fn sanity_globs(dir: &str, files: &HashMap<String, String>) -> (Vec<String>, Vec<String>) {
    let cfg = files.get(&under(dir, "sanity-typegen.json"));
    let mut inputs: Vec<String> = [
        "**/schemaTypes/**",
        "**/schemas/**",
        "**/schema/**",
        "**/sanity.config.*",
    ]
    .iter()
    .map(|g| under(dir, g))
    .collect();
    let mut outputs = vec![under(dir, "**/sanity.types.ts")];
    // Newer setups keep the typegen settings in the CLI config
    // (`typegen: { generates: './src/sanity.types.ts' }`).
    let cli = files
        .iter()
        .filter(|(p, _)| dir_of(p) == dir && base_name(p).starts_with("sanity.cli."))
        .map(|(_, t)| t);
    for text in cli {
        let gen = values(text, "generates");
        if !gen.is_empty() {
            outputs = gen.iter().map(|g| under(dir, g)).collect();
        }
        for p in values(text, "path") {
            inputs.push(under(dir, &p));
        }
    }
    if let Some(v) = cfg.and_then(|c| serde_json::from_str::<serde_json::Value>(c).ok()) {
        if let Some(p) = v["path"].as_str() {
            inputs.push(under(dir, p));
        }
        if let Some(g) = v["generates"].as_str() {
            outputs = vec![under(dir, g)];
        }
        if let Some(s) = v["schema"].as_str() {
            outputs.push(under(dir, s));
        }
    }
    (inputs, outputs)
}

fn codegen_globs(path: &str, text: &str) -> (Vec<String>, Vec<String>) {
    let dir = dir_of(path);
    let mut inputs: Vec<String> = values(text, "schema")
        .iter()
        .chain(values(text, "documents").iter())
        .map(|g| under(dir, g))
        .collect();
    inputs.push(path.to_string());
    let outputs = child_keys(text, "generates")
        .iter()
        .map(|g| under(dir, g))
        .collect();
    (inputs, outputs)
}

fn prisma_globs(dir: &str, tree: &[String]) -> (Vec<String>, Vec<String>) {
    let schemas: Vec<String> = tree
        .iter()
        .filter(|p| base_name(p) == "schema.prisma" && (dir.is_empty() || p.starts_with(dir)))
        .cloned()
        .collect();
    let inputs = if schemas.is_empty() {
        vec![under(dir, "**/schema.prisma")]
    } else {
        schemas
    };
    (inputs, Vec::new())
}

/// Paths an OpenAPI generator's command names: its spec (input) and the
/// file or folder after `-o`/`--output` (output).
fn openapi_globs(dir: &str, cmd: &str) -> (Vec<String>, Vec<String>) {
    let words: Vec<&str> = cmd.split_whitespace().collect();
    let mut inputs = Vec::new();
    let mut outputs = Vec::new();
    for (i, w) in words.iter().enumerate() {
        let w = unquote(w);
        let prev = if i > 0 { words[i - 1] } else { "" };
        if matches!(prev, "-o" | "--output" | "--out" | "-O") {
            outputs.push(under(dir, &w));
        } else if (w.ends_with(".yaml") || w.ends_with(".yml") || w.ends_with(".json"))
            && !w.contains("://")
        {
            inputs.push(under(dir, &w));
        }
    }
    (inputs, outputs)
}

/// The inputs and outputs a script's command points to, by the tool it runs.
fn script_globs(
    dir: &str,
    cmd: &str,
    repo: &RepoFiles,
) -> Option<(GenKind, Vec<String>, Vec<String>)> {
    let c = cmd.to_lowercase();
    if c.contains("sanity") && (c.contains("typegen") || c.contains("schema extract")) {
        let (i, o) = sanity_globs(dir, &repo.files);
        return Some((GenKind::Sanity, i, o));
    }
    if c.contains("graphql-codegen") || c.contains("gql-gen") {
        let cfg = CODEGEN_CONFIGS
            .iter()
            .map(|n| under(dir, n))
            .find(|p| repo.files.contains_key(p))?;
        let (i, o) = codegen_globs(&cfg, &repo.files[&cfg]);
        return Some((GenKind::GraphqlCodegen, i, o));
    }
    if c.contains("prisma generate") {
        let (i, o) = prisma_globs(dir, &repo.tree);
        return Some((GenKind::Prisma, i, o));
    }
    if c.contains("openapi") || c.contains("orval") || c.contains("swagger") {
        let (i, o) = openapi_globs(dir, cmd);
        return (!i.is_empty()).then_some((GenKind::OpenApi, i, o));
    }
    if c.contains("buf generate") || c.contains("protoc") {
        return Some((
            GenKind::Protobuf,
            vec![under(dir, "**/*.proto")],
            Vec::new(),
        ));
    }
    None
}

/// A rule the docs state: a line that says to regenerate (or run a command)
/// after changing something, with the command and the paths in backticks.
fn documented(doc: &str) -> Vec<Generator> {
    let mut out = Vec::new();
    for line in doc.lines() {
        let l = line.to_lowercase();
        let says = l.contains("regenerat")
            || ((l.contains("run ") || l.contains("re-run"))
                && (l.contains("after")
                    || l.contains("whenever")
                    || l.contains("when you change")));
        if !says {
            continue;
        }
        let ticks: Vec<String> = line
            .split('`')
            .enumerate()
            .filter(|(i, _)| i % 2 == 1)
            .map(|(_, t)| t.trim().to_string())
            .collect();
        let starts = [
            "npm ",
            "pnpm ",
            "yarn ",
            "npx ",
            "bun ",
            "make ",
            "buf ",
            "go generate",
            "just ",
        ];
        let Some(command) = ticks
            .iter()
            .find(|t| starts.iter().any(|s| t.starts_with(s)))
            .cloned()
        else {
            continue;
        };
        let inputs: Vec<String> = ticks
            .iter()
            .filter(|t| **t != command && !t.contains(' ') && (t.contains('/') || t.contains('*')))
            .map(|t| clean(t))
            .collect();
        if !inputs.is_empty() {
            out.push(Generator {
                kind: GenKind::Documented,
                name: command.clone(),
                command,
                inputs,
                outputs: Vec::new(),
            });
        }
    }
    out
}

/// The package manager's install and run words for the repository.
fn package_manager(tree: &[String]) -> (&'static str, &'static str) {
    if tree.iter().any(|p| p == "pnpm-lock.yaml") {
        (
            "corepack enable && pnpm install --frozen-lockfile",
            "pnpm run",
        )
    } else if tree.iter().any(|p| p == "yarn.lock") {
        ("corepack enable && yarn install --frozen-lockfile", "yarn")
    } else if tree.iter().any(|p| p == "bun.lockb" || p == "bun.lock") {
        ("bun install --frozen-lockfile", "bun run")
    } else {
        ("npm ci --no-audit --no-fund", "npm run")
    }
}

/// The repository's generators, scripts first; a config a script already
/// runs is not counted twice.
pub fn detect(repo: &RepoFiles) -> Vec<Generator> {
    let (_, run) = package_manager(&repo.tree);
    let mut out: Vec<Generator> = Vec::new();
    let mut manifests: Vec<&String> = repo
        .files
        .keys()
        .filter(|p| base_name(p) == "package.json")
        .collect();
    manifests.sort();
    for path in manifests {
        let Ok(pkg) = serde_json::from_str::<serde_json::Value>(&repo.files[path]) else {
            continue;
        };
        let dir = dir_of(path);
        let Some(scripts) = pkg["scripts"].as_object() else {
            continue;
        };
        let mut names: Vec<&String> = scripts.keys().collect();
        names.sort();
        for name in names {
            if !is_generator_script(name) {
                continue;
            }
            let cmd = scripts[name].as_str().unwrap_or("");
            let Some((kind, inputs, outputs)) = script_globs(dir, cmd, repo) else {
                continue;
            };
            let command = if dir.is_empty() {
                format!("{run} {name}")
            } else {
                format!("cd {dir} && {run} {name}")
            };
            // The kind is the tool the script runs, so its config isn't
            // counted again below.
            out.push(Generator {
                kind,
                name: command.clone(),
                command,
                inputs,
                outputs,
            });
        }
    }
    let covered = |out: &[Generator], kind: GenKind| out.iter().any(|g| g.kind == kind);
    let mut configs: Vec<&String> = repo.files.keys().collect();
    configs.sort();
    for path in configs {
        let dir = dir_of(path);
        let text = &repo.files[path];
        let b = base_name(path);
        if CODEGEN_CONFIGS.contains(&b) && !covered(&out, GenKind::GraphqlCodegen) {
            let (inputs, outputs) = codegen_globs(path, text);
            out.push(Generator {
                kind: GenKind::GraphqlCodegen,
                name: "graphql-codegen".into(),
                command: format!("npx graphql-codegen --config {path}"),
                inputs,
                outputs,
            });
        } else if b == "sanity-typegen.json" && !covered(&out, GenKind::Sanity) {
            let (inputs, outputs) = sanity_globs(dir, &repo.files);
            out.push(Generator {
                kind: GenKind::Sanity,
                name: "sanity typegen".into(),
                command: if dir.is_empty() {
                    "npx sanity schema extract && npx sanity typegen generate".into()
                } else {
                    format!("cd {dir} && npx sanity schema extract && npx sanity typegen generate")
                },
                inputs,
                outputs,
            });
        } else if b == "schema.prisma" && !covered(&out, GenKind::Prisma) {
            out.push(Generator {
                kind: GenKind::Prisma,
                name: "prisma generate".into(),
                command: format!("npx prisma generate --schema {path}"),
                inputs: vec![path.clone()],
                outputs: Vec::new(),
            });
        } else if b == "buf.gen.yaml" && !covered(&out, GenKind::Protobuf) {
            out.push(Generator {
                kind: GenKind::Protobuf,
                name: "buf generate".into(),
                command: if dir.is_empty() {
                    "npx --yes @bufbuild/buf generate".into()
                } else {
                    format!("cd {dir} && npx --yes @bufbuild/buf generate")
                },
                inputs: vec![under(dir, "**/*.proto")],
                outputs: child_keys(text, "plugins")
                    .into_iter()
                    .chain(values(text, "out"))
                    .map(|o| under(dir, &format!("{}/", o.trim_end_matches('/'))))
                    .collect(),
            });
        } else if DOC_FILES.contains(&path.as_str()) {
            for g in documented(text) {
                if !out.iter().any(|o| o.command == g.command) {
                    out.push(g);
                }
            }
        }
    }
    out
}

/// The lockfiles' own generators: each lockfile, its package manager's
/// command, and the manifests it reads. A manifest change writes the
/// lockfile again, and so does a lockfile changed by hand (the manager's
/// output replaces it).
pub fn lockfile_generators(tree: &[String]) -> Vec<Generator> {
    common::upgrade_notes::lock_tools(tree)
        .into_iter()
        .map(|t| Generator {
            kind: GenKind::Lockfile,
            name: format!("{} lockfile `{}`", t.manager, t.lockfile),
            command: t.command,
            inputs: t.inputs,
            outputs: vec![t.lockfile],
        })
        .collect()
}

/// Every tool of the repository that writes files: its lockfiles' package
/// managers ([`lockfile_generators`]) and its own generators ([`detect`]).
pub fn tools_in(repo: &RepoFiles) -> Vec<Generator> {
    let mut out = lockfile_generators(&repo.tree);
    out.extend(detect(repo));
    out
}

/// The tool that writes `path`, when one of `tools` names it among its
/// outputs ([`names_output`]). Such a file is its tool's to write: two
/// versions of it are never merged line by line, and no model is asked
/// about it.
pub fn writer_of<'a>(tools: &'a [Generator], path: &str) -> Option<&'a Generator> {
    tools.iter().find(|g| names_output(g, path))
}

/// Whether `g` names `path` among the files it writes: an output that is a
/// file (`src/lib/sanity.types.ts`, `**/sanity.types.ts`, a lockfile), never
/// one that is only a folder (`src/gql/`, a buf `out`) or a wildcard for the
/// file's name. A person's file can sit in a generator's folder
/// (graphql-codegen's `near-operation-file` preset writes beside the
/// operations), and a merge that took the base's version of it for a tool
/// that never writes it would drop the branch's work.
pub fn names_output(g: &Generator, path: &str) -> bool {
    g.outputs
        .iter()
        .any(|o| names_a_file(o) && glob_match(o, path))
}

/// An output glob whose last part is a file's own name.
fn names_a_file(glob: &str) -> bool {
    let g = glob.trim();
    let name = g.rsplit('/').next().unwrap_or(g);
    !name.is_empty() && !name.contains(['*', '?'])
}

/// The changed files a lockfile generator answers to: a manifest it reads
/// (a `!dir/**` input leaves a nested lockfile's folder out), or the
/// lockfile itself, edited by hand.
pub fn lockfile_hits(g: &Generator, changed: &[String]) -> Vec<String> {
    let (skip, read): (Vec<String>, Vec<String>) =
        g.inputs.iter().cloned().partition(|i| i.starts_with('!'));
    let skip: Vec<String> = skip
        .iter()
        .map(|s| s.trim_start_matches('!').to_string())
        .collect();
    changed
        .iter()
        .filter(|c| any_match(&g.outputs, c) || (any_match(&read, c) && !any_match(&skip, c)))
        .cloned()
        .collect()
}

/// The full command for the sandbox: install, then the generator.
pub fn sandbox_command(tree: &[String], g: &Generator) -> String {
    // A lockfile's command writes the lockfile itself: a frozen install
    // before it would fail on the very change it answers.
    if g.kind == GenKind::Lockfile {
        return g.command.clone();
    }
    let (install, _) = package_manager(tree);
    let needs_node = g.command.starts_with("npm ")
        || g.command.starts_with("pnpm ")
        || g.command.starts_with("yarn")
        || g.command.starts_with("bun ")
        || g.command.starts_with("npx ")
        || g.command.contains("&& npx ")
        || g.command.contains("&& npm ")
        || g.command.contains("&& pnpm ")
        || g.command.contains("&& yarn");
    if needs_node && tree.iter().any(|p| p == "package.json") {
        format!("{install} && {}", g.command)
    } else {
        g.command.clone()
    }
}

/// One command that runs every generator the repository has, for the
/// coder's run_codegen tool: dependencies installed once, then each
/// generator in its own subshell from the repository root. `None` when it
/// has none.
pub fn all_command(repo: &RepoFiles) -> Option<String> {
    let gens = detect(repo);
    if gens.is_empty() {
        return None;
    }
    let (install, _) = package_manager(&repo.tree);
    let runs: Vec<String> = gens.iter().map(|g| format!("({})", g.command)).collect();
    let node = gens
        .iter()
        .any(|g| sandbox_command(&repo.tree, g) != g.command);
    Some(if node {
        format!("{install} && {}", runs.join(" && "))
    } else {
        runs.join(" && ")
    })
}

// ── Network: the hosts a generator must reach ───────────────────────────────

/// The host of an `http(s)://` URL, lowercased, when it is a plain public
/// domain (not localhost, not an IP address, no template placeholder).
fn url_host(url: &str) -> Option<String> {
    let lower = url.to_ascii_lowercase();
    let at = lower
        .find("https://")
        .map(|i| i + "https://".len())
        .or_else(|| lower.find("http://").map(|i| i + "http://".len()))?;
    // A templated subdomain (`https://${projectId}.api.example.io/...`):
    // the fixed domain after it covers every value.
    let mut rest = &lower[at..];
    if rest.starts_with("${") || rest.starts_with("{{") {
        let close = rest.find('}')?;
        rest = rest[close..].trim_start_matches('}').strip_prefix('.')?;
    }
    let authority: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '@' | ':' | '_'))
        .collect();
    let host = authority.rsplit('@').next()?;
    let host = host.split(':').next()?.trim_end_matches('.').to_string();
    let numeric = host.chars().all(|c| c.is_ascii_digit() || c == '.');
    (common::agent_policy::sandbox::valid_domain(&host) && !numeric && !host.starts_with("*."))
        .then_some(host)
}

/// Every `http(s)://` host a text names.
fn url_hosts(text: &str) -> Vec<String> {
    text.split(|c: char| c.is_whitespace() || matches!(c, '`' | '<' | '>' | '[' | ']'))
        .filter(|w| w.contains("://"))
        .filter_map(url_host)
        .collect()
}

/// The hosts a generator of `kind` reaches while it runs, beyond the
/// package registries: Sanity's schema extract and typegen call the
/// project's API (`<projectId>.api.sanity.io`, covered by `api.sanity.io`),
/// Prisma downloads its engines, buf runs remote plugins.
fn kind_hosts(kind: GenKind) -> &'static [&'static str] {
    match kind {
        GenKind::Sanity => &["api.sanity.io", "apicdn.sanity.io"],
        GenKind::Prisma => &["binaries.prisma.sh"],
        GenKind::Protobuf => &["buf.build"],
        GenKind::GraphqlCodegen | GenKind::OpenApi | GenKind::Documented => &[],
        GenKind::Lockfile => &[
            "registry.npmjs.org",
            "registry.yarnpkg.com",
            "pypi.org",
            "files.pythonhosted.org",
            "proxy.golang.org",
            "sum.golang.org",
            "index.crates.io",
            "static.crates.io",
            "rubygems.org",
        ],
    }
}

/// The hosts one generator needs: its kind's own, and for generators that
/// read a remote schema or spec (GraphQL codegen, OpenAPI), the hosts of the
/// URLs its command, its config or its package script names.
pub fn generator_hosts(g: &Generator, repo: &RepoFiles) -> Vec<String> {
    let mut out: Vec<String> = kind_hosts(g.kind).iter().map(|h| h.to_string()).collect();
    if matches!(g.kind, GenKind::GraphqlCodegen | GenKind::OpenApi) {
        out.extend(url_hosts(&g.command));
        let mut paths: Vec<&String> = repo.files.keys().collect();
        paths.sort();
        for p in paths {
            let text = &repo.files[p];
            let b = base_name(p);
            if g.kind == GenKind::GraphqlCodegen && CODEGEN_CONFIGS.contains(&b) {
                // The `schema:` value: a URL, a list of them, or a map
                // keyed by them (with headers under each).
                if let Some(sec) = section(text, "schema") {
                    out.extend(url_hosts(&sec.join("\n")));
                }
            } else if b == "openapitools.json" && g.kind == GenKind::OpenApi {
                for line in text.lines().filter(|l| l.to_lowercase().contains("spec")) {
                    out.extend(url_hosts(line));
                }
            } else if b == "package.json" {
                let Ok(pkg) = serde_json::from_str::<serde_json::Value>(text) else {
                    continue;
                };
                for (name, cmd) in pkg["scripts"].as_object().into_iter().flatten() {
                    if is_generator_script(name) && g.command.contains(name.as_str()) {
                        out.extend(url_hosts(cmd.as_str().unwrap_or("")));
                    }
                }
            }
        }
    }
    let mut seen = Vec::new();
    out.retain(|h| {
        let new = !seen.contains(h);
        seen.push(h.clone());
        new
    });
    out
}

/// The hosts a codegen build of the repository needs: every generator's
/// (the build runs the repository's generators), and the hosts of URL
/// values in the repository's public codegen environment (a remote schema
/// URL set there). Only these hosts are added to the team's list for that
/// build; the network is never opened.
pub fn required_hosts(repo: &RepoFiles, env: &[(String, String)]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let hosts = detect(repo)
        .iter()
        .flat_map(|g| generator_hosts(g, repo))
        .chain(env.iter().filter_map(|(_, v)| url_host(v)))
        .collect::<Vec<_>>();
    for h in hosts {
        if !out.contains(&h) {
            out.push(h);
        }
    }
    out
}

/// The commands that run the repository's generators, as a check command
/// would name them (`pnpm run typegen`, `prisma generate`): a check build
/// whose command runs one gets the generator hosts too.
pub fn generator_commands(repo: &RepoFiles) -> Vec<String> {
    detect(repo)
        .iter()
        .map(|g| {
            g.command
                .rsplit("&& ")
                .next()
                .unwrap_or(&g.command)
                .trim()
                .to_string()
        })
        .filter(|c| !c.is_empty())
        .collect()
}

/// The generators whose inputs the change touches, with those files. A file
/// the generator itself writes is not an input change.
pub fn affected<'a>(
    gens: &'a [Generator],
    changed: &[String],
) -> Vec<(&'a Generator, Vec<String>)> {
    gens.iter()
        .filter_map(|g| {
            let hits: Vec<String> = changed
                .iter()
                .filter(|c| any_match(&g.inputs, c) && !any_match(&g.outputs, c))
                .cloned()
                .collect();
            (!hits.is_empty()).then_some((g, hits))
        })
        .collect()
}

/// The generator's known outputs are not in the change.
pub fn outputs_missing(g: &Generator, changed: &[String]) -> bool {
    !g.outputs.is_empty() && !changed.iter().any(|c| any_match(&g.outputs, c))
}

fn list(items: &[String], max: usize) -> String {
    let mut s: Vec<String> = items.iter().take(max).map(|i| format!("`{i}`")).collect();
    if items.len() > max {
        s.push(format!("{} more", items.len() - max));
    }
    s.join(", ")
}

/// Why a generator whose outputs the change lacks couldn't settle it: it
/// didn't run here, and why. The generator never ran, so this never says
/// the change failed to regenerate them.
pub fn not_run_reason(g: &Generator, why: &str) -> String {
    format!(
        "its generated files ({}) are not in the change and the generator couldn't run here \
         to regenerate them ({}).",
        list(&g.outputs, 3),
        common::truncate_str(why.lines().next().unwrap_or(why).trim(), 200)
    )
}

/// Why the pull request doesn't open, in a sentence.
pub fn block_reason(g: &Generator, inputs: &[String], why: &str) -> String {
    format!(
        "The change edits {} (read by `{}`), but {why}",
        list(inputs, 3),
        g.name
    )
}

/// The one fix round's instructions.
pub fn fix_feedback(problems: &[(Generator, Vec<String>, String)]) -> String {
    let lines: Vec<String> = problems
        .iter()
        .map(|(g, inputs, why)| {
            format!(
                "- `{}` reads {} and {why} Regenerate its output{}: call run_codegen. Only when \
                 run_codegen is not offered, update the generated files ({}) exactly as the \
                 generator would. Never declare a type by hand for something the generator \
                 types: import the generated type.",
                g.name,
                list(inputs, 3),
                if g.outputs.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", list(&g.outputs, 3))
                },
                if g.outputs.is_empty() {
                    "the files it writes".to_string()
                } else {
                    list(&g.outputs, 3)
                }
            )
        })
        .collect();
    format!(
        "The change edits files a code generator reads, and the generated files are not up to \
         date. Generated output is part of the change:\n{}",
        lines.join("\n")
    )
}

// ── Generated types are used, never written in parallel ───────────────────

/// A type the change adds to a generator's inputs: the generator owns its
/// type, so code that uses it imports the generated one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedType {
    /// The name the input declares (`gallery`).
    pub name: String,
    /// The name the generated type has (`Gallery`).
    pub type_name: String,
    /// The input file that declares it.
    pub input: String,
}

/// The type name a generator gives a declared name: each word capitalised,
/// separators dropped (`gallery-block` and `galleryBlock` both read
/// `GalleryBlock`).
pub fn type_name_of(name: &str) -> String {
    name.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(|w| {
            let mut c = w.chars();
            match c.next() {
                Some(f) => f.to_ascii_uppercase().to_string() + c.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn added_lines(patch: &str) -> impl Iterator<Item = &str> {
    patch
        .lines()
        .filter(|l| l.starts_with('+') && !l.starts_with("+++"))
        .map(|l| &l[1..])
}

/// The word after `kw` at the start of a trimmed line (`type Foo {`).
fn keyword_name(line: &str, kws: &[&str]) -> Option<String> {
    let t = line.trim_start();
    let t = t.strip_prefix("export ").unwrap_or(t).trim_start();
    for kw in kws {
        if let Some(rest) = t.strip_prefix(kw).and_then(|r| r.strip_prefix(' ')) {
            let n: String = rest
                .trim_start()
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect();
            if !n.is_empty() {
                return Some(n);
            }
        }
    }
    None
}

/// The types an input file's diff adds, by the generator's kind.
pub fn added_types(kind: GenKind, status: &str, patch: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    match kind {
        GenKind::Sanity => {
            let lines: Vec<&str> = patch.lines().collect();
            for (i, l) in lines.iter().enumerate() {
                if !(l.starts_with('+') && l.contains("defineType(")) {
                    continue;
                }
                let name = lines[i..]
                    .iter()
                    .take(6)
                    .filter(|x| x.starts_with('+'))
                    .find_map(|x| super::feature::content::declared_name(x));
                if let Some(n) = name {
                    out.push(n);
                }
            }
            if out.is_empty() && status == "added" {
                if let Some(n) = added_lines(patch).find_map(super::feature::content::declared_name)
                {
                    out.push(n);
                }
            }
        }
        GenKind::GraphqlCodegen => out.extend(
            added_lines(patch)
                .filter_map(|l| keyword_name(l, &["type", "input", "enum", "interface", "union"])),
        ),
        GenKind::Prisma => {
            out.extend(added_lines(patch).filter_map(|l| keyword_name(l, &["model", "enum"])))
        }
        GenKind::Protobuf => {
            out.extend(added_lines(patch).filter_map(|l| keyword_name(l, &["message", "enum"])))
        }
        GenKind::OpenApi | GenKind::Documented | GenKind::Lockfile => {}
    }
    out.dedup();
    out
}

/// The types the change adds to the inputs of `g`, from the diff as
/// (path, status, patch).
pub fn owned_types(g: &Generator, files: &[(String, String, String)]) -> Vec<OwnedType> {
    let mut out: Vec<OwnedType> = Vec::new();
    for (path, status, patch) in files {
        if status == "removed" || !any_match(&g.inputs, path) || any_match(&g.outputs, path) {
            continue;
        }
        for name in added_types(g.kind, status, patch) {
            let type_name = type_name_of(&name);
            if type_name.is_empty() || out.iter().any(|o| o.type_name == type_name) {
                continue;
            }
            out.push(OwnedType {
                name,
                type_name,
                input: path.clone(),
            });
        }
    }
    out
}

/// Whether the generated output has the type: its type name as a word, or
/// the declared name as a quoted literal (`_type: "gallery"`).
pub fn output_has(t: &OwnedType, output: &str) -> bool {
    let word = output
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|w| w == t.type_name);
    word || output.contains(&format!("\"{}\"", t.name)) || output.contains(&format!("'{}'", t.name))
}

/// Suffixes a hand-written type for a thing carries (`GalleryProps`).
const TYPE_SUFFIXES: &[&str] = &[
    "Props", "Block", "Data", "Fields", "Type", "Schema", "Content", "Item", "Section", "Doc",
    "Document", "Value",
];

fn base_of(ident: &str) -> String {
    let mut s = ident.to_string();
    loop {
        let before = s.clone();
        for suf in TYPE_SUFFIXES {
            if s.len() > suf.len() && s.ends_with(suf) {
                s.truncate(s.len() - suf.len());
            }
        }
        if s == before {
            break;
        }
    }
    s.to_ascii_lowercase()
}

/// Whether a source file may declare types (not a test, not generated).
fn is_source(path: &str) -> bool {
    let l = path.to_ascii_lowercase();
    let code = [".ts", ".tsx", ".js", ".jsx", ".vue", ".svelte", ".astro"]
        .iter()
        .any(|e| l.ends_with(e));
    code && !l.ends_with(".d.ts")
        && !l.contains(".test.")
        && !l.contains(".spec.")
        && !l.contains("generated")
}

/// Types the change declares by hand for something a generator types:
/// `(file, declared name, owned type)`. A declaration built from the
/// generated type (`type GalleryProps = Gallery & {…}`) is not parallel.
pub fn hand_typed<'a>(
    owned: &'a [OwnedType],
    g: &Generator,
    files: &[(String, String, String)],
) -> Vec<(String, String, &'a OwnedType)> {
    let mut out = Vec::new();
    for (path, status, patch) in files {
        if status == "removed"
            || !is_source(path)
            || any_match(&g.outputs, path)
            || any_match(&g.inputs, path)
        {
            continue;
        }
        let added: Vec<&str> = added_lines(patch).collect();
        for (i, l) in added.iter().enumerate() {
            let Some(ident) = keyword_name(l, &["type", "interface"]) else {
                continue;
            };
            let Some(t) = owned
                .iter()
                .find(|t| base_of(&ident) == base_of(&t.type_name))
            else {
                continue;
            };
            // Built from the generated type: the declaration's own lines
            // (up to its closing brace) name it as a type.
            let mut decl: Vec<&str> = Vec::new();
            for (j, x) in added[i..].iter().take(8).enumerate() {
                decl.push(x);
                let t = x.trim();
                if (j > 0 && t.starts_with('}')) || (j == 0 && t.ends_with(';')) {
                    break;
                }
            }
            let body = decl.join(" ");
            let derived = names_type(&body.replacen(&ident, "", 1), &t.type_name);
            if !derived {
                out.push((path.clone(), ident, t));
            }
        }
    }
    out
}

/// Whether `text` uses `name` as a type: the whole word, not called
/// (`Gallery(` is a function).
fn names_type(text: &str, name: &str) -> bool {
    let b = text.as_bytes();
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    text.match_indices(name).any(|(at, _)| {
        let before = at.checked_sub(1).map(|i| b[i]);
        let after = b.get(at + name.len()).copied();
        !before.is_some_and(word) && !after.is_some_and(|c| word(c) || c == b'(')
    })
}

/// What the generated output and the code that uses it must show for the
/// types the change adds: the output has each (else the generator didn't
/// pick it up), and no file declares its own copy. `outputs`: the text of
/// the generator's output files on the branch (empty when none could be
/// read, then only the hand-typed check runs).
pub fn ownership_problems(
    g: &Generator,
    files: &[(String, String, String)],
    outputs: &[(String, String)],
) -> Vec<String> {
    let owned = owned_types(g, files);
    if owned.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    if !outputs.is_empty() {
        for t in &owned {
            if !outputs.iter().any(|(_, text)| output_has(t, text)) {
                out.push(format!(
                    "its generated output ({}) has no `{}` for the `{}` that `{}` adds: the \
                     generator didn't pick it up.",
                    list(
                        &outputs.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
                        2
                    ),
                    t.type_name,
                    t.name,
                    t.input
                ));
            }
        }
    }
    let from = outputs
        .first()
        .map(|(p, _)| format!(" from `{p}`"))
        .unwrap_or_default();
    for (path, ident, t) in hand_typed(&owned, g, files) {
        out.push(format!(
            "`{path}` declares `{ident}` by hand for the `{}` the generator types: import the \
             generated `{}`{from} instead of a parallel type.",
            t.name, t.type_name
        ));
    }
    out
}

// ── Async: read the repo, run, check ────────────────────────────────────────

/// Reads what detection needs from the repository at `git_ref`.
pub async fn load(github: &GitHubClient, owner: &str, repo: &str, git_ref: &str) -> RepoFiles {
    let tree: Vec<String> = match github.get_tree(owner, repo, git_ref).await {
        Ok(t) => t
            .into_iter()
            .filter(|e| e.entry_type == "blob")
            .map(|e| e.path)
            .collect(),
        Err(e) => {
            warn!(error = %e, "Generator check could not read the tree");
            return RepoFiles::default();
        }
    };
    let mut files = HashMap::new();
    for p in candidate_files(&tree).into_iter().take(40) {
        if let Ok(text) = github.read_file(owner, repo, &p, git_ref).await {
            files.insert(p, text);
        }
    }
    RepoFiles { tree, files }
}

/// [`tools_in`] the repository as `git_ref` has it.
pub(crate) async fn tools(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Vec<Generator> {
    tools_in(&load(github, owner, repo, git_ref).await)
}

/// What a sandbox run of a generator came to.
#[derive(Debug, Clone)]
pub(crate) enum Ran {
    /// It ran; these files changed (committed when there were any).
    Regenerated(Vec<String>),
    /// It ran and failed: why, and its output.
    Failed(String, String),
    /// It failed because the sandbox's network allowlist refused a host it
    /// needs: the run's tooling, not the change.
    Blocked(ToolingFailure),
    /// The sandbox isn't set up, or the team's policy holds the command.
    NotRun(String),
    /// This step has too little time left for a sandbox build (or the build
    /// ran out of it): a fresh step runs it.
    OutOfTime,
    /// After a merge of the base: it ran, and what it wrote was not
    /// committed.
    Held(Held),
}

/// The hosts a generator build may reach beyond the team's list, and the
/// commands that run the repository's generators.
struct Network<'a> {
    hosts: &'a [String],
    cmds: &'a [String],
}

async fn run_in_sandbox(
    w: &LockWork<'_>,
    g: &Generator,
    cmd: &str,
    env: &[(String, String)],
    net: &Network<'_>,
    attempt: usize,
    after_merge: bool,
) -> Ran {
    let state = w.state;
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        return Ran::NotRun("no sandbox".into());
    }
    let gate = crate::agent::policy::gate(
        state,
        w.provider.scope.ctx(common::agent_policy::Agent::Coder),
        w.deadline,
    );
    match gate.check_command(cmd, "Regenerate generated files").await {
        common::agent_policy::Outcome::Run { .. } => {}
        _ => return Ran::NotRun("the team's agent permissions hold this command".into()),
    }
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, &w.msg.team_id).await)
    .with_generator_hosts(net.hosts.to_vec(), net.cmds.to_vec());
    if !sandbox.has_time(w.deadline) {
        return Ran::OutOfTime;
    }
    let (owner, name) = (&w.msg.repo_owner, &w.msg.repo_name);
    let head = match w.github.get_ref(owner, name, w.branch).await {
        Ok(h) => h,
        Err(e) => return Ran::NotRun(format!("branch head unreadable: {e}")),
    };
    let source = match sandbox
        .ensure_source(w.run_id, &head, || {
            w.github.download_tarball(owner, name, &head)
        })
        .await
    {
        Ok(s) => s,
        Err(e) => return Ran::NotRun(format!("snapshot failed: {e}")),
    };
    let node = super::detect_node_version(w.github, owner, name, w.branch).await;
    match sandbox
        .run_codegen(
            w.run_id,
            100 + attempt,
            &source,
            cmd,
            node.as_deref(),
            env,
            w.deadline,
        )
        .await
    {
        Ok(o) => {
            // A new file the build left executable is committed executable.
            let sources = crate::clients::git_mode::archive_sources(&o.executable);
            match read_outcome(o, cmd, || sandbox.has_time(w.deadline)) {
                Read::Refused(f) => {
                    EgressBlocks::record(w.run_id, &f);
                    Ran::Blocked(f)
                }
                Read::Commit { changed, dropped } => {
                    EgressBlocks::clear(w.run_id);
                    let by = (g.name.as_str(), cmd);
                    commit_generated(w, by, changed, &sources, dropped, after_merge).await
                }
                Read::Blocked(f) => Ran::Blocked(f),
                Read::Failed(why, output) => Ran::Failed(why, output),
                Read::OutOfTime => Ran::OutOfTime,
                Read::NotRun(why) => Ran::NotRun(why),
            }
        }
        Err(e) => Ran::NotRun(e.to_string()),
    }
}

/// Commits what the generator `name` wrote with `cmd`. `dropped` names what
/// the sandbox couldn't hand back. After a merge of the base the branch is
/// looked at once more: the build took minutes.
pub(crate) async fn commit_generated(
    w: &LockWork<'_>,
    (name, cmd): (&str, &str),
    changed: Vec<(String, String)>,
    sources: &HashMap<String, crate::clients::github::GitEntry>,
    dropped: Option<String>,
    after_merge: bool,
) -> Ran {
    let paths: Vec<String> = changed.iter().map(|(p, _)| p.clone()).collect();
    if !changed.is_empty() {
        let ops: Vec<FileOp> = changed
            .into_iter()
            .map(|(path, content)| FileOp::Write { path, content })
            .collect();
        let message = super::load_git_conventions(w.state, &w.msg.team_id, &w.msg.ticket_id)
            .await
            .commit_message(
                &super::ticket_tokens(w.msg),
                &format!("Regenerate generated files ({name})"),
            );
        if after_merge {
            if let Err(held) = may_write_still(w).await {
                return Ran::Held(held);
            }
        }
        let (owner, repo) = (&w.msg.repo_owner, &w.msg.repo_name);
        if let Err(e) = w
            .github
            .batch_write_from(owner, repo, w.branch, &message, &ops, sources)
            .await
        {
            let why = format!("its output couldn't be committed ({e})");
            return Ran::Failed(why, String::new());
        }
    }
    match dropped {
        Some(why) => Ran::Blocked(ToolingFailure::new(cmd, &why)),
        None => Ran::Regenerated(paths),
    }
}

/// What a finished codegen build means for its generator, before anything
/// is committed.
#[derive(Debug)]
pub(crate) enum Read {
    /// The sandbox's network allowlist refused a host the generator needs.
    Refused(ToolingFailure),
    /// It ran and passed: these files changed (to commit), and the ones the
    /// sandbox couldn't hand back, named (a tooling failure when any).
    Commit {
        changed: Vec<(String, String)>,
        dropped: Option<String>,
    },
    /// The run's tooling stopped it (CodeBuild timed the build out).
    Blocked(ToolingFailure),
    /// It ran and failed: why, and its output.
    Failed(String, String),
    /// It stopped at the step's deadline: a fresh step runs it.
    OutOfTime,
    /// It didn't run, with why.
    NotRun(String),
}

/// What a failed codegen build printed last, for its reason: the
/// generator's own lines, never CodeBuild's echo of the buildspec (which
/// starts every log) or the build's markers.
fn failure_excerpt(output: &str) -> String {
    let lines: Vec<&str> = output
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .filter(|l| !l.starts_with("[Container]"))
        .filter(|l| !l.starts_with("CODERHELM_") && !l.starts_with("===CODERHELM_"))
        .collect();
    common::tail_str(lines.join("\n").trim(), 300)
        .trim()
        .to_string()
}

/// Reads a finished codegen build (`has_time`: whether this step still has
/// time for a build).
pub(crate) fn read_outcome(o: CodegenOutcome, cmd: &str, has_time: impl Fn() -> bool) -> Read {
    if !o.passed {
        if let Some(f) = tooling::egress_failure("the generator", cmd, &o.output) {
            return Read::Refused(f);
        }
    }
    if o.ran && o.passed {
        // A changed file the sandbox couldn't hand back is a tooling
        // failure, named: never "regenerated" with a file missing.
        let dropped = (!o.dropped.is_empty()).then(|| dropped_reason(&o.dropped));
        return Read::Commit {
            changed: o.changed,
            dropped,
        };
    }
    if o.ran {
        return Read::Failed(
            format!("running it failed: {}", failure_excerpt(&o.output)),
            o.output,
        );
    }
    // CodeBuild timed the build out: the run's tooling, not the change.
    if o.output
        .contains(crate::clients::sandbox::CODEGEN_TIMED_OUT)
    {
        return Read::Blocked(ToolingFailure::new(
            cmd,
            crate::clients::sandbox::CODEGEN_TIMED_OUT,
        ));
    }
    // A build that stopped at the step's deadline didn't fail: it needs a
    // step with time for it.
    if out_of_time(&o.output, has_time) {
        return Read::OutOfTime;
    }
    Read::NotRun(o.output)
}

/// Why a generator run that changed files the sandbox couldn't hand back
/// is not a regeneration.
pub fn dropped_reason(dropped: &[String]) -> String {
    format!(
        "the generator ran, but {} it changed couldn't be brought back from the sandbox to \
         commit: {}",
        if dropped.len() == 1 {
            "a file"
        } else {
            "files"
        },
        dropped.join("; ")
    )
}

/// Whether a build that didn't run (or didn't finish) stopped for want of
/// this step's time: the sandbox says so, or there is no runway left now.
fn out_of_time(output: &str, has_time: impl Fn() -> bool) -> bool {
    let o = output.to_ascii_lowercase();
    o.contains("exceeded the time budget") || o.contains("not enough time left") || !has_time()
}

/// What one pass over the affected generators found.
pub(crate) enum Pass {
    /// Generators still out of date (empty: all up to date).
    Problems(Vec<(Generator, Vec<String>, String)>),
    /// A generator failed for public values the codegen environment lacks:
    /// no fix round can settle that, a person sets them.
    MissingEnv(String),
    /// A generator couldn't reach a host the sandbox's network allowlist
    /// refused: a tooling failure, never a fix round for the change.
    Blocked(ToolingFailure),
    /// A generator needs a build and this step has too little time for one.
    OutOfTime,
}

/// Whether a generator runs through the repository's package scripts (the
/// worker's own codegen command already runs those).
fn is_script(g: &Generator) -> bool {
    let c = g.command.trim_start();
    let c = c.split("&& ").last().unwrap_or(c);
    ["npm run ", "pnpm run ", "yarn ", "bun run "]
        .iter()
        .any(|p| c.starts_with(p))
}

/// One pass over the affected generators: regenerate in the sandbox when it
/// can, and name each one still out of date. Package-script generators run
/// through the worker's codegen command (`detect_codegen_command`), once,
/// with the repository's public codegen environment (`load_codegen_env`).
async fn regenerate(
    w: &Work<'_>,
    attempt: usize,
    notes: &mut Vec<String>,
    fresh: Option<&str>,
    settled: &mut Vec<String>,
) -> Option<Pass> {
    let (owner, name) = (&w.msg.repo_owner, &w.msg.repo_name);
    let repo = load(w.github, owner, name, w.branch).await;
    let mut gens = detect(&repo);
    // A lockfile is written by its package manager, never by hand, for
    // any ticket: a branch that changes a manifest (or a lockfile) gets the
    // lockfile written again. They run first, so a generator's install
    // after them reads a lockfile that matches the manifests. (This used to
    // be a security fix's alone; every other ticket that touched a manifest
    // shipped a stale lockfile and failed its frozen install in CI.)
    let security = common::security_fixes::is_ticket(&w.msg.ticket_id);
    let locks = lockfile_generators(&repo.tree);
    if gens.is_empty() && locks.is_empty() {
        return None;
    }
    let mut changed =
        super::plan_coverage::changed_files(w.github, owner, name, &w.msg.base_branch, w.branch)
            .await?;
    let mut hits: Vec<(Generator, Vec<String>)> = locks
        .iter()
        .filter_map(|g| {
            let h = lockfile_hits(g, &changed);
            (!h.is_empty()).then(|| (g.clone(), h))
        })
        .collect();
    hits.extend(
        affected(&gens, &changed)
            .into_iter()
            .map(|(g, i)| (g.clone(), i)),
    );
    gens.extend(locks);
    if hits.is_empty() {
        return Some(Pass::Problems(Vec::new()));
    }
    // The generators already ran with this work (right after the implement
    // step) and nothing since touched what they read: verify only.
    let verified = match fresh {
        Some(at) => w
            .github
            .compare_changed_files(owner, name, at, w.branch)
            .await
            .is_ok_and(|since| !hits.iter().any(|(g, _)| reads_any(g, &since))),
        None => false,
    };
    let scripts_cmd = super::detect_codegen_command(w.github, owner, name, w.branch).await;
    let env = super::load_codegen_env(w.state, &w.msg.team_id, owner, name).await;
    let mut hosts = required_hosts(&repo, &env);
    // A lockfile's manager reads its registry.
    if hits.iter().any(|(g, _)| g.kind == GenKind::Lockfile) {
        for h in kind_hosts(GenKind::Lockfile) {
            if !hosts.iter().any(|x| x == h) {
                hosts.push(h.to_string());
            }
        }
    }
    let cmds = generator_commands(&repo);
    let net = Network {
        hosts: &hosts,
        cmds: &cmds,
    };
    let mut shared_run: Option<Ran> = None;
    let mut problems = Vec::new();
    let sandbox = sandbox_work(w);
    for (i, (g, inputs)) in hits.into_iter().enumerate() {
        if verified {
            notes.push(format!(
                "`{}` already ran with this work; nothing it reads changed since",
                g.name
            ));
            settled.extend(g.outputs.iter().cloned());
            continue;
        }
        let build = Build {
            repo: &repo,
            scripts_cmd: &scripts_cmd,
            env: &env,
            net: &net,
            after_merge: false,
        };
        let ran = run_generator(&sandbox, &g, &build, &mut shared_run, attempt * 10 + i).await;
        match ran {
            Ran::Blocked(f) => return Some(Pass::Blocked(f)),
            Ran::OutOfTime => return Some(Pass::OutOfTime),
            Ran::Regenerated(paths) => {
                // Ran to the end with every changed file committed (a file
                // that couldn't come back is a tooling failure): its outputs
                // are settled, changed or verified up to date.
                settled.extend(g.outputs.iter().cloned());
                if paths.is_empty() {
                    notes.push(format!(
                        "`{}` ran; the generated files are up to date",
                        g.name
                    ));
                } else {
                    notes.push(format!(
                        "`{}` regenerated {} file(s) and they were committed",
                        g.name,
                        paths.len()
                    ));
                    changed.extend(paths);
                }
            }
            // Outside a security fix, a lockfile its manager couldn't write
            // here (a private registry the sandbox has no token for) never
            // holds the pull request: it is named, and CI decides. When CI
            // then reports it out of sync, the repair runs again with what
            // CI printed (`repair_lockfiles`).
            Ran::Failed(why, _) if g.kind == GenKind::Lockfile && !security => {
                info!(generator = %g.name, why, "Lockfile not written in the sandbox");
                notes.push(format!(
                    "{} couldn't be written here ({why}); CI on the pull request shows whether it matches the manifests",
                    g.name
                ));
            }
            Ran::Failed(why, output) => {
                // Public values the generator reads that the repository's
                // codegen environment doesn't set: a person's to add.
                let refs: std::collections::BTreeSet<String> = repo
                    .files
                    .iter()
                    .filter(|(p, _)| {
                        let b = base_name(p);
                        b.starts_with("sanity.cli.")
                            || b.starts_with("sanity.config.")
                            || CODEGEN_CONFIGS.contains(&b)
                    })
                    .flat_map(|(_, t)| common::codegen_env::env_refs(t))
                    .collect();
                let missing = common::codegen_env::missing(&refs, &output, &env);
                if !missing.is_empty() {
                    let full = format!("{owner}/{name}");
                    record_missing_env(w, &full, &g.name, &missing).await;
                    return Some(Pass::MissingEnv(common::codegen_env::failure_reason(
                        &full, &g.name, &missing,
                    )));
                }
                problems.push((g, inputs, format!("{why}.")));
            }
            // A lockfile no sandbox could write: the pull request says so
            // ("What to check") and its CI decides; never a hand edit.
            Ran::NotRun(why) if g.kind == GenKind::Lockfile => {
                info!(generator = %g.name, why, "Lockfile not written in the sandbox");
                notes.push(format!(
                    "{} couldn't be written here ({why}); CI on the pull request shows whether it matches the manifests",
                    g.name
                ));
            }
            // Only after a merge of the base (`rewrite_after_merge`).
            Ran::Held(held) => {
                info!(generator = %g.name, why = %held.why, "Generated files not committed")
            }
            Ran::NotRun(why) => {
                info!(generator = %g.name, why, "Generator not run in the sandbox");
                // An earlier build of this run (the coder's run_codegen, or
                // the first pass) was refused a host: that is why the output
                // isn't there, not the change.
                if let Some(f) = EgressBlocks::last(w.run_id) {
                    return Some(Pass::Blocked(f));
                }
                if outputs_missing(&g, &changed) {
                    problems.push((g.clone(), inputs, not_run_reason(&g, &why)));
                } else {
                    notes.push(format!(
                        "`{}` reads changed files and couldn't be run here ({why}); check its output",
                        g.name
                    ));
                }
            }
        }
    }
    // The new types are in the generated output and used from there:
    // a run that "passed" without picking up the schema, a hand-edited
    // output, or a parallel hand-written type are caught here.
    if let Ok(diff) = w
        .github
        .compare_files_with_patches(owner, name, &w.msg.base_branch, w.branch)
        .await
    {
        for g in &gens {
            if g.kind == GenKind::Lockfile || problems.iter().any(|(p, _, _)| p == g) {
                continue;
            }
            let mut outputs: Vec<(String, String)> = Vec::new();
            for p in repo
                .tree
                .iter()
                .filter(|p| any_match(&g.outputs, p))
                .take(3)
            {
                if let Ok(t) = w.github.read_file(owner, name, p, w.branch).await {
                    outputs.push((p.clone(), t));
                }
            }
            let found = ownership_problems(g, &diff, &outputs);
            if !found.is_empty() {
                let inputs = owned_types(g, &diff)
                    .into_iter()
                    .map(|t| t.input)
                    .collect::<Vec<_>>();
                problems.push((g.clone(), inputs, found.join(" ")));
            }
        }
    }
    // A generator with a problem left (its output lacks a new type, a hand
    // typed copy) has nothing settled.
    settled.retain(|o| !problems.iter().any(|(g, _, _)| g.outputs.contains(o)));
    Some(Pass::Problems(problems))
}

/// What a generator's build runs with: the repository's files, the worker's
/// codegen command for package scripts, the public codegen environment and
/// the hosts the build may reach.
struct Build<'a> {
    repo: &'a RepoFiles,
    scripts_cmd: &'a Option<String>,
    env: &'a [(String, String)],
    net: &'a Network<'a>,
    /// It follows a merge of the base ([`rewrite_after_merge`]).
    after_merge: bool,
}

/// One generator's run in the sandbox. Package-script generators run
/// through the worker's codegen command, once for all of them (`shared`:
/// the first run counts the files, the others read its outcome); any other
/// runs its own command.
async fn run_generator(
    w: &LockWork<'_>,
    g: &Generator,
    b: &Build<'_>,
    shared: &mut Option<Ran>,
    attempt: usize,
) -> Ran {
    match (b.scripts_cmd, is_script(g)) {
        (Some(cmd), true) => match shared {
            // The shared run already counted its files.
            Some(Ran::Regenerated(_)) => Ran::Regenerated(Vec::new()),
            Some(other) => other.clone(),
            None => {
                let r = run_in_sandbox(w, g, cmd, b.env, b.net, attempt, b.after_merge).await;
                *shared = Some(r.clone());
                r
            }
        },
        _ => {
            let cmd = sandbox_command(&b.repo.tree, g);
            run_in_sandbox(w, g, &cmd, b.env, b.net, attempt, b.after_merge).await
        }
    }
}

/// What a sandbox build needs of a plan round's work.
pub(crate) fn sandbox_work<'a>(w: &Work<'a>) -> LockWork<'a> {
    LockWork {
        state: w.state,
        msg: w.msg,
        github: w.github,
        branch: w.branch,
        run_id: w.run_id,
        deadline: w.deadline,
        provider: w.provider,
    }
}

/// Keeps on the run which public values codegen was missing, for the run
/// page to show with a link to where they're set.
async fn record_missing_env(w: &Work<'_>, repo: &str, command: &str, missing: &[String]) {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let value = A::M(HashMap::from([
        ("repo".to_string(), A::S(repo.to_string())),
        ("command".to_string(), A::S(command.to_string())),
        (
            "vars".to_string(),
            A::L(missing.iter().map(|m| A::S(m.clone())).collect()),
        ),
    ]));
    if let Err(e) = w
        .state
        .dynamo
        .update_item()
        .table_name(&w.state.config.runs_table_name)
        .key("team_id", super::attr_s(&w.msg.team_id))
        .key("run_id", super::attr_s(w.run_id))
        .update_expression("SET codegen_env_missing = :m")
        .expression_attribute_values(":m", value)
        .send()
        .await
    {
        warn!(run_id = w.run_id, error = %e, "Could not record the missing codegen values");
    }
}

/// Why the generator check didn't let the pull request open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateStop {
    /// The change can't open as it is: a plain reason.
    Blocked(String),
    /// This step has too little time left for the build the check needs:
    /// the run continues in a fresh step at this gate. Never a failure.
    NeedsTime,
}

pub(crate) fn stop_of(p: Pass) -> Result<Vec<(Generator, Vec<String>, String)>, GateStop> {
    match p {
        Pass::MissingEnv(why) => Err(GateStop::Blocked(why)),
        Pass::Blocked(f) => Err(GateStop::Blocked(f.reason())),
        Pass::OutOfTime => Err(GateStop::NeedsTime),
        Pass::Problems(p) => Ok(p),
    }
}

/// Whether any of `paths` is an input of `g` (not one of its outputs).
fn reads_any(g: &Generator, paths: &[String]) -> bool {
    paths
        .iter()
        .any(|p| any_match(&g.inputs, p) && !any_match(&g.outputs, p))
}

/// What running the generators right after an implement step came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AfterStep {
    /// No generator reads what the step changed.
    NotNeeded,
    /// They ran (output committed when it changed); the branch head after,
    /// for the late gate to verify against, and notes for the run page.
    Fresh(String, Vec<String>),
    /// This step has too little time for the build: the next step runs it
    /// first.
    OutOfTime,
    /// They couldn't settle it here (a failure, a blocked host, missing
    /// values): the generator gate deals with it, with its fix round.
    Left(Vec<String>),
}

/// Right after an implement step: when the branch changes files a known
/// generator reads, the worker runs that generator in the sandbox and
/// commits its output. It never depends on the coder calling run_codegen;
/// the generator gate before the pull request then only verifies.
pub async fn after_step(w: &Work<'_>) -> AfterStep {
    let mut notes = Vec::new();
    match regenerate(w, 0, &mut notes, None, &mut Vec::new()).await {
        None => AfterStep::NotNeeded,
        Some(Pass::Problems(p)) if p.is_empty() && notes.is_empty() => AfterStep::NotNeeded,
        Some(Pass::Problems(p)) if p.is_empty() => {
            match w
                .github
                .get_ref(&w.msg.repo_owner, &w.msg.repo_name, w.branch)
                .await
            {
                Ok(head) => AfterStep::Fresh(head, notes),
                Err(_) => AfterStep::Left(notes),
            }
        }
        Some(Pass::OutOfTime) => AfterStep::OutOfTime,
        Some(_) => AfterStep::Left(notes),
    }
}

/// What the generator check settled.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GateOk {
    /// Notes for the run page.
    pub notes: Vec<String>,
    /// The output globs (from the repository root) of the generators that
    /// ran to the end with their output committed, or verified up to date:
    /// a planned task for one of these files is done.
    pub settled: Vec<String>,
}

fn normalized(mut globs: Vec<String>) -> Vec<String> {
    for g in globs.iter_mut() {
        *g = normalize_path(g);
    }
    globs.sort();
    globs.dedup();
    globs
}

/// Whether a file is one a generator settled (`settled`, see [`GateOk`]).
pub fn is_settled(settled: &[String], path: &str) -> bool {
    any_match(settled, path)
}

/// Before the pull request: generators whose inputs changed are run (or,
/// when they already ran at `fresh` and nothing they read changed since,
/// verified) and their output committed; one still out of date gets one fix
/// round, then blocks the pull request with a plain reason. Returns notes
/// for the PR's progress and the outputs it settled, or why it stops:
/// blocked, or this step needs more time (the run then continues in a fresh
/// step at this gate).
pub async fn gate(
    w: &Work<'_>,
    usage: &mut crate::models::TokenUsage,
    fresh: Option<&str>,
) -> Result<GateOk, GateStop> {
    let mut notes = Vec::new();
    let mut settled = Vec::new();
    let problems = match regenerate(w, 0, &mut notes, fresh, &mut settled).await {
        None => return Ok(GateOk { notes, settled }),
        Some(p) => stop_of(p)?,
    };
    if problems.is_empty() {
        return Ok(GateOk {
            notes,
            settled: normalized(settled),
        });
    }
    super::add_progress_note(
        w.state,
        &w.msg.team_id,
        w.run_id,
        &format!(
            "Generated files out of date for {}: one fix round",
            problems
                .iter()
                .map(|(g, _, _)| format!("`{}`", g.name))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    )
    .await;
    let _ = super::update_pass(w.state, &w.msg.team_id, w.run_id, "implement").await;
    if let Err(e) = super::implement::run(
        w.state,
        w.msg,
        w.github,
        w.plan,
        w.branch,
        w.rules,
        w.repo_instructions,
        Some(&fix_feedback(&problems)),
        "medium",
        w.provider,
        usage,
        w.file_cache,
        Some(w.run_id),
        w.deadline,
        // Generated files may not be in the PR yet.
        super::write_guard::RoundFor::Build,
    )
    .await
    {
        warn!(run_id = w.run_id, error = %e, "Generator fix round failed");
    }
    let mut notes2 = Vec::new();
    let mut settled2 = Vec::new();
    let still = match regenerate(w, 1, &mut notes2, None, &mut settled2).await {
        Some(p) => stop_of(p)?,
        None => Vec::new(),
    };
    notes.extend(notes2);
    match still.first() {
        None => Ok(GateOk {
            notes,
            settled: normalized(settled.into_iter().chain(settled2).collect()),
        }),
        Some((g, inputs, why)) => Err(GateStop::Blocked(format!(
            "Stopped before opening a pull request: {}",
            block_reason(g, inputs, why)
        ))),
    }
}

// ── Lockfiles out of sync: repaired by code ─────────────────────────────────

/// What a lockfile repair came to (see `common::lockfile_sync`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LockRepair {
    /// Lockfiles their manager wrote, committed on the branch.
    pub written: Vec<String>,
    /// Lockfiles their manager ran on and left as they were.
    pub clean: Vec<String>,
    /// Lockfiles their manager couldn't write, each with why.
    pub failed: Vec<(String, String)>,
    /// Why nothing ran (no sandbox, no time, a refused command), when
    /// nothing did.
    pub not_run: Option<String>,
    /// After a merge of the base: why what was written isn't on the branch.
    pub(crate) held: Option<Held>,
}

impl LockRepair {
    fn not_run(why: impl Into<String>) -> Self {
        LockRepair {
            not_run: Some(why.into()),
            ..Default::default()
        }
    }

    /// One line for the run page and for what a fix round already tried.
    pub fn note(&self) -> String {
        if let Some(why) = &self.not_run {
            return format!("the lockfiles couldn't be regenerated here ({why})");
        }
        let mut parts = Vec::new();
        if !self.written.is_empty() {
            parts.push(format!(
                "regenerated {} with {} own package manager and committed {}",
                list(&self.written, 6),
                if self.written.len() == 1 {
                    "its"
                } else {
                    "their"
                },
                if self.written.len() == 1 {
                    "it"
                } else {
                    "them"
                },
            ));
        }
        if !self.clean.is_empty() {
            parts.push(format!(
                "{} already matched {}",
                list(&self.clean, 6),
                if self.clean.len() == 1 {
                    "its manifest"
                } else {
                    "their manifests"
                },
            ));
        }
        for (lock, why) in &self.failed {
            parts.push(format!("`{lock}` couldn't be written ({why})"));
        }
        if parts.is_empty() {
            "no lockfile reads a file this branch changes".to_string()
        } else {
            parts.join("; ")
        }
    }
}

/// The lockfiles to write again for a branch whose changed files are
/// `changed`: every lockfile the branch touches, and every lockfile whose
/// manifests it touches (a nested package's own, not its parent's).
pub fn lockfiles_to_repair(
    tree: &[String],
    changed: &[String],
) -> Vec<common::upgrade_notes::LockTool> {
    common::upgrade_notes::lock_tools(tree)
        .into_iter()
        .filter(|t| {
            let g = Generator {
                kind: GenKind::Lockfile,
                name: String::new(),
                command: String::new(),
                inputs: t.inputs.clone(),
                outputs: vec![t.lockfile.clone()],
            };
            !lockfile_hits(&g, changed).is_empty()
        })
        .collect()
}

/// A repair build's outcome as what to commit and what to say: a lockfile
/// whose manager exited 0 is written (when it changed) or clean; any other
/// is named with the end of its output. Only lockfiles are committed.
pub fn read_lock_repair(
    tools: &[common::upgrade_notes::LockTool],
    o: &CodegenOutcome,
) -> (Vec<(String, String)>, LockRepair) {
    use common::lockfile_sync as ls;
    if !o.ran {
        return (
            Vec::new(),
            LockRepair::not_run(common::truncate_str(o.output.trim(), 300)),
        );
    }
    let marks = ls::repair_marks(&o.output);
    if marks.is_empty() {
        // The build ended before any manager reported: no verdict on any
        // lockfile, and nothing to commit.
        let said = common::tail_str(o.output.trim(), 300);
        return (
            Vec::new(),
            LockRepair::not_run(if said.is_empty() {
                "the sandbox build gave no result".to_string()
            } else {
                format!("the sandbox build gave no result: {said}")
            }),
        );
    }
    let mut rep = LockRepair::default();
    let mut files = Vec::new();
    for (i, t) in tools.iter().enumerate() {
        match marks.iter().find(|(m, _)| *m == i).map(|(_, c)| *c) {
            Some(0) => match o.changed.iter().find(|(p, _)| *p == t.lockfile) {
                Some(f) => {
                    files.push(f.clone());
                    rep.written.push(t.lockfile.clone());
                }
                None => rep.clean.push(t.lockfile.clone()),
            },
            Some(code) => {
                let tail = ls::failure_tail(&o.output, i);
                rep.failed.push((
                    t.lockfile.clone(),
                    if tail.is_empty() {
                        format!("{} exited {code}", t.manager)
                    } else {
                        format!("{} exited {code}: {tail}", t.manager)
                    },
                ));
            }
            None => rep.failed.push((
                t.lockfile.clone(),
                format!("{} gave no result in the sandbox", t.manager),
            )),
        }
    }
    (files, rep)
}

/// Where a lockfile repair runs and commits.
pub(crate) struct LockJob<'a> {
    pub github: &'a GitHubClient,
    pub owner: &'a str,
    pub repo: &'a str,
    pub branch: &'a str,
    pub run_id: &'a str,
    pub sandbox: &'a crate::clients::sandbox::SandboxClient<'a>,
    pub node: Option<&'a str>,
    pub deadline: Option<std::time::Instant>,
    /// The build's number in this run (its S3 key).
    pub build_no: usize,
    pub message: &'a str,
}

/// The lockfiles the branch's changes call for and the one command that
/// writes them. `None` when the branch changes no manifest and no lockfile
/// (or its files can't be read).
pub(crate) async fn plan_lock_repair(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base: &str,
    branch: &str,
) -> Option<(Vec<common::upgrade_notes::LockTool>, String)> {
    let tree: Vec<String> = github
        .get_tree(owner, repo, branch)
        .await
        .ok()?
        .into_iter()
        .filter(|e| e.entry_type == "blob")
        .map(|e| e.path)
        .collect();
    let changed = super::plan_coverage::changed_files(github, owner, repo, base, branch).await?;
    let tools = lockfiles_to_repair(&tree, &changed);
    if tools.is_empty() {
        return None;
    }
    let cmd = common::lockfile_sync::repair_command(&tools);
    Some((tools, cmd))
}

/// Runs the repair build and commits the lockfiles it wrote, as one commit.
pub(crate) async fn run_lock_repair(
    job: &LockJob<'_>,
    tools: &[common::upgrade_notes::LockTool],
    cmd: &str,
) -> LockRepair {
    lock_repair(job, tools, cmd, None).await
}

/// [`run_lock_repair`]; `merged` when it follows a merge of the base.
async fn lock_repair(
    job: &LockJob<'_>,
    tools: &[common::upgrade_notes::LockTool],
    cmd: &str,
    merged: Option<&LockWork<'_>>,
) -> LockRepair {
    if !job.sandbox.has_time(job.deadline) {
        return LockRepair::not_run("this step has too little time left for a sandbox build");
    }
    let head = match job.github.get_ref(job.owner, job.repo, job.branch).await {
        Ok(h) => h,
        Err(e) => return LockRepair::not_run(format!("the branch head couldn't be read: {e}")),
    };
    let source = match job
        .sandbox
        .ensure_source(job.run_id, &head, || {
            job.github.download_tarball(job.owner, job.repo, &head)
        })
        .await
    {
        Ok(s) => s,
        Err(e) => return LockRepair::not_run(format!("the branch couldn't be snapshotted: {e}")),
    };
    let o = match job
        .sandbox
        .run_codegen(
            job.run_id,
            job.build_no,
            &source,
            cmd,
            job.node,
            &[],
            job.deadline,
        )
        .await
    {
        Ok(o) => o,
        Err(e) => return LockRepair::not_run(format!("the sandbox build didn't start: {e}")),
    };
    let (files, rep) = read_lock_repair(tools, &o);
    let sources = crate::clients::git_mode::archive_sources(&o.executable);
    commit_locks(job, files, &sources, rep, merged).await
}

/// Commits the lockfiles a build wrote. After a merge of the base the
/// branch is looked at once more: the build took minutes.
pub(crate) async fn commit_locks(
    job: &LockJob<'_>,
    files: Vec<(String, String)>,
    sources: &HashMap<String, crate::clients::github::GitEntry>,
    mut rep: LockRepair,
    merged: Option<&LockWork<'_>>,
) -> LockRepair {
    if files.is_empty() {
        return rep;
    }
    if let Some(w) = merged {
        if let Err(held) = may_write_still(w).await {
            rep.written.clear();
            rep.held = Some(held);
            return rep;
        }
    }
    let ops: Vec<FileOp> = files
        .into_iter()
        .map(|(path, content)| FileOp::Write { path, content })
        .collect();
    if let Err(e) = job
        .github
        .batch_write_from(job.owner, job.repo, job.branch, job.message, &ops, sources)
        .await
    {
        // Written in the sandbox, not on the branch: say so per lockfile.
        let why = format!("its commit was refused: {e}");
        rep.failed
            .extend(rep.written.drain(..).map(|l| (l, why.clone())));
    }
    rep
}

/// The deterministic repair for "lockfile out of sync", for any ticket:
/// every lockfile the branch's changes call for is written by its own
/// package manager in the sandbox and committed on `w.branch`. Says why
/// when nothing could run; never an error.
pub(crate) async fn repair_lockfiles(w: &Work<'_>, build_no: usize) -> LockRepair {
    repair_lockfiles_with(&sandbox_work(w), build_no).await
}

/// What a sandbox build needs of a run: less than a whole [`Work`], so a
/// path with no plan in hand (a stopped run's pull request, a merge of the
/// base) can run one.
pub(crate) struct LockWork<'a> {
    pub state: &'a crate::WorkerState,
    pub msg: &'a crate::models::TicketMessage,
    pub github: &'a GitHubClient,
    pub branch: &'a str,
    pub run_id: &'a str,
    pub deadline: Option<std::time::Instant>,
    pub provider: &'a crate::agent::provider::ModelProvider,
}

/// [`repair_lockfiles`], from the pieces it needs.
pub(crate) async fn repair_lockfiles_with(w: &LockWork<'_>, build_no: usize) -> LockRepair {
    let state = w.state;
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        return LockRepair::not_run("no sandbox is set up");
    }
    let (owner, name) = (&w.msg.repo_owner, &w.msg.repo_name);
    let Some((tools, cmd)) =
        plan_lock_repair(w.github, owner, name, &w.msg.base_branch, w.branch).await
    else {
        return LockRepair::default();
    };
    write_lockfiles(w, &tools, &cmd, build_no, false).await
}

/// Writes `tools`' lockfiles with their package managers in one sandbox
/// build (`cmd`) and commits the ones that changed, as one commit. The
/// team's agent permissions are asked first.
async fn write_lockfiles(
    w: &LockWork<'_>,
    tools: &[common::upgrade_notes::LockTool],
    cmd: &str,
    build_no: usize,
    after_merge: bool,
) -> LockRepair {
    let state = w.state;
    if state.config.sandbox_bucket_name.is_empty() || state.config.sandbox_project_name.is_empty() {
        return LockRepair::not_run("no sandbox is set up");
    }
    let (owner, name) = (&w.msg.repo_owner, &w.msg.repo_name);
    let gate = crate::agent::policy::gate(
        state,
        w.provider.scope.ctx(common::agent_policy::Agent::Coder),
        w.deadline,
    );
    match gate
        .check_command(cmd, "Regenerate the lockfiles with their package managers")
        .await
    {
        common::agent_policy::Outcome::Run { .. } => {}
        _ => return LockRepair::not_run("the team's agent permissions hold this command"),
    }
    let hosts: Vec<String> = kind_hosts(GenKind::Lockfile)
        .iter()
        .map(|h| h.to_string())
        .collect();
    let sandbox = crate::clients::sandbox::SandboxClient::new(
        &state.codebuild,
        &state.s3,
        &state.logs,
        &state.config.sandbox_bucket_name,
        &state.config.sandbox_project_name,
    )
    .with_egress(crate::agent::policy::sandbox_egress(state, &w.msg.team_id).await)
    .with_generator_hosts(hosts, vec![cmd.to_string()]);
    let node = super::detect_node_version(w.github, owner, name, w.branch).await;
    let conventions = super::load_git_conventions(state, &w.msg.team_id, &w.msg.ticket_id).await;
    let message = conventions.commit_message(
        &super::ticket_tokens(w.msg),
        "Regenerate the lockfiles with their package managers",
    );
    let rep = lock_repair(
        &LockJob {
            github: w.github,
            owner,
            repo: name,
            branch: w.branch,
            run_id: w.run_id,
            sandbox: &sandbox,
            node: node.as_deref(),
            deadline: w.deadline,
            build_no: 700 + build_no,
            message: &message,
        },
        tools,
        cmd,
        after_merge.then_some(w),
    )
    .await;
    info!(
        run_id = w.run_id,
        written = rep.written.len(),
        clean = rep.clean.len(),
        failed = rep.failed.len(),
        not_run = rep.not_run.as_deref().unwrap_or(""),
        "Lockfile repair"
    );
    rep
}

// ── After a merge of the base: the files their tools write ──────────────────

/// What writing a merge's tool-written files again came to. The merge took
/// the base's version of each (`pr::merge_plan`, `Regenerate`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rewritten {
    /// Files their tool wrote again, committed on the branch.
    pub written: Vec<String>,
    /// Files their tool ran on and left as the base has them.
    pub unchanged: Vec<String>,
    /// Files no tool wrote here, each with why: the base's version stands,
    /// and the pull request's checks show whether it fits.
    pub left: Vec<(String, String)>,
    /// Files left as the base has them because CoderHelm no longer writes to
    /// the branch.
    held: Vec<(Vec<String>, Held)>,
}

/// Why what a tool wrote after a merge of the base is not committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Held {
    /// What follows "because".
    pub why: String,
    /// The branch is shared now: no other file is written to it either.
    pub shared: bool,
}

impl Rewritten {
    /// Files CoderHelm did not write again, for one reason.
    pub(crate) fn hold(&mut self, paths: &[String], held: Held) {
        let paths = paths.iter().cloned();
        match self.held.iter_mut().find(|(_, h)| *h == held) {
            Some((all, _)) => all.extend(paths),
            None => self.held.push((paths.collect(), held)),
        }
    }

    /// Set once the branch turned out to be shared.
    pub(crate) fn stopped(&self) -> Option<Held> {
        let mut all = self.held.iter().map(|(_, h)| h);
        all.find(|h| h.shared).cloned()
    }

    /// A lockfile build's outcome ([`LockRepair`]) for the lockfiles it
    /// was asked to write.
    pub fn locks(&mut self, asked: &[String], rep: &LockRepair) {
        for lock in asked {
            if rep.written.contains(lock) {
                self.written.push(lock.clone());
            } else if rep.clean.contains(lock) {
                self.unchanged.push(lock.clone());
            } else if let (Some(held), false) =
                (&rep.held, rep.failed.iter().any(|(l, _)| l == lock))
            {
                self.hold(std::slice::from_ref(lock), held.clone());
            } else {
                let why = rep
                    .failed
                    .iter()
                    .find(|(l, _)| l == lock)
                    .map(|(_, why)| why.clone())
                    .or_else(|| rep.not_run.clone())
                    .unwrap_or_else(|| "its package manager gave no result".to_string());
                self.left.push((lock.clone(), why));
            }
        }
    }

    /// A generator ran to its end for the files `its` it writes: the ones
    /// among the files its build `changed` were written again, the others
    /// it left as they are.
    pub fn ran(&mut self, its: &[String], changed: &[String]) {
        for p in its {
            let seen = normalize_path(p);
            if changed.iter().any(|c| normalize_path(c) == seen) {
                self.written.push(p.clone());
            } else {
                self.unchanged.push(p.clone());
            }
        }
    }

    /// A generator did not run to its end for the files `its` it writes.
    pub fn not_written(&mut self, its: &[String], why: &str) {
        self.left
            .extend(its.iter().map(|p| (p.clone(), why.to_string())));
    }

    /// One line for the run page: what the merge did with the files a
    /// tool writes.
    pub fn note(&self, base: &str) -> String {
        let mut parts = Vec::new();
        if !self.written.is_empty() {
            parts.push(format!(
                "{} written again by {} and committed",
                list(&self.written, 6),
                if self.written.len() == 1 {
                    "its own tool"
                } else {
                    "their own tools"
                },
            ));
        }
        if !self.unchanged.is_empty() {
            parts.push(format!(
                "{} left as `{base}` has {} by {}",
                list(&self.unchanged, 6),
                if self.unchanged.len() == 1 {
                    "it"
                } else {
                    "them"
                },
                if self.unchanged.len() == 1 {
                    "its own tool, which ran and changed nothing"
                } else {
                    "their own tools, which ran and changed nothing"
                },
            ));
        }
        for (path, why) in &self.left {
            parts.push(format!(
                "`{path}` as `{base}` has it, not written again here ({}); the pull request's \
                 checks show whether it fits the merged work",
                common::truncate_str(why.lines().next().unwrap_or(why).trim(), 200)
            ));
        }
        let mut note = format!(
            "The merge of `{base}` took `{base}`'s version of the files a tool writes, never a \
             model's merge of them"
        );
        if !parts.is_empty() {
            note = format!("{note}: {}", parts.join("; "));
        }
        note.push('.');
        for (paths, held) in &self.held {
            let locks = paths
                .iter()
                .all(|p| common::lockfile_sync::lock_manager(p).is_some());
            let (them, tool) = match (paths.len(), locks) {
                (1, true) => ("it", "its package manager"),
                (1, false) => ("it", "its own tool"),
                (_, true) => ("them", "their package managers"),
                (_, false) => ("them", "their own tools"),
            };
            note.push_str(&format!(
                " CoderHelm didn't write {} again, because {}. If the checks fail on {them}, \
                 write {them} with {tool}.",
                list(paths, 6),
                held.why
            ));
        }
        note
    }
}

/// Whether CoderHelm still writes to the branch it brought the base into, or
/// why not (`shared_branch`): others can come to work from it while a tool
/// runs. What GitHub doesn't answer is asked once more.
async fn may_write_still(w: &LockWork<'_>) -> Result<(), Held> {
    use super::shared_branch::{check_for, SharedBranch, Why};
    let unread = "it couldn't read whether others work from this branch";
    let mut again = true;
    loop {
        let Err(e) = check_for(w.state, w.github, w.msg, w.branch).await else {
            return Ok(());
        };
        if let Some(s) = e.downcast_ref::<SharedBranch>() {
            let why = match s.why {
                Why::Unread => unread.to_string(),
                _ => format!("the branch is now {}", s.why),
            };
            return Err(Held { why, shared: true });
        }
        warn!(run_id = w.run_id, branch = w.branch, error = %e, "Whether the branch is shared can't be read");
        if !std::mem::take(&mut again) {
            let why = unread.to_string();
            return Err(Held { why, shared: false });
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// The build numbers of a merge's rewrite in its run (its S3 keys), apart
/// from the generator check's and the lockfile repairs'.
const MERGE_BUILD: usize = 60;

/// After a conflicted merge of the base took the base's version of `paths`
/// (the files a tool writes): each is written again by its tool in the
/// sandbox, at the merged head, and what the tool wrote is committed.
/// Lockfiles first, each by its package manager, so a generator's install
/// reads a lockfile that fits the merged manifests; then the repository's
/// own generators. What can't be written here is said with why and stands
/// as the base has it; never an error, and never a model.
pub(crate) async fn rewrite_after_merge(w: &LockWork<'_>, paths: &[String]) -> Rewritten {
    let mut out = Rewritten::default();
    if paths.is_empty() {
        return out;
    }
    let (owner, name) = (&w.msg.repo_owner, &w.msg.repo_name);
    let repo = load(w.github, owner, name, w.branch).await;
    let locks: Vec<common::upgrade_notes::LockTool> = common::upgrade_notes::lock_tools(&repo.tree)
        .into_iter()
        .filter(|t| paths.contains(&t.lockfile))
        .collect();
    if !locks.is_empty() {
        let asked: Vec<String> = locks.iter().map(|t| t.lockfile.clone()).collect();
        let cmd = common::lockfile_sync::repair_command(&locks);
        let rep = write_lockfiles(w, &locks, &cmd, MERGE_BUILD, true).await;
        out.locks(&asked, &rep);
    }
    let gens = detect(&repo);
    let writes = |g: &Generator| -> Vec<String> {
        paths
            .iter()
            .filter(|p| names_output(g, p))
            .cloned()
            .collect()
    };
    if out.stopped().is_none() && gens.iter().any(|g| !writes(g).is_empty()) {
        let scripts_cmd = super::detect_codegen_command(w.github, owner, name, w.branch).await;
        let env = super::load_codegen_env(w.state, &w.msg.team_id, owner, name).await;
        let hosts = required_hosts(&repo, &env);
        let cmds = generator_commands(&repo);
        let net = Network {
            hosts: &hosts,
            cmds: &cmds,
        };
        let build = Build {
            repo: &repo,
            scripts_cmd: &scripts_cmd,
            env: &env,
            net: &net,
            after_merge: true,
        };
        let mut shared: Option<Ran> = None;
        // Every file the builds changed: a shared run names its files once.
        let mut changed: Vec<String> = Vec::new();
        let mut ran_for: Vec<Vec<String>> = Vec::new();
        for (i, g) in gens.iter().enumerate() {
            let its = writes(g);
            if its.is_empty() {
                continue;
            }
            match run_generator(w, g, &build, &mut shared, MERGE_BUILD + 1 + i).await {
                Ran::Regenerated(files) => {
                    changed.extend(files);
                    ran_for.push(its);
                }
                Ran::Failed(why, _) => out.not_written(&its, &format!("`{}`: {why}", g.name)),
                Ran::Blocked(f) => out.not_written(&its, &f.reason()),
                Ran::OutOfTime => out.not_written(
                    &its,
                    "this step had too little time left for a sandbox build",
                ),
                Ran::NotRun(why) => out.not_written(&its, &why),
                Ran::Held(held) => {
                    out.hold(&its, held);
                    if out.stopped().is_some() {
                        break;
                    }
                }
            }
        }
        for its in &ran_for {
            out.ran(its, &changed);
        }
    }
    // A path no tool writes at the merged head (its generator went with
    // the base's changes): the base's version is what there is.
    let said = |p: &String| {
        out.written.contains(p)
            || out.unchanged.contains(p)
            || out.left.iter().any(|(l, _)| l == p)
            || out.held.iter().any(|(all, _)| all.contains(p))
    };
    let unsaid: Vec<String> = paths.iter().filter(|p| !said(p)).cloned().collect();
    match out.stopped() {
        Some(held) if !unsaid.is_empty() => out.hold(&unsaid, held),
        _ => out.not_written(&unsaid, "no tool of the merged repository writes it"),
    }
    out
}

/// The registries a lockfile's package manager reads.
pub(crate) fn lockfile_hosts() -> Vec<String> {
    kind_hosts(GenKind::Lockfile)
        .iter()
        .map(|h| h.to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo(files: &[(&str, &str)], extra_tree: &[&str]) -> RepoFiles {
        let mut tree: Vec<String> = files.iter().map(|(p, _)| p.to_string()).collect();
        tree.extend(extra_tree.iter().map(|p| p.to_string()));
        RepoFiles {
            tree,
            files: files
                .iter()
                .map(|(p, t)| (p.to_string(), t.to_string()))
                .collect(),
        }
    }

    fn changed(p: &[&str]) -> Vec<String> {
        p.iter().map(|s| s.to_string()).collect()
    }

    /// A conflicted merge hands a file to its tool only when the tool names
    /// it: a lockfile, a file a generator's config names. A folder a
    /// generator writes into never claims a person's file in it: the merge
    /// would take the base's version of that file, and the tool would never
    /// write the branch's work back.
    #[test]
    fn a_tool_claims_only_the_files_it_names() {
        let yml = "schema: schema.graphql\ndocuments: \"src/**/*.graphql\"\ngenerates:\n  src/:\n    preset: near-operation-file\n    presetConfig:\n      extension: .generated.ts\n  src/gql/types.ts:\n    plugins:\n      - typescript\n";
        let tools = tools_in(&repo(
            &[("codegen.yml", yml)],
            &["package.json", "pnpm-lock.yaml", "src/cart/cart.tsx"],
        ));
        let by = |p: &str| writer_of(&tools, p).map(|g| g.name.clone());
        assert_eq!(
            by("pnpm-lock.yaml").as_deref(),
            Some("pnpm lockfile `pnpm-lock.yaml`")
        );
        assert_eq!(by("src/gql/types.ts").as_deref(), Some("graphql-codegen"));
        // The preset writes beside the operations, under `src/`: a person's
        // file there is the merge's, never the tool's.
        assert_eq!(by("src/cart/cart.tsx"), None);
        assert_eq!(by("package.json"), None);
        // A wildcard for the file's name, or a folder, names no file.
        let g = Generator {
            kind: GenKind::OpenApi,
            name: "orval".into(),
            command: "npx orval".into(),
            inputs: Vec::new(),
            outputs: vec![
                "src/api/*.ts".into(),
                "gen/**".into(),
                "out/".into(),
                "src/api/client.ts".into(),
                "apps/web/**/sanity.types.ts".into(),
            ],
        };
        assert!(names_output(&g, "src/api/client.ts"));
        assert!(names_output(&g, "apps/web/src/lib/sanity.types.ts"));
        for p in ["src/api/cart.ts", "gen/models/cart.ts", "out/cart.ts"] {
            assert!(!names_output(&g, p), "{p}");
        }
    }

    /// A security fix's manifest change, or a lockfile changed by hand,
    /// is answered by the lockfile's own package manager, run on its own
    /// (no frozen install first); a nested lockfile's folder is its own.
    #[test]
    fn a_security_fix_lockfile_is_written_by_its_package_manager() {
        let tree: Vec<String> = [
            "package.json",
            "pnpm-lock.yaml",
            "apps/web/package.json",
            "lambdas/resize/package.json",
            "lambdas/resize/package-lock.json",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let gens = lockfile_generators(&tree);
        assert_eq!(gens.len(), 2);
        let root = gens
            .iter()
            .find(|g| g.outputs == ["pnpm-lock.yaml"])
            .unwrap();
        assert_eq!(root.kind, GenKind::Lockfile);
        assert_eq!(
            lockfile_hits(root, &changed(&["apps/web/package.json", "src/a.ts"])),
            changed(&["apps/web/package.json"])
        );
        assert!(lockfile_hits(root, &changed(&["lambdas/resize/package.json"])).is_empty());
        // Edited by hand: written again by the manager.
        assert_eq!(
            lockfile_hits(root, &changed(&["pnpm-lock.yaml"])),
            changed(&["pnpm-lock.yaml"])
        );
        let cmd = sandbox_command(&tree, root);
        assert!(cmd.contains("pnpm install --lockfile-only --ignore-scripts"));
        assert!(!cmd.contains("--frozen-lockfile"), "{cmd}");
        let lambda = gens
            .iter()
            .find(|g| g.outputs == ["lambdas/resize/package-lock.json"])
            .unwrap();
        assert_eq!(
            lockfile_hits(lambda, &changed(&["lambdas/resize/package.json"])),
            changed(&["lambdas/resize/package.json"])
        );
        assert!(sandbox_command(&tree, lambda)
            .starts_with("cd 'lambdas/resize' && npm install --package-lock-only"));
    }

    #[test]
    fn globs() {
        assert!(glob_match(
            "**/schemaTypes/**",
            "studio/schemaTypes/blocks/hero.ts"
        ));
        assert!(glob_match("src/**/*.{ts,tsx}", "src/a/b/c.tsx"));
        assert!(!glob_match("src/**/*.{ts,tsx}", "src/a/b/c.js"));
        assert!(glob_match("./schema.graphql", "schema.graphql"));
        assert!(glob_match("src/gql/", "src/gql/graphql.ts"));
        assert!(glob_match("**/*.proto", "api/v1/user.proto"));
        assert!(!glob_match("*.ts", "src/a.ts"));
    }

    /// A common layout: the generator runs in `apps/studio` and its
    /// config writes `../web/src/lib/sanity/sanity.types.ts`. Every output
    /// path is in the one spelling the diff and the plan use.
    #[test]
    fn a_generator_writing_outside_its_directory_names_the_real_path() {
        assert_eq!(
            normalize_path("apps/studio/../web/src/lib/sanity/sanity.types.ts"),
            "apps/web/src/lib/sanity/sanity.types.ts"
        );
        assert_eq!(normalize_path("./a/./b//c/"), "a/b/c/");
        assert_eq!(normalize_path("../x"), "../x");
        assert_eq!(
            under("apps/studio", "../web/src/lib/sanity/sanity.types.ts"),
            "apps/web/src/lib/sanity/sanity.types.ts"
        );
        let r = repo(
            &[
                (
                    "apps/studio/package.json",
                    r#"{"scripts":{"typegen":"sanity schema extract && sanity typegen generate"}}"#,
                ),
                (
                    "apps/studio/sanity-typegen.json",
                    r#"{"path":"../web/src/**/*.{ts,tsx}","schema":"schema.json","generates":"../web/src/lib/sanity/sanity.types.ts"}"#,
                ),
            ],
            &[
                "apps/studio/schemaTypes/blocks/hero.ts",
                "apps/studio/schema.json",
                "apps/web/src/lib/sanity/sanity.types.ts",
            ],
        );
        let gens = detect(&r);
        let g = gens
            .iter()
            .find(|g| g.kind == GenKind::Sanity)
            .expect("the studio's typegen");
        assert!(
            g.outputs
                .contains(&"apps/web/src/lib/sanity/sanity.types.ts".to_string()),
            "{:?}",
            g.outputs
        );
        assert!(
            g.outputs.iter().all(|o| !o.contains("..")),
            "{:?}",
            g.outputs
        );
        // Matching works whichever way a path is spelled.
        assert!(glob_match(
            "apps/studio/../web/src/lib/sanity/sanity.types.ts",
            "apps/web/src/lib/sanity/sanity.types.ts"
        ));
        // Both files the build changed are its outputs: nothing missing.
        let committed = changed(&[
            "apps/studio/schemaTypes/blocks/hero.ts",
            "apps/studio/schema.json",
            "apps/web/src/lib/sanity/sanity.types.ts",
        ]);
        assert!(!outputs_missing(g, &committed));
        // Without the types file, the reason names its real path.
        let why = not_run_reason(g, "no sandbox");
        assert!(
            why.contains("apps/web/src/lib/sanity/sanity.types.ts"),
            "{why}"
        );
        assert!(!why.contains("studio/../web"), "{why}");
        // What the generator check settles, and what it means for a task.
        let settled = normalized(g.outputs.clone());
        assert!(is_settled(
            &settled,
            "apps/web/src/lib/sanity/sanity.types.ts"
        ));
        assert!(is_settled(
            &settled,
            "apps/studio/../web/src/lib/sanity/sanity.types.ts"
        ));
        assert!(!is_settled(&settled, "apps/web/src/app/page.tsx"));
    }

    #[test]
    fn a_file_the_sandbox_could_not_hand_back_is_named() {
        let why = dropped_reason(&[
            "`apps/web/src/lib/sanity/sanity.types.ts` (60 MB, over the 50 MB cap)".to_string(),
        ]);
        assert!(why.contains("couldn't be brought back from the sandbox"));
        assert!(why.contains("apps/web/src/lib/sanity/sanity.types.ts"));
    }

    /// A step without time for the build never fails the run: the gate
    /// says it needs time (the run continues in a fresh step at this gate),
    /// never "couldn't run here (not enough time left)".
    #[test]
    fn a_gate_without_time_needs_a_step_not_a_failure() {
        assert_eq!(stop_of(Pass::OutOfTime), Err(GateStop::NeedsTime));
        assert!(out_of_time("codegen exceeded the time budget", || true));
        assert!(out_of_time(
            "not enough time left before the pass deadline to run codegen",
            || true
        ));
        assert!(
            out_of_time("snapshot failed", || false),
            "no runway left now"
        );
        assert!(!out_of_time("snapshot failed", || true));
        // CodeBuild's own timeout is the sandbox's failure, not this step's.
        assert!(!out_of_time(
            crate::clients::sandbox::CODEGEN_TIMED_OUT,
            || true
        ));
        let src = include_str!("generators.rs");
        let run = &src[src.find("async fn run_in_sandbox(").unwrap()..];
        let run = &run[..run.find("\n}\n").unwrap()];
        assert!(run.contains("return Ran::OutOfTime;"));
        assert!(!run.contains("Ran::NotRun(\"not enough time left\""));
    }

    /// The implement work changing a generator's inputs is what makes the
    /// worker run it right after the step (`after_step`), and the late gate
    /// verifies without a second build when nothing it reads changed since.
    #[test]
    fn implement_writing_generator_inputs_triggers_the_generator() {
        let r = repo(
            &[
                (
                    "package.json",
                    r#"{"scripts":{"typegen":"sanity schema extract && sanity typegen generate"}}"#,
                ),
                (
                    "sanity-typegen.json",
                    r#"{"path":"./src/**/*.{ts,tsx}","schema":"schema.json","generates":"./src/sanity.types.ts"}"#,
                ),
            ],
            &[
                "src/sanity.types.ts",
                "studio/schemaTypes/blocks/gallery.ts",
            ],
        );
        let gens = detect(&r);
        let step_wrote = changed(&["studio/schemaTypes/blocks/gallery.ts", "README.md"]);
        let hit = affected(&gens, &step_wrote);
        assert_eq!(
            hit.len(),
            1,
            "the step's schema edit triggers the generator"
        );
        assert!(reads_any(hit[0].0, &step_wrote));
        // Since the run at the fresh head only the generator's own output
        // and files it doesn't read changed: verify only.
        assert!(!reads_any(
            hit[0].0,
            &changed(&["src/sanity.types.ts", "README.md"])
        ));
        // A step that touched no input runs nothing.
        assert!(affected(&gens, &changed(&["README.md"])).is_empty());
        // The worker runs it itself, not through the coder's run_codegen.
        let src = include_str!("generators.rs");
        let after = &src[src.find("pub async fn after_step(").unwrap()..];
        let after = &after[..after.find("\n}\n").unwrap()];
        assert!(after.contains("regenerate(w, 0, &mut notes, None,"));
    }

    /// The observed case: a CMS schema changed, the typegen script exists,
    /// the generated types didn't change.
    #[test]
    fn npm_script_typegen_fixture() {
        let r = repo(
            &[
                (
                    "package.json",
                    r#"{"scripts":{"dev":"next dev","typegen":"sanity schema extract && sanity typegen generate"}}"#,
                ),
                (
                    "sanity-typegen.json",
                    r#"{"path":"./src/**/*.{ts,tsx}","schema":"schema.json","generates":"./src/sanity.types.ts"}"#,
                ),
            ],
            &[
                "pnpm-lock.yaml",
                "src/sanity.types.ts",
                "studio/schemaTypes/blocks/gallery.ts",
            ],
        );
        let gens = detect(&r);
        assert_eq!(gens.len(), 1, "{gens:?}");
        let g = &gens[0];
        assert_eq!(g.kind, GenKind::Sanity);
        assert_eq!(g.command, "pnpm run typegen");
        assert_eq!(
            sandbox_command(&r.tree, g),
            "corepack enable && pnpm install --frozen-lockfile && pnpm run typegen"
        );
        let diff = changed(&[
            "studio/schemaTypes/blocks/gallery.ts",
            "studio/schemaTypes/index.ts",
        ]);
        let hit = affected(&gens, &diff);
        assert_eq!(hit.len(), 1);
        assert_eq!(hit[0].1.len(), 2);
        assert!(outputs_missing(g, &diff));
        let why = block_reason(g, &hit[0].1, "its generated files were not regenerated.");
        assert!(why.contains("`pnpm run typegen`"));
        assert!(why.contains("gallery.ts"));
        // Regenerated: nothing missing.
        let mut with_types = diff.clone();
        with_types.push("src/sanity.types.ts".into());
        assert!(!outputs_missing(g, &with_types));
        // A change that touches no input affects nothing.
        assert!(affected(&gens, &changed(&["README.md"])).is_empty());
        // Editing only the generated file is not an input change.
        assert!(affected(&gens, &changed(&["src/sanity.types.ts"])).is_empty());
    }

    #[test]
    fn graphql_codegen_yaml_fixture() {
        let yml = "overwrite: true\nschema: \"schema.graphql\"\ndocuments:\n  - \"src/**/*.graphql\"\n  - \"src/queries/**/*.ts\"\ngenerates:\n  src/gql/graphql.ts:\n    plugins:\n      - typescript\n  ./src/gql/introspection.json:\n    plugins:\n      - introspection\n";
        let r = repo(
            &[("codegen.yml", yml)],
            &["schema.graphql", "package-lock.json"],
        );
        let gens = detect(&r);
        assert_eq!(gens.len(), 1);
        let g = &gens[0];
        assert_eq!(g.kind, GenKind::GraphqlCodegen);
        assert!(
            g.inputs.contains(&"schema.graphql".to_string()),
            "{:?}",
            g.inputs
        );
        assert!(g.inputs.contains(&"src/**/*.graphql".to_string()));
        assert_eq!(
            g.outputs,
            vec!["src/gql/graphql.ts", "src/gql/introspection.json"]
        );
        let diff = changed(&["src/queries/user.ts"]);
        assert_eq!(affected(&gens, &diff).len(), 1);
        assert!(outputs_missing(g, &diff));
        assert!(!outputs_missing(
            g,
            &changed(&["src/queries/user.ts", "src/gql/graphql.ts"])
        ));
        assert!(sandbox_command(&r.tree, g).contains("npx graphql-codegen --config codegen.yml"));
    }

    #[test]
    fn graphql_codegen_ts_fixture_through_a_script() {
        let ts = "import type { CodegenConfig } from '@graphql-codegen/cli';\n\nconst config: CodegenConfig = {\n  schema: 'https://api.example.com/graphql',\n  documents: ['app/**/*.tsx', 'lib/**/*.ts'],\n  generates: {\n    './lib/gql/': {\n      preset: 'client',\n    },\n  },\n};\nexport default config;\n";
        let r = repo(
            &[
                (
                    "web/package.json",
                    r#"{"scripts":{"codegen":"graphql-codegen --config codegen.ts"}}"#,
                ),
                ("web/codegen.ts", ts),
            ],
            &[],
        );
        let gens = detect(&r);
        assert_eq!(gens.len(), 1, "{gens:?}");
        let g = &gens[0];
        assert_eq!(g.command, "cd web && npm run codegen");
        // A remote schema is not a file input; the documents are.
        assert!(
            g.inputs.contains(&"web/app/**/*.tsx".to_string()),
            "{:?}",
            g.inputs
        );
        assert!(!g.inputs.iter().any(|i| i.contains("https")));
        assert_eq!(g.outputs, vec!["web/lib/gql/"]);
        assert_eq!(affected(&gens, &changed(&["web/app/page.tsx"])).len(), 1);
        assert!(!outputs_missing(
            g,
            &changed(&["web/app/page.tsx", "web/lib/gql/graphql.ts"])
        ));
    }

    #[test]
    fn prisma_openapi_protobuf_and_documented_rules() {
        let r = repo(
            &[
                ("package.json", r#"{"scripts":{"generate:api":"openapi-typescript spec/openapi.yaml -o src/api/schema.d.ts","db:generate":"prisma generate"}}"#),
                ("prisma/schema.prisma", "model User { id Int @id }"),
                ("proto/buf.gen.yaml", "version: v2\nplugins:\n  - remote: buf.build/protocolbuffers/go\n    out: gen/go\n"),
                ("AGENTS.md", "## Rules\n- Regenerate the client with `make client` after changing `api/spec/**`.\n- Use tabs.\n"),
            ],
            &[],
        );
        let gens = detect(&r);
        let by = |k: GenKind| gens.iter().find(|g| g.kind == k).cloned();
        let api = gens
            .iter()
            .find(|g| g.command.contains("generate:api"))
            .unwrap();
        assert_eq!(api.inputs, vec!["spec/openapi.yaml"]);
        assert_eq!(api.outputs, vec!["src/api/schema.d.ts"]);
        let prisma = gens
            .iter()
            .find(|g| g.command.contains("db:generate"))
            .unwrap();
        assert_eq!(prisma.inputs, vec!["prisma/schema.prisma"]);
        // The script already runs prisma: the schema file isn't a second one.
        assert_eq!(gens.iter().filter(|g| g.kind == GenKind::Prisma).count(), 1);
        let buf = by(GenKind::Protobuf).unwrap();
        assert_eq!(buf.inputs, vec!["proto/**/*.proto"]);
        assert_eq!(buf.outputs, vec!["proto/gen/go/"]);
        let doc = by(GenKind::Documented).unwrap();
        assert_eq!(doc.command, "make client");
        assert_eq!(doc.inputs, vec!["api/spec/**"]);
        assert_eq!(affected(&gens, &changed(&["api/spec/users.yaml"])).len(), 1);
        // Unknown outputs never block on their own; the sandbox run decides.
        assert!(!outputs_missing(&doc, &changed(&["api/spec/users.yaml"])));
        assert_eq!(sandbox_command(&r.tree, &doc), "make client");
    }

    #[test]
    fn scripts_that_generate_nothing_known_are_not_guessed() {
        let r = repo(
            &[(
                "package.json",
                r#"{"scripts":{"generate":"node scripts/sitemap.js","build":"next build"}}"#,
            )],
            &[],
        );
        assert!(detect(&r).is_empty());
        assert!(is_generator_script("gen:types"));
        assert!(is_generator_script("sanity:typegen"));
        assert!(!is_generator_script("build"));
    }

    #[test]
    fn only_manifests_configs_and_docs_are_read() {
        let tree = changed(&[
            "package.json",
            "node_modules/x/package.json",
            "apps/studio/package.json",
            "apps/studio/sanity-typegen.json",
            "codegen.yml",
            "AGENTS.md",
            "src/index.ts",
        ]);
        let c = candidate_files(&tree);
        assert!(c.contains(&"apps/studio/sanity-typegen.json".to_string()));
        assert!(!c.iter().any(|p| p.contains("node_modules")));
        assert!(!c.contains(&"src/index.ts".to_string()));
    }

    #[test]
    fn package_script_generators_run_through_the_workers_codegen_command() {
        let g = |c: &str| Generator {
            kind: GenKind::Sanity,
            name: c.into(),
            command: c.into(),
            inputs: vec![],
            outputs: vec![],
        };
        assert!(is_script(&g("pnpm run typegen")));
        assert!(is_script(&g("cd apps/studio && npm run codegen")));
        assert!(!is_script(&g("npx graphql-codegen --config codegen.yml")));
        assert!(!is_script(&g("make client")));
        // Sanity's own config files are read for the env values they need.
        assert_eq!(
            candidate_files(&["apps/studio/sanity.cli.ts".to_string()]).len(),
            1
        );
    }

    #[test]
    fn run_codegen_runs_every_generator_from_the_root() {
        let r = repo(
            &[
                (
                    "codegen.yml",
                    "schema: schema.graphql\ngenerates:\n  src/gql.ts:\n    plugins: []\n",
                ),
                ("prisma/schema.prisma", "model A { id Int @id }"),
            ],
            &["package.json", "package-lock.json"],
        );
        assert_eq!(
            all_command(&r).unwrap(),
            "npm ci --no-audit --no-fund && (npx graphql-codegen --config codegen.yml) && (npx prisma generate --schema prisma/schema.prisma)"
        );
        assert!(all_command(&RepoFiles::default()).is_none());
    }

    fn sanity_gen() -> Generator {
        Generator {
            kind: GenKind::Sanity,
            name: "npm run typegen".into(),
            command: "npm run typegen".into(),
            inputs: vec!["**/schemaTypes/**".into()],
            outputs: vec!["src/sanity.types.ts".into()],
        }
    }

    /// The observed case: a new block in the CMS schema, the generated
    /// union without it, and its props typed by hand in the component.
    #[test]
    fn a_new_schema_type_must_be_generated_and_imported() {
        let g = sanity_gen();
        let files = vec![
            (
                "studio/schemaTypes/blocks/gallery.ts".to_string(),
                "added".to_string(),
                "@@\n+import { defineType } from 'sanity'\n+export default defineType({\n+  name: 'gallery',\n+  type: 'object',\n+  fields: [{ name: 'title', type: 'string' }],\n+})\n".to_string(),
            ),
            (
                "src/components/blocks/Gallery.tsx".to_string(),
                "added".to_string(),
                "@@\n+export interface GalleryProps {\n+  title?: string\n+}\n+export function Gallery(p: GalleryProps) {}\n".to_string(),
            ),
        ];
        let owned = owned_types(&g, &files);
        assert_eq!(owned.len(), 1);
        assert_eq!(owned[0].type_name, "Gallery");
        let stale = vec![(
            "src/sanity.types.ts".to_string(),
            "export type Hero = { _type: \"hero\" }\nexport type Block = Hero\n".to_string(),
        )];
        let p = ownership_problems(&g, &files, &stale);
        assert_eq!(p.len(), 2, "{p:?}");
        assert!(p[0].contains("has no `Gallery`"));
        assert!(p[1].contains("declares `GalleryProps` by hand"));
        assert!(p[1].contains("from `src/sanity.types.ts`"));

        // Regenerated, and the component builds on the generated type.
        let fresh = vec![(
            "src/sanity.types.ts".to_string(),
            "export type Gallery = { _type: \"gallery\"; title?: string }\n".to_string(),
        )];
        let mut good = files.clone();
        good[1].2 = "@@\n+import type { Gallery } from '@/sanity.types'\n+export type GalleryProps = Gallery & { className?: string }\n".into();
        assert!(ownership_problems(&g, &good, &fresh).is_empty());
        // An unrelated type is never flagged.
        let other = vec![(
            "src/components/Nav.tsx".to_string(),
            "modified".to_string(),
            "@@\n+type NavProps = { open: boolean }\n".to_string(),
        )];
        assert!(hand_typed(&owned, &g, &other).is_empty());
    }

    #[test]
    fn schema_languages_name_their_new_types() {
        assert_eq!(
            added_types(
                GenKind::GraphqlCodegen,
                "modified",
                "@@\n+type Gallery {\n+  id: ID!\n+}\n+extend type Query { x: Int }\n"
            ),
            vec!["Gallery".to_string()]
        );
        assert_eq!(
            added_types(GenKind::Prisma, "modified", "@@\n+model Booking {\n"),
            vec!["Booking".to_string()]
        );
        assert_eq!(
            added_types(
                GenKind::Sanity,
                "modified",
                "@@\n   fields: [\n+    defineField({ name: 'caption', type: 'string' }),\n"
            ),
            Vec::<String>::new()
        );
        assert_eq!(type_name_of("gallery-block"), "GalleryBlock");
        assert_eq!(type_name_of("galleryBlock"), "GalleryBlock");
    }

    #[test]
    fn typegen_settings_in_the_sanity_cli_config_are_read() {
        let r = repo(
            &[
                (
                    "package.json",
                    r#"{"scripts":{"typegen":"sanity schema extract && sanity typegen generate"}}"#,
                ),
                (
                    "sanity.cli.ts",
                    "export default defineCliConfig({\n  typegen: {\n    path: './app/**/*.{ts,tsx}',\n    generates: './app/types/cms.generated.ts',\n  },\n})\n",
                ),
            ],
            &["studio/schemaTypes/gallery.ts"],
        );
        let gens = detect(&r);
        assert_eq!(
            gens[0].outputs,
            vec!["app/types/cms.generated.ts".to_string()]
        );
        assert!(outputs_missing(
            &gens[0],
            &changed(&["studio/schemaTypes/gallery.ts"])
        ));
        assert!(!outputs_missing(
            &gens[0],
            &changed(&[
                "studio/schemaTypes/gallery.ts",
                "app/types/cms.generated.ts"
            ])
        ));
    }

    #[test]
    fn the_fix_round_names_the_generator_and_its_outputs() {
        let g = Generator {
            kind: GenKind::Documented,
            name: "npm run typegen".into(),
            command: "npm run typegen".into(),
            inputs: vec!["schemas/**".into()],
            outputs: vec!["sanity.types.ts".into()],
        };
        let fb = fix_feedback(&[(
            g,
            vec!["schemas/a.ts".into()],
            "its generated files were not regenerated.".into(),
        )]);
        assert!(fb.contains("`npm run typegen`"));
        assert!(fb.contains("run_codegen"));
        assert!(fb.contains("`sanity.types.ts`"));
    }

    /// The observed case: a monorepo's studio typegen script extracts the
    /// schema through the CMS API, which the default allowlist doesn't list.
    #[test]
    fn a_cms_generator_build_reaches_the_cms_api_and_nothing_else() {
        let r = repo(
            &[
                ("package.json", r#"{"scripts":{"dev":"turbo dev"}}"#),
                (
                    "apps/studio/package.json",
                    r#"{"scripts":{"typegen":"sanity schema extract --enforce-required-fields && sanity typegen generate"}}"#,
                ),
            ],
            &["pnpm-lock.yaml"],
        );
        let env = vec![
            ("SANITY_STUDIO_PROJECT_ID".to_string(), "abc123".to_string()),
            (
                "SANITY_STUDIO_DATASET".to_string(),
                "production".to_string(),
            ),
        ];
        assert_eq!(
            required_hosts(&r, &env),
            vec!["api.sanity.io".to_string(), "apicdn.sanity.io".to_string()]
        );
        // The project's own API host is a subdomain the entry covers.
        assert!(common::agent_policy::sandbox::domain_allowed(
            &required_hosts(&r, &env),
            "abc123.api.sanity.io"
        ));
        assert_eq!(generator_commands(&r), vec!["pnpm run typegen".to_string()]);
    }

    #[test]
    fn remote_schemas_and_engines_are_named_by_host() {
        let r = repo(
            &[
                (
                    "codegen.ts",
                    "const config = {\n  schema: `https://${process.env.PROJECT_ID}.api.example.io/v1/graphql/${process.env.DATASET}/default`,\n  documents: ['src/**/*.graphql'],\n  generates: { './src/gql/': { preset: 'client' } },\n}\nexport default config\n",
                ),
                ("prisma/schema.prisma", "generator client {}"),
            ],
            &[],
        );
        let hosts = required_hosts(&r, &[]);
        assert!(hosts.contains(&"api.example.io".to_string()), "{hosts:?}");
        assert!(
            hosts.contains(&"binaries.prisma.sh".to_string()),
            "{hosts:?}"
        );
        // A URL in the codegen environment (a schema endpoint set there).
        let env = vec![
            (
                "SCHEMA_URL".to_string(),
                "https://graph.vendor.example/graphql".to_string(),
            ),
            ("DATASET".to_string(), "production".to_string()),
        ];
        assert!(required_hosts(&r, &env).contains(&"graph.vendor.example".to_string()));
        // Local, numeric and templated hosts are never added.
        assert_eq!(url_host("http://localhost:4000/graphql"), None);
        assert_eq!(url_host("http://10.0.0.5/graphql"), None);
        assert_eq!(url_host("https://${HOST}/graphql"), None);
        assert_eq!(
            url_host("'https://user@Api.Example.com:8443/x':"),
            Some("api.example.com".into())
        );
        // A repository with no generator adds nothing.
        assert!(required_hosts(&repo(&[("package.json", "{}")], &[]), &[]).is_empty());
    }

    #[test]
    fn a_generator_that_did_not_run_is_not_said_to_have_failed_the_change() {
        let why = not_run_reason(&sanity_gen(), "not enough time left");
        assert!(why.contains("couldn't run here"));
        assert!(why.contains("not enough time left"));
        assert!(!why.contains("were not regenerated"));
    }
}
