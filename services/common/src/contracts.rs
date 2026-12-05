//! The installation's contract index: for every repository of a team's
//! GitHub installation, the contracts it exposes and the ones it uses, so
//! a run knows which other repositories a change reaches before it plans,
//! codes or reviews, the way a senior developer who knows the whole system
//! would.
//!
//! A contract is anything one repository offers another:
//!
//! - an HTTP **endpoint** (a route it defines; a request another makes),
//! - a **GraphQL** root field (a schema's `Query`, `Mutation` or
//!   `Subscription` field; an operation that asks for it),
//! - an **event** or queue message (a topic it publishes; one it
//!   subscribes to),
//! - a **package** (the name its manifest gives it; a dependency on it),
//!   and the **symbols** other repositories import from it (shared types
//!   and functions),
//! - an **environment** variable (set in infrastructure or config; read in
//!   code).
//!
//! **Built with the code graph.** The code graph's index pass
//! (`worker::passes::code_graph`) already downloads the repository at its
//! default branch on a first build and re-reads only the changed files on
//! each push. The same pass extracts each file's contracts ([`extract`],
//! plain patterns, no model) and writes the repository's [`Record`] in one
//! item: a push replaces only the changed files' entries
//! ([`Record::replace_files`]). Nothing is rebuilt on a schedule.
//!
//! **Read in one query.** Every record of a team sits in one partition
//! (`pk = XC#{team}`, `sk = REPO#{owner/name}`, gzipped JSON), so the whole
//! installation's index is one paginated query, kept in memory for
//! [`KEEP_SECS`] per team ([`team_index`]). What a change reaches is then
//! worked out in memory ([`Index::links`]), never by searching every
//! repository per request.
//!
//! **Bounded.** A file over [`MAX_FILE_BYTES`] is skipped, a pass scans at
//! most [`MAX_SCAN_FILES`] files, a file contributes at most
//! [`MAX_PER_FILE`] entries and a repository at most [`MAX_ENTRIES`]; a
//! record over [`MAX_BODY_BYTES`] gzipped drops environment reads first,
//! then imported symbols, until it fits. Imported symbols are kept only for
//! packages some repository of the installation exposes, so a repository's
//! imports of public libraries cost nothing.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// A file larger than this is not read for contracts.
pub const MAX_FILE_BYTES: usize = 256 * 1024;
/// Files one index pass reads for contracts at most.
pub const MAX_SCAN_FILES: usize = 6_000;
/// Entries one file contributes at most.
pub const MAX_PER_FILE: usize = 80;
/// Entries one repository's record holds at most.
pub const MAX_ENTRIES: usize = 4_000;
/// The largest record stored (gzipped bytes): DynamoDB's item limit is 400 KB.
pub const MAX_BODY_BYTES: usize = 300_000;
/// How long a team's index is kept in memory between reads.
pub const KEEP_SECS: u64 = 600;
/// Links one question returns at most.
pub const MAX_LINKS: usize = 40;

/// The tool every loop is offered to ask the index.
pub const TOOL: &str = "find_consumers";
/// The heading under which a plan or a pull request says how a contract
/// change stays compatible with the consumers it doesn't update.
pub const COMPAT_HEADING: &str = "## Compatibility";

// ── Entries ────────────────────────────────────────────────────────────────

/// What kind of contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Endpoint,
    Graphql,
    Event,
    Package,
    Symbol,
    Env,
}

impl Kind {
    pub fn word(self) -> &'static str {
        match self {
            Kind::Endpoint => "endpoint",
            Kind::Graphql => "GraphQL field",
            Kind::Event => "event",
            Kind::Package => "package",
            Kind::Symbol => "imported symbol",
            Kind::Env => "environment variable",
        }
    }
}

/// Whether a repository offers the contract or relies on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Exposes,
    Uses,
}

/// One contract one file exposes or uses, at its line.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Entry {
    #[serde(rename = "k")]
    pub kind: Kind,
    /// The contract's key: a normalized path (`/books/{}`), `Query.books`,
    /// a topic, a package name, `package#Symbol`, a variable name.
    #[serde(rename = "n")]
    pub key: String,
    #[serde(rename = "s")]
    pub side: Side,
    #[serde(rename = "f")]
    pub file: String,
    #[serde(rename = "l")]
    pub line: u32,
    /// The HTTP method when known, else empty.
    #[serde(rename = "d", default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

impl Entry {
    fn new(kind: Kind, key: impl Into<String>, side: Side, file: &str, line: usize) -> Self {
        Entry {
            kind,
            key: key.into(),
            side,
            file: file.to_string(),
            line: line as u32,
            detail: String::new(),
        }
    }

    fn with(mut self, detail: &str) -> Self {
        self.detail = detail.to_uppercase();
        self
    }

    /// `file:line`.
    pub fn at(&self) -> String {
        format!("{}:{}", self.file, self.line)
    }

    /// The contract as people read it (`GET /books/{}`, `Query.books`).
    pub fn label(&self) -> String {
        match (self.kind, self.detail.is_empty()) {
            (Kind::Endpoint, false) if self.detail != "*" => {
                format!("{} {}", self.detail, self.key)
            }
            _ => self.key.clone(),
        }
    }
}

// ── What is read ───────────────────────────────────────────────────────────

const SKIP_DIRS: [&str; 14] = [
    "node_modules/",
    "vendor/",
    "dist/",
    "build/",
    "target/",
    ".git/",
    ".next/",
    "coverage/",
    "__pycache__/",
    "generated/",
    "__generated__/",
    ".venv/",
    "out/",
    "fixtures/",
];

const CODE_EXT: [&str; 18] = [
    "ts", "tsx", "js", "jsx", "mjs", "cjs", "py", "rs", "go", "java", "kt", "rb", "php", "cs",
    "graphql", "gql", "vue", "svelte",
];

fn name_of(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn ext_of(path: &str) -> &str {
    let n = name_of(path);
    n.rsplit_once('.').map(|(_, e)| e).unwrap_or("")
}

fn is_manifest(path: &str) -> bool {
    let n = name_of(path);
    matches!(
        n,
        "package.json" | "Cargo.toml" | "pyproject.toml" | "go.mod"
    ) || (n.starts_with("requirements") && n.ends_with(".txt"))
}

fn is_env_file(path: &str) -> bool {
    let n = name_of(path);
    matches!(
        n,
        ".env.example" | ".env.sample" | ".env.template" | ".env.defaults"
    )
}

fn is_config(path: &str) -> bool {
    let e = ext_of(path);
    let n = name_of(path);
    e == "tf"
        || ((e == "yml" || e == "yaml")
            && (n.starts_with("docker-compose")
                || n.starts_with("compose")
                || n == "serverless.yml"
                || n == "template.yaml"
                || n == "app.yaml"
                || path.contains("k8s/")
                || path.contains("helm/")
                || path.contains("deploy/")
                || path.contains("infra/")
                || path.contains("kubernetes/")))
}

/// Whether a file of a repository is read for contracts.
pub fn scans(path: &str) -> bool {
    let p = format!("/{path}");
    if SKIP_DIRS.iter().any(|d| p.contains(&format!("/{d}"))) {
        return false;
    }
    let n = name_of(path);
    if n.ends_with(".min.js") || n.ends_with(".d.ts") || n.ends_with(".map") {
        return false;
    }
    is_manifest(path) || is_env_file(path) || is_config(path) || CODE_EXT.contains(&ext_of(path))
}

// ── Extraction ─────────────────────────────────────────────────────────────

fn re(p: &str) -> Regex {
    Regex::new(p).expect("contract pattern")
}

static ROUTE_JS: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"\b(?:app|router|server|fastify|hono|routes|route|r|express)\s*\.\s*(get|post|put|patch|delete|all|options|head)\s*\(\s*['"`](/[^'"`\s]*)['"`]"#,
    )
});
static ROUTE_PY: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"@\s*\w+\s*\.\s*(get|post|put|patch|delete|route|api_route)\s*\(\s*[rf]?['"](/[^'"]*)['"]"#,
    )
});
static ROUTE_ATTR: LazyLock<Regex> =
    LazyLock::new(|| re(r#"#\[\s*(get|post|put|patch|delete)\s*\(\s*"(/[^"]*)""#));
static ROUTE_AXUM: LazyLock<Regex> =
    LazyLock::new(|| re(r#"\.route\s*\(\s*"(/[^"]*)"\s*,\s*(get|post|put|patch|delete)?"#));
static ROUTE_GO: LazyLock<Regex> =
    LazyLock::new(|| re(r#"\.(GET|POST|PUT|PATCH|DELETE|HandleFunc|Handle)\s*\(\s*"(/[^"]*)""#));
static ROUTE_SPRING: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"@(Get|Post|Put|Patch|Delete|Request)Mapping\s*\(\s*(?:value\s*=\s*|path\s*=\s*)?"(/[^"]*)""#,
    )
});
static CALL: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"(?:\$fetch|\bfetch|\bky|\buseSWR|\b(?:axios|api|apiClient|client|http|https|request|requests|httpx|session|this\.http|\w+Client|\w+Api)\s*\.\s*(get|post|put|patch|delete|request|head))\s*(?:<[^>()]*>)?\s*\(\s*[fr]?['"`]([^'"`]+)['"`]"#,
    )
});
static GQL_TYPE: LazyLock<Regex> =
    LazyLock::new(|| re(r"(?m)^\s*(?:extend\s+)?type\s+(Query|Mutation|Subscription)\b[^{]*\{"));
static GQL_FIELD: LazyLock<Regex> = LazyLock::new(|| re(r"^\s*([A-Za-z_]\w*)\s*[(:]"));
static GQL_OP: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"\b(query|mutation|subscription)\b\s*[A-Za-z_]?\w*\s*(?:\([^)]*\))?\s*(?:@\w+\s*)*\{\s*(?:[A-Za-z_]\w*\s*:\s*)?([A-Za-z_]\w*)",
    )
});
static PUBLISH: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"\b(?:publish\w*|produce\w*|enqueue\w*|send_?[Ee]vent|putEvents?)\s*\(\s*['"`]([A-Za-z0-9_.:/\-]{3,})['"`]"#,
    )
});
static SUBSCRIBE: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"\b(?:subscribe\w*|consume\w*|listen\w*|on_?[Ee]vent)\s*\(\s*['"`]([A-Za-z0-9_.:/\-]{3,})['"`]"#,
    )
});
static TOPIC_FIELD: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"\b(?:topic|topicName|TopicName|queueName|QueueName|DetailType|detail_type|eventName|event_name)\s*[:=]\s*['"]([A-Za-z0-9_.:/\-]{3,})['"]"#,
    )
});
static TOPICS_LIST: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"(?:\btopics\s*[:=]\s*\[|"detail-type"\s*:\s*\[|@KafkaListener\s*\(\s*topics\s*=\s*\{?|@(?:Sqs|Rabbit|Jms)Listener\s*\(\s*(?:queues\s*=\s*|value\s*=\s*)?\{?)\s*['"]([A-Za-z0-9_.:/\-]{3,})['"]"#,
    )
});
static ENV_READ: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r#"(?:process\.env\.|import\.meta\.env\.|process\.env\[\s*['"]|os\.environ(?:\.get)?\s*[\[(]\s*['"]|os\.getenv\s*\(\s*['"]|env::var(?:_os)?\s*\(\s*"|System\.getenv\s*\(\s*"|os\.Getenv\s*\(\s*"|ENV\[\s*['"])([A-Z][A-Z0-9_]{2,})"#,
    )
});
static ENV_SET: LazyLock<Regex> = LazyLock::new(|| {
    re(r#"^\s*(?:-\s*)?(?:name:\s*)?["']?([A-Z][A-Z0-9_]{2,})["']?\s*(?:[:=]|$)"#)
});
static IMPORT_JS: LazyLock<Regex> =
    LazyLock::new(|| re(r#"import\s+(?:type\s+)?\{([^}]*)\}\s*from\s*['"]([^'".][^'"]*)['"]"#));
static IMPORT_PY: LazyLock<Regex> =
    LazyLock::new(|| re(r"(?m)^\s*from\s+([A-Za-z_][\w.]*)\s+import\s+\(?([\w, \t]+)"));
static USE_RS: LazyLock<Regex> = LazyLock::new(|| {
    re(r"(?m)^\s*(?:pub\s+)?use\s+([a-z_][a-z0-9_]*)::(?:[\w:]*::)?(\{[^}]*\}|[A-Za-z_]\w*)")
});

/// Variables nearly every service reads: never a contract between two of
/// them.
const COMMON_ENV: [&str; 26] = [
    "NODE_ENV",
    "PORT",
    "HOST",
    "PATH",
    "HOME",
    "DEBUG",
    "LOG_LEVEL",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "TZ",
    "LANG",
    "PWD",
    "USER",
    "SHELL",
    "ENV",
    "ENVIRONMENT",
    "STAGE",
    "RUST_LOG",
    "PYTHONPATH",
    "GITHUB_TOKEN",
    "HOSTNAME",
    "TERM",
    "TMPDIR",
    "VERCEL_ENV",
    "NEXT_RUNTIME",
    "CI",
];

/// A request or route path, normalized: the host and query left out, each
/// parameter (`:id`, `{id}`, `<id>`, `[id]`, `${id}`) written `{}`, lower
/// case. `None` for anything that isn't a path with at least one segment.
pub fn norm_path(raw: &str) -> Option<String> {
    let mut s = raw.trim();
    if let Some(i) = s.find("://") {
        let rest = &s[i + 3..];
        s = &rest[rest.find('/')?..];
    }
    while s.starts_with("${") {
        s = &s[s.find('}')? + 1..];
    }
    if !s.starts_with('/') || s.starts_with("//") {
        return None;
    }
    let s = s.split(['?', '#']).next()?;
    let segs: Vec<String> = s
        .split('/')
        .filter(|x| !x.is_empty())
        .filter(|x| !(x.starts_with('(') && x.ends_with(')')))
        .map(|seg| {
            let param = seg.starts_with(':')
                || seg.contains("${")
                || (seg.starts_with('{') && seg.ends_with('}'))
                || (seg.starts_with('<') && seg.ends_with('>'))
                || (seg.starts_with('[') && seg.ends_with(']'))
                || seg == "*";
            if param {
                "{}".to_string()
            } else {
                seg.to_lowercase()
            }
        })
        .collect();
    if segs.is_empty() || segs.iter().any(|s| s.contains(' ')) {
        return None;
    }
    Some(format!("/{}", segs.join("/")))
}

/// Whether two normalized paths name the same endpoint: the same segments
/// (`{}` matching any), or the shorter one, of two segments or more, the
/// tail of the longer (a client calling through a base path like `/api`).
pub fn paths_match(a: &str, b: &str) -> bool {
    let sa: Vec<&str> = a.split('/').filter(|x| !x.is_empty()).collect();
    let sb: Vec<&str> = b.split('/').filter(|x| !x.is_empty()).collect();
    let (short, long) = if sa.len() <= sb.len() {
        (&sa, &sb)
    } else {
        (&sb, &sa)
    };
    if short.is_empty() || (short.len() != long.len() && short.len() < 2) {
        return false;
    }
    let tail = &long[long.len() - short.len()..];
    let same = short
        .iter()
        .zip(tail.iter())
        .all(|(x, y)| x == y || *x == "{}" || *y == "{}");
    // Two paths of parameters alone say nothing.
    same && short.iter().any(|s| *s != "{}")
}

/// A package name as it is matched: lower case, `-` and `_` alike.
pub fn norm_package(name: &str) -> String {
    name.trim().to_lowercase().replace('-', "_")
}

/// The package an import names: `@scope/name` or the first segment.
fn package_of_import(spec: &str) -> Option<String> {
    let spec = spec.trim();
    if spec.is_empty() || spec.starts_with('.') || spec.starts_with('/') || spec.contains(':') {
        return None;
    }
    let mut parts = spec.split('/');
    let first = parts.next()?;
    let base = if first.starts_with('@') {
        format!("{first}/{}", parts.next()?)
    } else {
        first.to_string()
    };
    Some(norm_package(&base))
}

fn line_at(src: &str, offset: usize) -> usize {
    src[..offset.min(src.len())]
        .bytes()
        .filter(|b| *b == b'\n')
        .count()
        + 1
}

fn names_in(list: &str) -> Vec<String> {
    list.split(',')
        .filter_map(|n| {
            let n = n.trim().trim_start_matches("type ").trim();
            let n = n.split(" as ").next().unwrap_or(n).trim();
            let ok = !n.is_empty()
                && n != "self"
                && n != "*"
                && n.chars().all(|c| c.is_alphanumeric() || c == '_');
            ok.then(|| n.to_string())
        })
        .collect()
}

/// Every contract `source` (the file at `path`) exposes or uses. Imported
/// symbols are kept only for packages `keep` accepts (those the
/// installation exposes), so imports of public libraries cost nothing.
pub fn extract(path: &str, source: &str, keep: &dyn Fn(&str) -> bool) -> Vec<Entry> {
    if source.len() > MAX_FILE_BYTES {
        return Vec::new();
    }
    let mut out: Vec<Entry> = Vec::new();
    if is_manifest(path) {
        manifest(path, source, &mut out);
    } else if is_env_file(path) || is_config(path) {
        for (i, l) in source.lines().enumerate() {
            if let Some(c) = ENV_SET.captures(l) {
                let k = &c[1];
                if !COMMON_ENV.contains(&k) {
                    out.push(Entry::new(Kind::Env, k, Side::Exposes, path, i + 1));
                }
            }
        }
        events(path, source, &mut out);
    } else {
        routes(path, source, &mut out);
        graphql(path, source, &mut out);
        events(path, source, &mut out);
        for c in ENV_READ.captures_iter(source) {
            let k = &c[1];
            if !COMMON_ENV.contains(&k) {
                let at = line_at(source, c.get(1).map(|m| m.start()).unwrap_or(0));
                out.push(Entry::new(Kind::Env, k, Side::Uses, path, at));
            }
        }
        imports(path, source, keep, &mut out);
    }
    out.sort();
    out.dedup_by(|a, b| {
        a.kind == b.kind && a.key == b.key && a.side == b.side && a.detail == b.detail
    });
    out.sort_by_key(|e| e.line);
    out.truncate(MAX_PER_FILE);
    out
}

fn routes(path: &str, src: &str, out: &mut Vec<Entry>) {
    // File-system routes: Next.js `app/**/route.ts` and `pages/api/**`.
    let p = format!("/{path}");
    if let Some(i) = p.find("/app/") {
        let rest = &p[i + 4..];
        if let Some(dir) = rest
            .strip_suffix("/route.ts")
            .or_else(|| rest.strip_suffix("/route.js"))
        {
            if let Some(k) = norm_path(dir) {
                for m in ["GET", "POST", "PUT", "PATCH", "DELETE"] {
                    let pat = format!("export async function {m}");
                    let pat2 = format!("export function {m}");
                    if let Some(o) = src.find(&pat).or_else(|| src.find(&pat2)) {
                        out.push(
                            Entry::new(Kind::Endpoint, &k, Side::Exposes, path, line_at(src, o))
                                .with(m),
                        );
                    }
                }
            }
        }
    }
    if let Some(i) = p.find("/pages/api/") {
        let rest = &p[i + 6..];
        let rest = rest.rsplit_once('.').map(|(r, _)| r).unwrap_or(rest);
        let rest = rest.strip_suffix("/index").unwrap_or(rest);
        if let Some(k) = norm_path(rest) {
            out.push(Entry::new(Kind::Endpoint, k, Side::Exposes, path, 1).with("*"));
        }
    }
    let mut defined_lines: BTreeSet<usize> = BTreeSet::new();
    for (rx, m_ix, p_ix) in [
        (&*ROUTE_JS, 1, 2),
        (&*ROUTE_PY, 1, 2),
        (&*ROUTE_ATTR, 1, 2),
        (&*ROUTE_GO, 1, 2),
        (&*ROUTE_SPRING, 1, 2),
    ] {
        for c in rx.captures_iter(src) {
            let Some(k) = norm_path(&c[p_ix]) else {
                continue;
            };
            let method = match c[m_ix].to_lowercase().as_str() {
                "route" | "api_route" | "all" | "handlefunc" | "handle" | "request" => {
                    "*".to_string()
                }
                m => m.to_string(),
            };
            let at = line_at(src, c.get(0).map(|m| m.start()).unwrap_or(0));
            defined_lines.insert(at);
            out.push(Entry::new(Kind::Endpoint, k, Side::Exposes, path, at).with(&method));
        }
    }
    for c in ROUTE_AXUM.captures_iter(src) {
        let Some(k) = norm_path(&c[1]) else {
            continue;
        };
        let method = c.get(2).map(|m| m.as_str()).unwrap_or("*");
        let at = line_at(src, c.get(0).map(|m| m.start()).unwrap_or(0));
        defined_lines.insert(at);
        out.push(Entry::new(Kind::Endpoint, k, Side::Exposes, path, at).with(method));
    }
    for c in CALL.captures_iter(src) {
        let at = line_at(src, c.get(0).map(|m| m.start()).unwrap_or(0));
        if defined_lines.contains(&at) {
            continue;
        }
        let Some(k) = norm_path(&c[2]) else {
            continue;
        };
        let method = c
            .get(1)
            .map(|m| m.as_str())
            .filter(|m| *m != "request")
            .unwrap_or("*");
        out.push(Entry::new(Kind::Endpoint, k, Side::Uses, path, at).with(method));
    }
}

fn graphql(path: &str, src: &str, out: &mut Vec<Entry>) {
    let gql_file = matches!(ext_of(path), "graphql" | "gql");
    if !gql_file
        && !src.contains("gql`")
        && !src.contains("graphql(")
        && !src.contains("type Query")
    {
        return;
    }
    // The schema: each root type's fields.
    for c in GQL_TYPE.captures_iter(src) {
        let root = c[1].to_string();
        let start = c.get(0).map(|m| m.end()).unwrap_or(0);
        let mut depth = 1usize;
        for (line, l) in (line_at(src, start)..).zip(src[start..].lines()) {
            if depth == 1 {
                if let Some(f) = GQL_FIELD.captures(l) {
                    out.push(Entry::new(
                        Kind::Graphql,
                        format!("{root}.{}", &f[1]),
                        Side::Exposes,
                        path,
                        line,
                    ));
                }
            }
            depth += l.matches(['{', '(']).count();
            depth = depth.saturating_sub(l.matches(['}', ')']).count());
            if depth == 0 {
                break;
            }
        }
    }
    // The operations: each one's first root field.
    for c in GQL_OP.captures_iter(src) {
        let root = match &c[1] {
            "query" => "Query",
            "mutation" => "Mutation",
            _ => "Subscription",
        };
        let at = line_at(src, c.get(2).map(|m| m.start()).unwrap_or(0));
        out.push(Entry::new(
            Kind::Graphql,
            format!("{root}.{}", &c[2]),
            Side::Uses,
            path,
            at,
        ));
    }
}

fn events(path: &str, src: &str, out: &mut Vec<Entry>) {
    let lines: Vec<&str> = src.lines().collect();
    let around = |at: usize| -> String {
        let lo = at.saturating_sub(3);
        let hi = (at + 1).min(lines.len());
        lines[lo..hi].join("\n").to_lowercase()
    };
    for c in PUBLISH.captures_iter(src) {
        let at = line_at(src, c.get(1).map(|m| m.start()).unwrap_or(0));
        out.push(Entry::new(Kind::Event, &c[1], Side::Exposes, path, at));
    }
    for c in SUBSCRIBE.captures_iter(src) {
        let at = line_at(src, c.get(1).map(|m| m.start()).unwrap_or(0));
        out.push(Entry::new(Kind::Event, &c[1], Side::Uses, path, at));
    }
    for c in TOPICS_LIST.captures_iter(src) {
        let at = line_at(src, c.get(1).map(|m| m.start()).unwrap_or(0));
        out.push(Entry::new(Kind::Event, &c[1], Side::Uses, path, at));
    }
    for c in TOPIC_FIELD.captures_iter(src) {
        let at = line_at(src, c.get(1).map(|m| m.start()).unwrap_or(0));
        let near = around(at);
        let side = if [
            "subscribe",
            "consumer",
            "listen",
            "handler",
            "trigger",
            "rule",
        ]
        .iter()
        .any(|w| near.contains(w))
        {
            Side::Uses
        } else {
            Side::Exposes
        };
        out.push(Entry::new(Kind::Event, &c[1], side, path, at));
    }
}

fn imports(path: &str, src: &str, keep: &dyn Fn(&str) -> bool, out: &mut Vec<Entry>) {
    let mut add = |pkg: &str, names: Vec<String>, at: usize| {
        if !keep(pkg) {
            return;
        }
        for n in names {
            out.push(Entry::new(
                Kind::Symbol,
                format!("{pkg}#{n}"),
                Side::Uses,
                path,
                at,
            ));
        }
    };
    match ext_of(path) {
        "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" | "vue" | "svelte" => {
            for c in IMPORT_JS.captures_iter(src) {
                if let Some(pkg) = package_of_import(&c[2]) {
                    let at = line_at(src, c.get(0).map(|m| m.start()).unwrap_or(0));
                    add(&pkg, names_in(&c[1]), at);
                }
            }
        }
        "py" => {
            for c in IMPORT_PY.captures_iter(src) {
                let pkg = norm_package(c[1].split('.').next().unwrap_or(""));
                let at = line_at(src, c.get(0).map(|m| m.start()).unwrap_or(0));
                add(&pkg, names_in(&c[2]), at);
            }
        }
        "rs" => {
            for c in USE_RS.captures_iter(src) {
                let krate = &c[1];
                if matches!(krate, "crate" | "self" | "super" | "std" | "core" | "alloc") {
                    continue;
                }
                let list = c[2].trim_start_matches('{').trim_end_matches('}');
                let at = line_at(src, c.get(0).map(|m| m.start()).unwrap_or(0));
                add(&norm_package(krate), names_in(list), at);
            }
        }
        _ => {}
    }
}

fn find_line(src: &str, needle: &str) -> usize {
    src.find(needle).map(|o| line_at(src, o)).unwrap_or(1)
}

fn manifest(path: &str, src: &str, out: &mut Vec<Entry>) {
    let n = name_of(path);
    if n == "package.json" {
        let Ok(v) = serde_json::from_str::<Value>(src) else {
            return;
        };
        if let Some(name) = v["name"].as_str().filter(|s| !s.is_empty()) {
            out.push(Entry::new(
                Kind::Package,
                norm_package(name),
                Side::Exposes,
                path,
                find_line(src, "\"name\""),
            ));
        }
        for sec in ["dependencies", "devDependencies", "peerDependencies"] {
            for dep in v[sec].as_object().into_iter().flat_map(|o| o.keys()) {
                out.push(Entry::new(
                    Kind::Package,
                    norm_package(dep),
                    Side::Uses,
                    path,
                    find_line(src, &format!("\"{dep}\"")),
                ));
            }
        }
        return;
    }
    if n == "go.mod" {
        let mut in_require = false;
        for (i, l) in src.lines().enumerate() {
            let t = l.trim();
            if let Some(m) = t.strip_prefix("module ") {
                out.push(Entry::new(
                    Kind::Package,
                    norm_package(m.trim()),
                    Side::Exposes,
                    path,
                    i + 1,
                ));
            } else if t.starts_with("require (") {
                in_require = true;
            } else if in_require && t == ")" {
                in_require = false;
            } else if let Some(dep) =
                t.strip_prefix("require ")
                    .or(if in_require { Some(t) } else { None })
            {
                if let Some(name) = dep.split_whitespace().next().filter(|s| !s.is_empty()) {
                    out.push(Entry::new(
                        Kind::Package,
                        norm_package(name),
                        Side::Uses,
                        path,
                        i + 1,
                    ));
                }
            }
        }
        return;
    }
    if n.starts_with("requirements") {
        for (i, l) in src.lines().enumerate() {
            let t = l.trim();
            if t.is_empty() || t.starts_with('#') || t.starts_with('-') {
                continue;
            }
            let name: String = t
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '-' || *c == '_' || *c == '.')
                .collect();
            if !name.is_empty() {
                out.push(Entry::new(
                    Kind::Package,
                    norm_package(&name),
                    Side::Uses,
                    path,
                    i + 1,
                ));
            }
        }
        return;
    }
    // Cargo.toml and pyproject.toml: the package's name, and each
    // dependency table's names (or a list's).
    let mut section = String::new();
    let mut in_list = false;
    for (i, l) in src.lines().enumerate() {
        let t = l.trim();
        if t.starts_with('[') && !in_list {
            section = t.trim_matches(['[', ']']).to_string();
            continue;
        }
        let named = matches!(section.as_str(), "package" | "project" | "tool.poetry");
        if named {
            if let Some(v) = t.strip_prefix("name") {
                let v = v
                    .trim_start()
                    .trim_start_matches('=')
                    .trim()
                    .trim_matches('"');
                if !v.is_empty() {
                    out.push(Entry::new(
                        Kind::Package,
                        norm_package(v),
                        Side::Exposes,
                        path,
                        i + 1,
                    ));
                }
                continue;
            }
        }
        let deps_table = section.ends_with("dependencies");
        if deps_table && !t.is_empty() && !t.starts_with('#') {
            let name: String = t
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '-' || *c == '_')
                .collect();
            if !name.is_empty() && name != "python" {
                out.push(Entry::new(
                    Kind::Package,
                    norm_package(&name),
                    Side::Uses,
                    path,
                    i + 1,
                ));
            }
        }
        if named && t.starts_with("dependencies") && t.contains('[') {
            in_list = !t.contains(']');
            continue;
        }
        if in_list {
            if t.starts_with(']') {
                in_list = false;
                continue;
            }
            let name: String = t
                .trim_matches(['"', '\'', ','])
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '-' || *c == '_' || *c == '.')
                .collect();
            if !name.is_empty() {
                out.push(Entry::new(
                    Kind::Package,
                    norm_package(&name),
                    Side::Uses,
                    path,
                    i + 1,
                ));
            }
        }
    }
}

// ── A repository's record ──────────────────────────────────────────────────

/// One repository's contracts, stamped with the commit they describe.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub repo: String,
    #[serde(default)]
    pub commit: String,
    #[serde(default)]
    pub entries: Vec<Entry>,
    /// The head commit each file's entries were read at (only files that
    /// have entries, so it stays within the record's own bound).
    #[serde(default, rename = "h", skip_serializing_if = "BTreeMap::is_empty")]
    pub heads: BTreeMap<String, String>,
}

impl Record {
    /// The record with `files`' entries replaced by `fresh` (a push: only
    /// the changed files; a deleted file's go), then held to
    /// [`MAX_ENTRIES`].
    pub fn replace_files(&mut self, files: &[String], fresh: Vec<Entry>) {
        let gone: BTreeSet<&str> = files.iter().map(String::as_str).collect();
        self.entries.retain(|e| !gone.contains(e.file.as_str()));
        self.entries.extend(fresh);
        self.entries
            .sort_by(|a, b| (&a.file, a.line).cmp(&(&b.file, b.line)));
        self.cap(MAX_ENTRIES);
    }

    /// At most `max` entries: environment reads go first, then imported
    /// symbols, then environment settings; exposures are kept longest.
    fn cap(&mut self, max: usize) {
        for (kind, side) in [
            (Kind::Env, Side::Uses),
            (Kind::Symbol, Side::Uses),
            (Kind::Env, Side::Exposes),
            (Kind::Event, Side::Uses),
            (Kind::Endpoint, Side::Uses),
        ] {
            if self.entries.len() <= max {
                return;
            }
            let over = self.entries.len() - max;
            let mut dropped = 0;
            self.entries.retain(|e| {
                if dropped < over && e.kind == kind && e.side == side {
                    dropped += 1;
                    false
                } else {
                    true
                }
            });
        }
        self.entries.truncate(max);
    }

    /// The record as stored: gzipped JSON, at most [`MAX_BODY_BYTES`]
    /// (entries trimmed the way [`Record::replace_files`] trims them).
    pub fn to_body(&self) -> Vec<u8> {
        let mut r = self.clone();
        loop {
            let body = crate::app_map::gzip(&serde_json::to_vec(&r).unwrap_or_default());
            if body.len() <= MAX_BODY_BYTES || r.entries.is_empty() {
                return body;
            }
            let keep = r.entries.len() * 3 / 4;
            r.cap(keep);
        }
    }

    pub fn from_body(bytes: &[u8]) -> Option<Record> {
        let raw = crate::app_map::gunzip(bytes, 16 * MAX_BODY_BYTES)?;
        serde_json::from_slice(&raw).ok()
    }

    /// The packages this repository exposes, with the folder each covers.
    pub fn packages(&self) -> Vec<(String, String)> {
        self.entries
            .iter()
            .filter(|e| e.kind == Kind::Package && e.side == Side::Exposes)
            .map(|e| {
                let dir = e.file.rsplit_once('/').map(|(d, _)| d).unwrap_or("");
                (e.key.clone(), dir.to_string())
            })
            .collect()
    }

    /// The package `path` belongs to: the deepest manifest folder holding it.
    pub fn package_of(&self, path: &str) -> Option<String> {
        self.packages()
            .into_iter()
            .filter(|(_, dir)| dir.is_empty() || path.starts_with(&format!("{dir}/")))
            .max_by_key(|(_, dir)| dir.len())
            .map(|(p, _)| p)
    }
}

// ── The installation's index ───────────────────────────────────────────────

/// Which way a link points from the files asked about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Direction {
    /// Another repository uses what these files expose.
    Consumer,
    /// These files use what another repository exposes.
    Producer,
}

/// A contract between a file of the repository asked about and a file of
/// another repository of the installation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Link {
    pub direction: Direction,
    pub kind: Kind,
    /// The contract as people read it.
    pub contract: String,
    /// `file:line` in the repository asked about.
    pub here: String,
    /// The other repository (`owner/name`).
    pub repo: String,
    /// `file:line` there.
    pub at: String,
}

impl Link {
    /// One line naming both ends.
    pub fn line(&self) -> String {
        match self.direction {
            Direction::Consumer => format!(
                "{} `{}` (here at {}) is used by {} at {}",
                self.kind.word(),
                self.contract,
                self.here,
                self.repo,
                self.at
            ),
            Direction::Producer => format!(
                "{} `{}` (used here at {}) is exposed by {} at {}",
                self.kind.word(),
                self.contract,
                self.here,
                self.repo,
                self.at
            ),
        }
    }

    /// The same line for a public repository's readers when the other end
    /// is private: no repository name and no path, only what kind of place.
    pub fn line_without_names(&self) -> String {
        match self.direction {
            Direction::Consumer => format!(
                "{} `{}` (here at {}) is used in a private repository of the installation",
                self.kind.word(),
                self.contract,
                self.here
            ),
            Direction::Producer => format!(
                "{} `{}` (used here at {}) is exposed by a private repository of the installation",
                self.kind.word(),
                self.contract,
                self.here
            ),
        }
    }
}

/// Every repository's record, read at once.
#[derive(Debug, Clone, Default)]
pub struct Index {
    pub records: Vec<Record>,
}

fn same_repo(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn keys_match(kind: Kind, a: &str, b: &str) -> bool {
    match kind {
        Kind::Endpoint => paths_match(a, b),
        _ => a == b,
    }
}

impl Index {
    pub fn record(&self, repo: &str) -> Option<&Record> {
        self.records.iter().find(|r| same_repo(&r.repo, repo))
    }

    pub fn is_empty(&self) -> bool {
        self.records.iter().all(|r| r.entries.is_empty())
    }

    /// Every package some repository of the installation exposes.
    pub fn exposed_packages(&self) -> BTreeSet<String> {
        self.records
            .iter()
            .flat_map(|r| r.packages().into_iter().map(|(p, _)| p))
            .collect()
    }

    /// What `paths` of `repo` reach in the installation's other
    /// repositories: the uses elsewhere of what they expose (consumers;
    /// for a file inside a package, the package's dependents and every
    /// symbol they import from it) and the exposures elsewhere of what they
    /// use (producers). At most [`MAX_LINKS`], consumers first.
    pub fn links(&self, repo: &str, paths: &[String]) -> Vec<Link> {
        let Some(own) = self.record(repo) else {
            return Vec::new();
        };
        let asked: BTreeSet<&str> = paths.iter().map(String::as_str).collect();
        let mine: Vec<&Entry> = own
            .entries
            .iter()
            .filter(|e| asked.contains(e.file.as_str()))
            .collect();
        let packages: BTreeSet<(String, String)> = paths
            .iter()
            .filter_map(|p| {
                let pkg = own.package_of(p)?;
                let manifest = own
                    .entries
                    .iter()
                    .find(|e| e.kind == Kind::Package && e.side == Side::Exposes && e.key == pkg)
                    .map(Entry::at)
                    .unwrap_or_default();
                Some((pkg, manifest))
            })
            .collect();
        let mut out: BTreeSet<Link> = BTreeSet::new();
        for other in self.records.iter().filter(|r| !same_repo(&r.repo, repo)) {
            for theirs in &other.entries {
                for e in &mine {
                    if e.kind != theirs.kind
                        || e.side == theirs.side
                        || !keys_match(e.kind, &e.key, &theirs.key)
                    {
                        continue;
                    }
                    let (direction, contract) = if e.side == Side::Exposes {
                        (Direction::Consumer, e.label())
                    } else {
                        (Direction::Producer, theirs.label())
                    };
                    out.insert(Link {
                        direction,
                        kind: e.kind,
                        contract,
                        here: e.at(),
                        repo: other.repo.clone(),
                        at: theirs.at(),
                    });
                }
                if theirs.side != Side::Uses {
                    continue;
                }
                for (pkg, manifest) in &packages {
                    let hit = match theirs.kind {
                        Kind::Package => &theirs.key == pkg,
                        Kind::Symbol => theirs.key.split('#').next() == Some(pkg.as_str()),
                        _ => false,
                    };
                    if hit {
                        out.insert(Link {
                            direction: Direction::Consumer,
                            kind: theirs.kind,
                            contract: theirs.key.clone(),
                            here: manifest.clone(),
                            repo: other.repo.clone(),
                            at: theirs.at(),
                        });
                    }
                }
            }
        }
        // Consumers first; within them, the kinds that break hardest.
        let mut v: Vec<Link> = out.into_iter().collect();
        v.sort_by_key(|l| (l.direction, l.kind == Kind::Env, l.kind));
        v.truncate(MAX_LINKS);
        v
    }

    /// Every repository that exposes or uses a contract named `key` (an
    /// endpoint path, a GraphQL field, a topic, a package, a variable),
    /// as `(repo, entry)`.
    pub fn lookup(&self, key: &str) -> Vec<(String, Entry)> {
        let key = key.trim();
        let path = norm_path(key.split_whitespace().last().unwrap_or(key));
        let pkg = norm_package(key);
        let mut out = Vec::new();
        for r in &self.records {
            for e in &r.entries {
                let hit = match e.kind {
                    Kind::Endpoint => path.as_deref().is_some_and(|p| paths_match(p, &e.key)),
                    Kind::Package => e.key == pkg,
                    Kind::Symbol => {
                        e.key == pkg || e.key.split('#').nth(1).is_some_and(|s| s == key)
                    }
                    Kind::Graphql => {
                        e.key.eq_ignore_ascii_case(key)
                            || e.key.split('.').nth(1).is_some_and(|f| f == key)
                    }
                    _ => e.key == key,
                };
                if hit {
                    out.push((r.repo.clone(), e.clone()));
                }
                if out.len() >= MAX_LINKS {
                    return out;
                }
            }
        }
        out
    }
}

// ── What a change does to a contract ───────────────────────────────────────

/// The lines a unified patch removes (with their base-side numbers) and
/// the text of the lines it adds.
pub fn patch_lines(patch: &str) -> (Vec<(u64, String)>, Vec<String>) {
    let mut removed = Vec::new();
    let mut added = Vec::new();
    let mut old: u64 = 0;
    for l in patch.lines() {
        if let Some(h) = l.strip_prefix("@@ -") {
            old = h
                .split([',', ' '])
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            continue;
        }
        if let Some(t) = l.strip_prefix('-') {
            removed.push((old, t.to_string()));
            old += 1;
        } else if let Some(t) = l.strip_prefix('+') {
            added.push(t.to_string());
        } else {
            old += 1;
        }
    }
    (removed, added)
}

/// A contract a change removes or renames that other repositories of the
/// installation use: a certain break for each of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Break {
    pub kind: Kind,
    pub contract: String,
    /// Where it was defined (`file:line`, base side).
    pub at: String,
    pub file: String,
    pub line: u64,
    /// `(repo, file:line)` of each use elsewhere.
    pub consumers: Vec<(String, String)>,
}

static MANIFEST_NAME: LazyLock<Regex> = LazyLock::new(|| {
    re(r#"^\s*\{?\s*(?:"name"\s*:\s*"([^"]+)"|name\s*=\s*"([^"]+)"|module\s+(\S+))"#)
});

/// Two HTTP methods name the same route: equal, or either unknown (`*`).
fn methods_match(a: &str, b: &str) -> bool {
    a == b || a.is_empty() || b.is_empty() || a == "*" || b == "*"
}

/// Whether `lines` (of the file at `path`: a patch's removed or added
/// lines) define the contract `e`: the same kind and key, and for an
/// endpoint the same method; a package by its exact name.
fn defines(path: &str, e: &Entry, lines: &[String]) -> bool {
    match e.kind {
        Kind::Graphql => {
            let field = e.key.split('.').nth(1).unwrap_or("");
            lines.iter().any(|l| {
                GQL_FIELD
                    .captures(l)
                    .is_some_and(|c| c.get(1).map(|m| m.as_str()) == Some(field))
            })
        }
        Kind::Package => lines.iter().any(|l| {
            MANIFEST_NAME.captures(l).is_some_and(|c| {
                (1..=3)
                    .filter_map(|i| c.get(i))
                    .any(|m| norm_package(m.as_str()) == e.key)
            })
        }),
        Kind::Env => lines
            .iter()
            .any(|l| ENV_SET.captures(l).is_some_and(|c| c[1] == e.key)),
        _ => extract(path, &lines.join("\n"), &|_| true).iter().any(|x| {
            x.kind == e.kind
                && x.side == Side::Exposes
                && keys_match(e.kind, &x.key, &e.key)
                && (e.kind != Kind::Endpoint || methods_match(&x.detail, &e.detail))
        }),
    }
}

impl Index {
    /// The contracts `changed` (`(path, patch)` of `repo`) removes or
    /// renames that another repository uses: each a certain break. A
    /// definition rewritten with its contract kept is not one.
    pub fn breaks(&self, repo: &str, changed: &[(String, String)]) -> Vec<Break> {
        let Some(own) = self.record(repo) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (path, patch) in changed {
            let (removed, added) = patch_lines(patch);
            if removed.is_empty() {
                continue;
            }
            // What the patch removes, by its text: the index's line numbers
            // may come from another commit than the pull request's base.
            let removed: Vec<String> = removed.into_iter().map(|(_, t)| t).collect();
            let links = self.links(repo, std::slice::from_ref(path));
            for e in own
                .entries
                .iter()
                .filter(|e| &e.file == path && e.side == Side::Exposes)
            {
                if !defines(path, e, &removed) || defines(path, e, &added) {
                    continue;
                }
                let mut consumers: Vec<(String, String)> = links
                    .iter()
                    .filter(|l| {
                        l.direction == Direction::Consumer
                            && l.here == e.at()
                            && (l.kind == e.kind
                                || (e.kind == Kind::Package
                                    && matches!(l.kind, Kind::Package | Kind::Symbol)))
                    })
                    .map(|l| (l.repo.clone(), l.at.clone()))
                    .collect();
                consumers.dedup();
                if consumers.is_empty() {
                    continue;
                }
                out.push(Break {
                    kind: e.kind,
                    contract: e.label(),
                    at: e.at(),
                    file: e.file.clone(),
                    line: e.line as u64,
                    consumers,
                });
            }
        }
        out
    }
}

/// Whether `text` carries a compatibility section.
pub fn has_compat(text: &str) -> bool {
    text.lines()
        .any(|l| l.trim().eq_ignore_ascii_case(COMPAT_HEADING))
}

/// The consumer links whose repository isn't one the work changes: the
/// ones a change must keep compatible, or bring into its plan.
pub fn outside<'a>(links: &'a [Link], work_repos: &[String]) -> Vec<&'a Link> {
    links
        .iter()
        .filter(|l| {
            l.direction == Direction::Consumer
                && l.kind != Kind::Env
                && !work_repos.iter().any(|r| same_repo(r, &l.repo))
        })
        .collect()
}

/// A line for one link, as a reader of `public_target` may see it: a
/// private repository is never named in a public one.
pub fn shown(l: &Link, public_target: bool, private: &dyn Fn(&str) -> bool) -> String {
    if public_target && private(&l.repo) {
        l.line_without_names()
    } else {
        l.line()
    }
}

/// The compatibility section a pull request carries when its change
/// touches contracts other repositories use and doesn't update them, and
/// its description has none. `None` when nothing is owed.
pub fn compat_section(
    owed: &[&Link],
    breaks: &[Break],
    public_target: bool,
    private: &dyn Fn(&str) -> bool,
) -> Option<String> {
    if owed.is_empty() && breaks.is_empty() {
        return None;
    }
    let mut out = format!(
        "{COMPAT_HEADING}\nThis change touches contracts other repositories of the installation \
         use, and this pull request doesn't change them:\n"
    );
    let mut seen = BTreeSet::new();
    for l in owed.iter().take(12) {
        let line = shown(l, public_target, private);
        if seen.insert(line.clone()) {
            out.push_str(&format!("- {line}\n"));
        }
    }
    for b in breaks.iter().take(6) {
        let named = b
            .consumers
            .iter()
            .filter(|(r, _)| !(public_target && private(r)))
            .map(|(r, at)| format!("{r} at {at}"))
            .collect::<Vec<_>>();
        let hidden = b.consumers.len() - named.len();
        let mut who = named.join(", ");
        if hidden > 0 {
            if !who.is_empty() {
                who.push_str(" and ");
            }
            who.push_str(&format!(
                "{hidden} place(s) in private repositories of the installation"
            ));
        }
        out.push_str(&format!(
            "- **Breaking:** {} `{}` (removed at {}) is still used by {who}\n",
            b.kind.word(),
            b.contract,
            b.at
        ));
    }
    out.push_str(
        "\nThe change must stay backward compatible with them, or they need the matching change \
         before this merges.\n",
    );
    Some(out)
}

// ── Storage ────────────────────────────────────────────────────────────────

/// The partition every record of a team sits in.
pub fn pk(team_id: &str) -> String {
    format!("XC#{team_id}")
}

/// A repository's record's sort key.
pub fn sk(repo: &str) -> String {
    format!("REPO#{}", repo.to_lowercase())
}

type DynamoClient = aws_sdk_dynamodb::Client;

/// One repository's stored record, when it has one.
pub async fn load_record(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
) -> Option<Record> {
    use aws_sdk_dynamodb::types::AttributeValue;
    let out = dynamo
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(pk(team_id)))
        .key("sk", AttributeValue::S(sk(repo)))
        .send()
        .await
        .ok()?;
    let body = out.item()?.get("body")?.as_b().ok()?;
    Record::from_body(body.as_ref())
}

/// Versioned writes a pass of the index makes: one more try per lost race.
pub const WRITE_TRIES: usize = 5;

/// A store call's future.
pub type StoreFut<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// The files that differ between two commits, each with its content at
/// the later one (`None`: gone there).
pub type Changed = Vec<(String, Option<String>)>;

/// A stored record and its version, as one read gives them.
pub type Versioned = (Option<Record>, Option<i64>);

/// Where records are kept, each with a version every write moves on.
pub trait RecordStore: Send + Sync {
    /// The repository's record and its version (`None`, `None` when it has
    /// none; a version of `0` for a record written before versions).
    fn read<'a>(
        &'a self,
        team_id: &'a str,
        repo: &'a str,
    ) -> StoreFut<'a, Result<Versioned, String>>;
    /// Writes `record` as the next version if the stored one is still at
    /// `version`; `Ok(false)` when another write came first.
    fn put<'a>(
        &'a self,
        team_id: &'a str,
        record: Record,
        version: Option<i64>,
    ) -> StoreFut<'a, Result<bool, String>>;
}

/// What one index pass contributes to its repository's record.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Pass {
    pub repo: String,
    /// The head commit this pass read.
    pub commit: String,
    /// The files this pass read: their entries are replaced by `fresh`.
    pub replaced: Vec<String>,
    pub fresh: Vec<Entry>,
    /// A full pass's tree: entries of files no longer in it go. `None` for
    /// a push, which touches only its own files.
    pub tree: Option<BTreeSet<String>>,
}

impl Pass {
    /// The record as this pass leaves it over `cur`, the newest stored.
    /// Only a pass at the branch's current head is applied
    /// ([`write_pass`]), so what it read is the truth: the files it read
    /// take its entries, and a full pass removes every file its tree no
    /// longer has, whichever commit wrote it. Other files' entries are
    /// kept as they are.
    pub fn apply(&self, cur: Option<&Record>) -> Record {
        let mut r = cur.cloned().unwrap_or_else(|| Record {
            repo: self.repo.clone(),
            ..Default::default()
        });
        let mut owned: BTreeSet<String> = self.replaced.iter().cloned().collect();
        if let Some(tree) = &self.tree {
            owned.extend(
                r.entries
                    .iter()
                    .map(|e| e.file.clone())
                    .filter(|f| !tree.contains(f)),
            );
        }
        let owned: Vec<String> = owned.into_iter().collect();
        r.replace_files(&owned, self.fresh.clone());
        for f in &owned {
            r.heads.remove(f);
        }
        for e in &self.fresh {
            r.heads.insert(e.file.clone(), self.commit.clone());
        }
        let files: BTreeSet<&str> = r.entries.iter().map(|e| e.file.as_str()).collect();
        r.heads.retain(|f, _| files.contains(f.as_str()));
        r.commit = self.commit.clone();
        r
    }

    /// The same pass moved to `head`: each file `changed` between the
    /// commit it read and `head` is read again there (`Some` content) or
    /// is gone (`None`). Imported symbols are kept as [`extract`] keeps them.
    pub fn moved_to(
        &mut self,
        head: &str,
        changed: &[(String, Option<String>)],
        keep: &dyn Fn(&str) -> bool,
    ) {
        for (path, src) in changed.iter().filter(|(p, _)| scans(p)) {
            self.fresh.retain(|e| &e.file != path);
            if !self.replaced.contains(path) {
                self.replaced.push(path.clone());
            }
            if let Some(src) = src {
                self.fresh.extend(extract(path, src, keep));
            }
            if let Some(tree) = &mut self.tree {
                if src.is_some() {
                    tree.insert(path.clone());
                } else {
                    tree.remove(path);
                }
            }
        }
        self.commit = head.to_string();
    }
}

/// Every path a GitHub comparison (`compare/{base}...{head}`) touches:
/// each file's own path, and for a file `renamed` or `copied` the path it
/// came from (`previous_filename`), so a rename is its old path removed and
/// its new one added. `None` when the comparison may be cut (300 files or
/// more): what changed can't be told in full.
pub fn compare_paths(compare: &Value) -> Option<Vec<String>> {
    let files = compare["files"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if files.len() >= 300 {
        return None;
    }
    let mut out: BTreeSet<String> = BTreeSet::new();
    for f in files {
        if let Some(p) = f["filename"].as_str() {
            out.insert(p.to_string());
        }
        if let Some(p) = f["previous_filename"].as_str() {
            out.insert(p.to_string());
        }
    }
    Some(out.into_iter().collect())
}

/// The branch a repository's record follows: its current head, and what
/// changed between two commits of it.
pub trait BranchHead: Send + Sync {
    /// The branch's head commit now.
    fn head(&self) -> StoreFut<'_, Result<String, String>>;
    /// The files that differ between `from` and `to`, either way (a branch
    /// moved forward or reset back), each with its content at `to`, or
    /// `None` when `to` doesn't have it. `Err` when it can't be told in
    /// full (a comparison too large): the caller reads the repository again.
    fn changed<'a>(&'a self, from: &'a str, to: &'a str) -> StoreFut<'a, Result<Changed, String>>;
}

/// How a pass's write ended.
#[derive(Debug, Clone, PartialEq)]
pub enum Wrote {
    /// The record as stored now.
    Saved(Record),
    /// Every try lost the race to other writes or a moving branch: nothing
    /// was written, and the stored record is theirs, intact. The caller
    /// says so.
    Conflict,
}

/// Writes `pass` onto the newest stored record. The branch's current
/// head is the authority: before each write the head is read again, and a
/// pass whose commit isn't it never writes its view; it reads the files
/// that changed between the two ([`Pass::moved_to`]) and tries again at
/// the head, whether the branch moved forward or was reset back. The write
/// itself is conditioned on the record's version, so two writers at the
/// same head never drop each other's entries. At most [`WRITE_TRIES`]
/// tries in all.
pub async fn write_pass(
    store: &dyn RecordStore,
    branch: &dyn BranchHead,
    team_id: &str,
    pass: &mut Pass,
    keep: &dyn Fn(&str) -> bool,
) -> Result<Wrote, String> {
    for _ in 0..WRITE_TRIES {
        let head = branch.head().await?;
        if head != pass.commit {
            let changed = branch.changed(&pass.commit, &head).await?;
            pass.moved_to(&head, &changed, keep);
            continue;
        }
        let p: &Pass = pass;
        let out = crate::app_map::write_versioned(
            1,
            || store.read(team_id, &p.repo),
            |next: Record, version| store.put(team_id, next, version),
            |cur| Some(p.apply(cur)),
        )
        .await?;
        if let Some(crate::app_map::Versioned::Written(r)) = out {
            CACHE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(team_id);
            return Ok(Wrote::Saved(r));
        }
    }
    Ok(Wrote::Conflict)
}

/// Empties a repository's record when its graph is turned off: no commit
/// and no stamp, so the next full read, once it is on again, writes every
/// file as the head has it.
pub async fn write_off(
    store: &dyn RecordStore,
    team_id: &str,
    repo: &str,
) -> Result<Wrote, String> {
    let out = crate::app_map::write_versioned(
        WRITE_TRIES,
        || store.read(team_id, repo),
        |next: Record, version| store.put(team_id, next, version),
        |_| {
            Some(Record {
                repo: repo.to_string(),
                ..Default::default()
            })
        },
    )
    .await?;
    match out {
        Some(crate::app_map::Versioned::Written(r)) => {
            CACHE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(team_id);
            Ok(Wrote::Saved(r))
        }
        _ => Ok(Wrote::Conflict),
    }
}

/// The records on DynamoDB, versioned in `v`.
pub struct DynamoRecords<'a> {
    pub dynamo: &'a DynamoClient,
    pub table: &'a str,
}

impl RecordStore for DynamoRecords<'_> {
    fn read<'a>(
        &'a self,
        team_id: &'a str,
        repo: &'a str,
    ) -> StoreFut<'a, Result<Versioned, String>> {
        Box::pin(async move {
            use aws_sdk_dynamodb::types::AttributeValue;
            let out = self
                .dynamo
                .get_item()
                .table_name(self.table)
                .key("pk", AttributeValue::S(pk(team_id)))
                .key("sk", AttributeValue::S(sk(repo)))
                .consistent_read(true)
                .send()
                .await
                .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(e)))?;
            let Some(item) = out.item() else {
                return Ok((None, None));
            };
            let version = item
                .get("v")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            let record = item
                .get("body")
                .and_then(|b| b.as_b().ok())
                .and_then(|b| Record::from_body(b.as_ref()));
            Ok((record, Some(version)))
        })
    }

    fn put<'a>(
        &'a self,
        team_id: &'a str,
        record: Record,
        version: Option<i64>,
    ) -> StoreFut<'a, Result<bool, String>> {
        Box::pin(async move {
            use aws_sdk_dynamodb::primitives::Blob;
            use aws_sdk_dynamodb::types::AttributeValue as A;
            let mut put = self
                .dynamo
                .put_item()
                .table_name(self.table)
                .item("pk", A::S(pk(team_id)))
                .item("sk", A::S(sk(&record.repo)))
                .item("repo", A::S(record.repo.clone()))
                .item("commit", A::S(record.commit.clone()))
                .item("entries", A::N(record.entries.len().to_string()))
                .item("body", A::B(Blob::new(record.to_body())))
                .item("updated_at", A::S(chrono::Utc::now().to_rfc3339()))
                .item("v", A::N((version.unwrap_or(0) + 1).to_string()));
            put = match version {
                None => put.condition_expression("attribute_not_exists(pk)"),
                Some(0) => put
                    .condition_expression("attribute_not_exists(#v)")
                    .expression_attribute_names("#v", "v"),
                Some(v) => put
                    .condition_expression("#v = :v")
                    .expression_attribute_names("#v", "v")
                    .expression_attribute_values(":v", A::N(v.to_string())),
            };
            match put.send().await {
                Ok(_) => Ok(true),
                Err(e)
                    if e.as_service_error()
                        .is_some_and(|se| se.is_conditional_check_failed_exception()) =>
                {
                    Ok(false)
                }
                Err(e) => Err(format!(
                    "{}",
                    aws_sdk_dynamodb::error::DisplayErrorContext(e)
                )),
            }
        })
    }
}

async fn read_index(dynamo: &DynamoClient, table: &str, team_id: &str) -> Result<Index, String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    let mut records = Vec::new();
    let mut start = None;
    loop {
        let out = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(pk(team_id)))
            .expression_attribute_values(":p", AttributeValue::S("REPO#".into()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(e)))?;
        for it in out.items() {
            match it
                .get("body")
                .and_then(|b| b.as_b().ok())
                .and_then(|b| Record::from_body(b.as_ref()))
            {
                Some(r) => records.push(r),
                None => tracing::warn!(
                    sk = it.get("sk").and_then(|v| v.as_s().ok()).map(String::as_str).unwrap_or(""),
                    "Contract index: a record could not be read; that repository is left out until its next pass"
                ),
            }
        }
        match out.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(Index { records })
}

/// How long a queued contracts read holds before it may be queued again.
pub const READ_QUEUE_SECS: i64 = 3600;
/// When a contracts read may be queued: none is queued, or the one queued
/// is older than [`READ_QUEUE_SECS`]. It never reads the code graph's own
/// build status: a repository whose graph is built gets its read too.
pub const READ_QUEUE_CONDITION: &str = "attribute_not_exists(sk) OR #at < :cutoff";

/// Marks a contracts read of `repo` queued; `Ok(true)` when the caller
/// must now send it (one caller wins).
pub async fn mark_read_queued(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
) -> Result<bool, String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    let now = chrono::Utc::now().timestamp();
    match dynamo
        .put_item()
        .table_name(table)
        .item("pk", AttributeValue::S(pk(team_id)))
        .item(
            "sk",
            AttributeValue::S(format!("QUEUED#{}", repo.to_lowercase())),
        )
        .item("at", AttributeValue::N(now.to_string()))
        .condition_expression(READ_QUEUE_CONDITION)
        .expression_attribute_names("#at", "at")
        .expression_attribute_values(
            ":cutoff",
            AttributeValue::N((now - READ_QUEUE_SECS).to_string()),
        )
        .send()
        .await
    {
        Ok(_) => Ok(true),
        Err(e) => {
            let held = e
                .as_service_error()
                .map(|se| se.is_conditional_check_failed_exception())
                .unwrap_or(false);
            if held {
                Ok(false)
            } else {
                Err(format!(
                    "{}",
                    aws_sdk_dynamodb::error::DisplayErrorContext(e)
                ))
            }
        }
    }
}

/// Clears a contracts read's mark (its message couldn't be sent).
pub async fn unmark_read_queued(dynamo: &DynamoClient, table: &str, team_id: &str, repo: &str) {
    use aws_sdk_dynamodb::types::AttributeValue;
    let _ = dynamo
        .delete_item()
        .table_name(table)
        .key("pk", AttributeValue::S(pk(team_id)))
        .key(
            "sk",
            AttributeValue::S(format!("QUEUED#{}", repo.to_lowercase())),
        )
        .send()
        .await;
}

/// The repositories to read first: those of `repos` (the work's first)
/// with no record in `known` (lower case), each once, at most `cap`.
pub fn backfill(known: &BTreeSet<String>, repos: &[String], cap: usize) -> Vec<String> {
    let mut seen = BTreeSet::new();
    repos
        .iter()
        .filter(|r| !known.contains(&r.to_lowercase()) && seen.insert(r.to_lowercase()))
        .take(cap)
        .cloned()
        .collect()
}

/// The repositories to read again after `record` newly exposes packages
/// (`before`: the packages it exposed before this pass; `exposed`: those
/// the installation exposed): every other repository that depends on one,
/// whatever its graph's state, at most `cap`.
pub fn dependents_of_new(
    team: &Index,
    record: &Record,
    before: &BTreeSet<String>,
    exposed: &BTreeSet<String>,
    cap: usize,
) -> Vec<String> {
    let new: BTreeSet<String> = record
        .packages()
        .into_iter()
        .map(|(p, _)| p)
        .filter(|p| !before.contains(p) && !exposed.contains(p))
        .collect();
    let mut out: Vec<String> = Vec::new();
    for other in team
        .records
        .iter()
        .filter(|r| !same_repo(&r.repo, &record.repo))
    {
        let depends = other
            .entries
            .iter()
            .any(|e| e.kind == Kind::Package && e.side == Side::Uses && new.contains(&e.key));
        if depends && out.len() < cap {
            out.push(other.repo.clone());
        }
    }
    out
}

type Kept = (Instant, Arc<Index>);
static CACHE: LazyLock<Mutex<HashMap<String, Kept>>> = LazyLock::new(Default::default);

/// The team's whole index, read at most every [`KEEP_SECS`] (one query).
/// `None` when it can't be read or holds nothing yet.
pub async fn team_index(dynamo: &DynamoClient, table: &str, team_id: &str) -> Option<Arc<Index>> {
    if team_id.is_empty() {
        return None;
    }
    if let Some((at, idx)) = CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(team_id)
        .cloned()
    {
        if at.elapsed() < Duration::from_secs(KEEP_SECS) {
            return (!idx.is_empty()).then_some(idx);
        }
    }
    let idx = match read_index(dynamo, table, team_id).await {
        Ok(i) => Arc::new(i),
        Err(e) => {
            tracing::warn!(error = %e, "Contract index: could not be read");
            return None;
        }
    };
    CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(team_id.to_string(), (Instant::now(), idx.clone()));
    (!idx.is_empty()).then_some(idx)
}

// ── The tool every loop has ────────────────────────────────────────────────

/// What every loop's system prompt says about the index.
pub fn prompt() -> String {
    format!(
        "Before you change, plan, review or explain an endpoint, a GraphQL field, an event or \
         queue message, a package, an exported type or function, or an environment variable, \
         call {TOOL}: the installation's index of which repositories expose and use it, each at \
         its file and line. Keep every consumer working: change it in the same plan, or keep \
         the change backward compatible and say so under `{COMPAT_HEADING}`."
    )
}

/// The tool's definition.
pub fn def() -> Value {
    json!({
        "name": TOOL,
        "description": "The installation's contract index: which repositories use what a file exposes (consumers) and which expose what it uses (producers): endpoints, GraphQL fields, events and queue messages, packages and the symbols imported from them, environment variables. Give a file (`path`, in `repo` or this work's repository) or a contract (`key`: an endpoint like GET /books/:id, a GraphQL field like Query.books, a topic, a package name, a variable). Answers from the index, every repository at once, each with its file:line.",
        "input_schema": {"type": "object", "properties": {
            "repo": {"type": "string", "description": "owner/name; leave out for this work's repository"},
            "path": {"type": "string", "description": "A file's path in that repository"},
            "key": {"type": "string", "description": "A contract to find everywhere"}
        }}
    })
}

/// The tool's answer over `index` for a loop working in `here`.
pub fn answer(index: Option<&Index>, here: &str, input: &Value) -> (String, Vec<Link>) {
    let Some(index) = index else {
        return (
            "The installation's contract index has no entries yet (it is built with each \
             repository's code graph). Use search_repo across the installation instead."
                .to_string(),
            Vec::new(),
        );
    };
    let repo = input["repo"]
        .as_str()
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .unwrap_or(here);
    if let Some(path) = input["path"]
        .as_str()
        .map(str::trim)
        .filter(|p| !p.is_empty())
    {
        if index.record(repo).is_none() {
            return (
                format!(
                    "{repo} isn't in the contract index yet. Use search_repo for the contract's \
                     name across the installation."
                ),
                Vec::new(),
            );
        }
        let links = index.links(repo, &[path.to_string()]);
        if links.is_empty() {
            return (
                format!(
                    "Nothing in another repository of the installation uses what {repo} {path} \
                     exposes, or exposes what it uses, as far as the index knows."
                ),
                Vec::new(),
            );
        }
        let text = links
            .iter()
            .map(|l| format!("- {}", l.line()))
            .collect::<Vec<_>>()
            .join("\n");
        return (text, links);
    }
    let key = input["key"].as_str().unwrap_or("").trim();
    if key.is_empty() {
        return ("Give a `path` or a `key`.".to_string(), Vec::new());
    }
    let hits = index.lookup(key);
    if hits.is_empty() {
        return (
            format!("No repository of the installation exposes or uses `{key}`, as far as the index knows."),
            Vec::new(),
        );
    }
    let links: Vec<Link> = hits
        .iter()
        .map(|(r, e)| Link {
            direction: if e.side == Side::Exposes {
                Direction::Producer
            } else {
                Direction::Consumer
            },
            kind: e.kind,
            contract: e.label(),
            here: String::new(),
            repo: r.clone(),
            at: e.at(),
        })
        .collect();
    let text = hits
        .iter()
        .map(|(r, e)| {
            format!(
                "- {r} {} {} `{}` at {}",
                if e.side == Side::Exposes {
                    "exposes"
                } else {
                    "uses"
                },
                e.kind.word(),
                e.label(),
                e.at()
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    (text, links)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(_: &str) -> bool {
        true
    }

    #[test]
    fn paths_normalize_and_match() {
        assert_eq!(norm_path("/books/:id").as_deref(), Some("/books/{}"));
        assert_eq!(
            norm_path("/books/${id}?full=1").as_deref(),
            Some("/books/{}")
        );
        assert_eq!(
            norm_path("https://api.example.com/v1/books/{bookId}").as_deref(),
            Some("/v1/books/{}")
        );
        assert_eq!(norm_path("${API}/books/<id>").as_deref(), Some("/books/{}"));
        assert_eq!(norm_path("/"), None);
        assert_eq!(norm_path("books"), None);
        assert!(paths_match("/books/{}", "/books/{}"));
        assert!(paths_match("/api/books/{}", "/books/{}"));
        assert!(!paths_match("/books", "/authors"));
        assert!(!paths_match("/{}", "/books/{}"));
        assert!(!paths_match("/{}/{}", "/a/{}/{}"));
    }

    #[test]
    fn every_kind_is_extracted() {
        let api = "app.get('/books/:id', (req, res) => {});\nrouter.post(\"/orders\", create);\nawait publish('order.placed', o);\nconst key = process.env.STRIPE_KEY;\n";
        let e = extract("src/routes.ts", api, &all);
        let has = |k: Kind, key: &str, s: Side| {
            e.iter().any(|x| x.kind == k && x.key == key && x.side == s)
        };
        assert!(has(Kind::Endpoint, "/books/{}", Side::Exposes));
        assert!(has(Kind::Endpoint, "/orders", Side::Exposes));
        assert!(has(Kind::Event, "order.placed", Side::Exposes));
        assert!(has(Kind::Env, "STRIPE_KEY", Side::Uses));
        let web = "import { Book, formatPrice } from '@acme/book-types';\nconst r = await fetch(`/api/books/${id}`);\nconst o = await api.post('/orders', body);\nconsumer.subscribe('order.placed');\n";
        let e = extract("src/books.tsx", web, &|p| p == "@acme/book_types");
        let has = |k: Kind, key: &str, s: Side| {
            e.iter().any(|x| x.kind == k && x.key == key && x.side == s)
        };
        assert!(has(Kind::Endpoint, "/api/books/{}", Side::Uses));
        assert!(has(Kind::Endpoint, "/orders", Side::Uses));
        assert!(has(Kind::Event, "order.placed", Side::Uses));
        assert!(has(Kind::Symbol, "@acme/book_types#Book", Side::Uses));
        assert!(has(
            Kind::Symbol,
            "@acme/book_types#formatPrice",
            Side::Uses
        ));
        // A public library's imports are not kept.
        let e = extract("src/a.ts", "import { useState } from 'react';", &|p| {
            p != "react"
        });
        assert!(e.is_empty());
        let schema = "type Query {\n  books(first: Int): [Book!]!\n  book(id: ID!): Book\n}\ntype Book { id: ID! }\n";
        let e = extract("schema.graphql", schema, &all);
        assert!(e
            .iter()
            .any(|x| x.key == "Query.books" && x.side == Side::Exposes && x.line == 2));
        assert!(e.iter().any(|x| x.key == "Query.book" && x.line == 3));
        assert!(!e.iter().any(|x| x.key == "Query.id"));
        let op = "const Q = gql`\n  query Shelf($n: Int) {\n    books(first: $n) { id }\n  }\n`;";
        let e = extract("src/shelf.ts", op, &all);
        assert!(e
            .iter()
            .any(|x| x.key == "Query.books" && x.side == Side::Uses));
        let pkg =
            "{\n  \"name\": \"@acme/book-types\",\n  \"dependencies\": {\"left-pad\": \"1\"}\n}";
        let e = extract("package.json", pkg, &all);
        assert!(e.iter().any(|x| x.kind == Kind::Package
            && x.key == "@acme/book_types"
            && x.side == Side::Exposes
            && x.line == 2));
        let e = extract(
            "Cargo.toml",
            "[package]\nname = \"shelf-core\"\n\n[dependencies]\nserde = \"1\"\n",
            &all,
        );
        assert!(e
            .iter()
            .any(|x| x.key == "shelf_core" && x.side == Side::Exposes));
        assert!(e.iter().any(|x| x.key == "serde" && x.side == Side::Uses));
        let e = extract(".env.example", "STRIPE_KEY=\nPORT=3000\n", &all);
        assert!(e
            .iter()
            .any(|x| x.key == "STRIPE_KEY" && x.side == Side::Exposes));
        assert!(!e.iter().any(|x| x.key == "PORT"));
        assert!(scans("src/a.ts") && scans("package.json") && !scans("node_modules/x/a.js"));
        assert!(!scans("assets/logo.png"));
    }

    fn rec(repo: &str, entries: Vec<Entry>) -> Record {
        Record {
            repo: repo.into(),
            commit: "c".into(),
            entries,
            ..Default::default()
        }
    }

    fn bookstore() -> Index {
        let api = extract(
            "src/routes/books.ts",
            "\n\napp.get('/books/:id', show);\napp.delete('/books/:id', drop);\n",
            &all,
        );
        let mut api_rec = rec("acme/orders-api", api);
        api_rec.replace_files(
            &[],
            extract("package.json", "{\"name\": \"orders-api\"}", &all),
        );
        let web = extract(
            "src/pages/book.tsx",
            "const b = await fetch(`/api/books/${id}`);\n",
            &all,
        );
        let types_pkg = extract("package.json", "{\"name\": \"@acme/book-types\"}", &all);
        let mut types = rec("acme/book-types", types_pkg);
        types.replace_files(
            &[],
            extract("src/book.ts", "export interface Book {}\n", &all),
        );
        let mut web_rec = rec("acme/storefront", web);
        web_rec.replace_files(
            &[],
            extract(
                "src/cart.ts",
                "import { Book } from '@acme/book-types';\n",
                &all,
            ),
        );
        Index {
            records: vec![api_rec, web_rec, types],
        }
    }

    #[test]
    fn the_index_links_both_ways_and_reads_packages() {
        let idx = bookstore();
        let l = idx.links("acme/orders-api", &["src/routes/books.ts".into()]);
        assert!(l.iter().any(|l| l.direction == Direction::Consumer
            && l.repo == "acme/storefront"
            && l.at == "src/pages/book.tsx:1"
            && l.here == "src/routes/books.ts:3"));
        let p = idx.links("acme/storefront", &["src/pages/book.tsx".into()]);
        assert!(p
            .iter()
            .any(|l| l.direction == Direction::Producer && l.repo == "acme/orders-api"));
        // A file of a package reaches whoever imports from the package.
        let t = idx.links("acme/book-types", &["src/book.ts".into()]);
        assert!(t.iter().any(|l| l.kind == Kind::Symbol
            && l.repo == "acme/storefront"
            && l.at == "src/cart.ts:1"));
        assert!(idx.links("acme/unknown", &["x".into()]).is_empty());
    }

    #[test]
    fn a_removed_route_with_a_consumer_is_a_break_and_a_rewrite_is_not() {
        let idx = bookstore();
        let removed =
            "@@ -3,2 +3,1 @@\n-app.get('/books/:id', show);\n app.delete('/books/:id', drop);\n";
        let b = idx.breaks(
            "acme/orders-api",
            &[("src/routes/books.ts".into(), removed.into())],
        );
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].at, "src/routes/books.ts:3");
        assert_eq!(
            b[0].consumers,
            vec![(
                "acme/storefront".to_string(),
                "src/pages/book.tsx:1".to_string()
            )]
        );
        let kept = "@@ -3,1 +3,1 @@\n-app.get('/books/:id', show);\n+app.get('/books/:id', showWithAuthor);\n";
        assert!(idx
            .breaks(
                "acme/orders-api",
                &[("src/routes/books.ts".into(), kept.into())]
            )
            .is_empty());
    }

    #[test]
    fn a_method_change_and_a_package_rename_are_breaks() {
        let idx = bookstore();
        // The index's line (3) and the patch's base line (9) differ: the
        // removal is found by its text.
        let moved =
            "@@ -9,1 +9,1 @@\n-app.get('/books/:id', show);\n+app.post('/books/:id', show);\n";
        let b = idx.breaks(
            "acme/orders-api",
            &[("src/routes/books.ts".into(), moved.into())],
        );
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].contract, "GET /books/{}");
        let renamed = "@@ -1,1 +1,1 @@\n-{\"name\": \"@acme/book-types\"}\n+{\"name\": \"@acme/book-types-core\"}\n";
        let b = idx.breaks(
            "acme/book-types",
            &[("package.json".into(), renamed.into())],
        );
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].kind, Kind::Package);
        assert!(b[0].consumers.iter().any(|(r, _)| r == "acme/storefront"));
        let kept = "@@ -1,1 +1,1 @@\n-{\"name\": \"@acme/book-types\"}\n+{\"name\": \"@acme/book-types\", \"private\": true}\n";
        assert!(idx
            .breaks("acme/book-types", &[("package.json".into(), kept.into())])
            .is_empty());
    }

    #[test]
    fn reads_are_queued_for_every_repo_without_a_record_whatever_its_graph() {
        // The mark never reads the code graph's status: a repository whose
        // graph is built still gets its contracts read.
        assert!(!READ_QUEUE_CONDITION.contains("#st"));
        let known: BTreeSet<String> = ["acme/orders-api".to_string()].into();
        let repos: Vec<String> = [
            "acme/orders-api",
            "acme/storefront",
            "acme/Storefront",
            "acme/reader-app",
            "acme/book-types",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        assert_eq!(
            backfill(&known, &repos, 2),
            vec!["acme/storefront".to_string(), "acme/reader-app".to_string()]
        );
        // A package newly exposed has its dependents read again.
        let mut idx = bookstore();
        let mut shop = idx.records.remove(1);
        shop.replace_files(
            &[],
            extract(
                "package.json",
                "{\"name\": \"shop\", \"dependencies\": {\"@acme/book-types\": \"1\"}}",
                &all,
            ),
        );
        idx.records.push(shop);
        let types = idx.record("acme/book-types").unwrap().clone();
        let none = BTreeSet::new();
        assert_eq!(
            dependents_of_new(&idx, &types, &none, &none, 10),
            vec!["acme/storefront".to_string()]
        );
        // One already exposed before, or by the installation, is not new.
        let had: BTreeSet<String> = ["@acme/book_types".to_string()].into();
        assert!(dependents_of_new(&idx, &types, &had, &none, 10).is_empty());
        assert!(dependents_of_new(&idx, &types, &none, &had, 10).is_empty());
    }

    /// Records in memory, versioned as DynamoDB keeps them. `race` runs
    /// once, just before the first conditional write, as another pass
    /// writing in between; `stubborn` makes every write lose.
    #[derive(Default)]
    struct Mem {
        kept: std::sync::Mutex<(Option<Record>, i64)>,
        race: std::sync::Mutex<Option<Pass>>,
        stubborn: bool,
    }

    impl RecordStore for Mem {
        fn read<'a>(&'a self, _: &'a str, _: &'a str) -> StoreFut<'a, Result<Versioned, String>> {
            let (r, v) = self.kept.lock().unwrap().clone();
            Box::pin(async move { Ok((r.clone(), r.map(|_| v))) })
        }
        fn put<'a>(
            &'a self,
            _: &'a str,
            record: Record,
            version: Option<i64>,
        ) -> StoreFut<'a, Result<bool, String>> {
            if let Some(other) = self.race.lock().unwrap().take() {
                let mut k = self.kept.lock().unwrap();
                let next = other.apply(k.0.as_ref());
                *k = (Some(next), k.1 + 1);
            }
            let mut k = self.kept.lock().unwrap();
            let current = k.0.as_ref().map(|_| k.1);
            let ok = !self.stubborn && current == version;
            if ok {
                *k = (Some(record), k.1 + 1);
            }
            Box::pin(async move { Ok(ok) })
        }
    }

    fn push(repo: &str, file: &str, src: &str) -> Pass {
        Pass {
            repo: repo.into(),
            commit: "h2".into(),
            replaced: vec![file.into()],
            fresh: extract(file, src, &all),
            tree: None,
        }
    }

    /// A branch in memory: its head, and per commit pair what changed.
    struct Branch {
        head: std::sync::Mutex<String>,
        changes: BTreeMap<(String, String), Changed>,
        asked: std::sync::Mutex<Vec<(String, String)>>,
    }

    impl Branch {
        fn at(head: &str) -> Self {
            Branch {
                head: std::sync::Mutex::new(head.into()),
                changes: BTreeMap::new(),
                asked: Default::default(),
            }
        }
    }

    impl BranchHead for Branch {
        fn head(&self) -> StoreFut<'_, Result<String, String>> {
            let h = self.head.lock().unwrap().clone();
            Box::pin(async move { Ok(h) })
        }
        fn changed<'a>(
            &'a self,
            from: &'a str,
            to: &'a str,
        ) -> StoreFut<'a, Result<Changed, String>> {
            self.asked.lock().unwrap().push((from.into(), to.into()));
            let got = self
                .changes
                .get(&(from.to_string(), to.to_string()))
                .cloned()
                .ok_or_else(|| "too large to compare".to_string());
            Box::pin(async move { got })
        }
    }

    fn keys(r: &Record) -> BTreeSet<String> {
        r.entries.iter().map(|e| e.key.clone()).collect()
    }

    fn set(k: &[&str]) -> BTreeSet<String> {
        k.iter().map(|s| s.to_string()).collect()
    }

    fn stored(r: Record, v: i64) -> Mem {
        Mem {
            kept: std::sync::Mutex::new((Some(r), v)),
            race: std::sync::Mutex::new(None),
            stubborn: false,
        }
    }

    /// The record at commit h1: src/a.ts and src/old.ts.
    fn at_h1() -> Record {
        let mut base = rec("acme/orders-api", Vec::new());
        base.replace_files(&[], extract("src/a.ts", "app.get('/a/one', h);", &all));
        base.replace_files(
            &[],
            extract("src/old.ts", "app.get('/old/route', h);", &all),
        );
        base.commit = "h1".into();
        base
    }

    /// A full pass that read h1 overlaps a push at h2, which added src/new.ts
    /// and rewrote src/a.ts. The full pass never writes its h1 view: it reads
    /// what changed up to h2 and writes at h2, so the push's entries stay.
    #[tokio::test]
    async fn an_older_pass_overlapping_a_newer_push_keeps_the_pushs_entries() {
        let mut newer = push("acme/orders-api", "src/new.ts", "app.get('/new/route', h);");
        newer.replaced.push("src/a.ts".into());
        newer
            .fresh
            .extend(extract("src/a.ts", "app.get('/a/two', h);", &all));
        let store = stored(at_h1(), 1);
        *store.race.lock().unwrap() = Some(newer);
        let mut branch = Branch::at("h2");
        branch.changes.insert(
            ("h1".into(), "h2".into()),
            vec![
                (
                    "src/new.ts".into(),
                    Some("app.get('/new/route', h);".into()),
                ),
                ("src/a.ts".into(), Some("app.get('/a/two', h);".into())),
            ],
        );
        // The full pass read h1, where src/old.ts was already gone.
        let mut full = Pass {
            repo: "acme/orders-api".into(),
            commit: "h1".into(),
            replaced: vec!["src/a.ts".into()],
            fresh: extract("src/a.ts", "app.get('/a/one', h);", &all),
            tree: Some(set(&["src/a.ts"])),
        };
        let Wrote::Saved(r) = write_pass(&store, &branch, "t", &mut full, &all)
            .await
            .unwrap()
        else {
            panic!("the full pass should have written at the head");
        };
        assert_eq!(keys(&r), set(&["/a/two", "/new/route"]));
        assert_eq!(r.commit, "h2");
        assert_eq!(r.heads.get("src/new.ts").map(String::as_str), Some("h2"));
    }

    /// The branch is reset from h2 back to h1: a pass at h1 is the head's
    /// truth and replaces what the discarded commit wrote.
    #[tokio::test]
    async fn a_reset_to_an_older_commit_replaces_newer_entries() {
        let mut h2 = at_h1();
        h2.replace_files(
            &["src/a.ts".into()],
            extract("src/a.ts", "app.get('/a/two', h);", &all),
        );
        h2.replace_files(
            &[],
            extract("src/new.ts", "app.get('/new/route', h);", &all),
        );
        h2.commit = "h2".into();
        let store = stored(h2, 3);
        let branch = Branch::at("h1");
        let mut full = Pass {
            repo: "acme/orders-api".into(),
            commit: "h1".into(),
            replaced: vec!["src/a.ts".into(), "src/old.ts".into()],
            fresh: [
                extract("src/a.ts", "app.get('/a/one', h);", &all),
                extract("src/old.ts", "app.get('/old/route', h);", &all),
            ]
            .concat(),
            tree: Some(set(&["src/a.ts", "src/old.ts"])),
        };
        let Wrote::Saved(r) = write_pass(&store, &branch, "t", &mut full, &all)
            .await
            .unwrap()
        else {
            panic!("a pass at the head always writes");
        };
        assert_eq!(keys(&r), set(&["/a/one", "/old/route"]));
        assert_eq!(r.commit, "h1");
        assert!(branch.asked.lock().unwrap().is_empty());
    }

    /// Turned off, then on: the off record has no commit and no stamps, and
    /// the first full read after it writes every file.
    #[tokio::test]
    async fn off_then_on_rebuilds_every_file() {
        let store = stored(at_h1(), 2);
        let Wrote::Saved(off) = write_off(&store, "t", "acme/orders-api").await.unwrap() else {
            panic!("off is written");
        };
        assert!(off.entries.is_empty() && off.commit.is_empty() && off.heads.is_empty());
        let branch = Branch::at("h1");
        let mut on = Pass {
            repo: "acme/orders-api".into(),
            commit: "h1".into(),
            replaced: vec!["src/a.ts".into(), "src/old.ts".into()],
            fresh: [
                extract("src/a.ts", "app.get('/a/one', h);", &all),
                extract("src/old.ts", "app.get('/old/route', h);", &all),
            ]
            .concat(),
            tree: Some(set(&["src/a.ts", "src/old.ts"])),
        };
        let Wrote::Saved(r) = write_pass(&store, &branch, "t", &mut on, &all)
            .await
            .unwrap()
        else {
            panic!("on is written");
        };
        assert_eq!(keys(&r), set(&["/a/one", "/old/route"]));
    }

    /// The head moves while a pass runs: the pass reads what changed and
    /// writes at the new head; no write ever carries its stale view. A move
    /// it can't compare writes nothing and says so.
    #[tokio::test]
    async fn a_moved_head_triggers_a_reread_not_a_stale_write() {
        let store = stored(at_h1(), 1);
        let mut branch = Branch::at("h3");
        branch.changes.insert(
            ("h1".into(), "h3".into()),
            vec![("src/old.ts".into(), None)],
        );
        let mut push1 = push("acme/orders-api", "src/a.ts", "app.get('/a/two', h);");
        push1.commit = "h1".into();
        let Wrote::Saved(r) = write_pass(&store, &branch, "t", &mut push1, &all)
            .await
            .unwrap()
        else {
            panic!("written at the head");
        };
        assert_eq!(
            branch.asked.lock().unwrap().clone(),
            vec![("h1".to_string(), "h3".to_string())]
        );
        assert_eq!(r.commit, "h3");
        assert_eq!(keys(&r), set(&["/a/two"]));
        // Nothing stored ever carried the h1 view after the move.
        assert_eq!(store.kept.lock().unwrap().0.as_ref().unwrap().commit, "h3");
        // A move that can't be compared: an error, and nothing written.
        let before = store.kept.lock().unwrap().clone();
        let mut stale = push("acme/orders-api", "src/a.ts", "app.get('/a/three', h);");
        stale.commit = "h0".into();
        assert!(write_pass(&store, &branch, "t", &mut stale, &all)
            .await
            .is_err());
        assert_eq!(store.kept.lock().unwrap().clone(), before);
    }

    /// Renamed, copied and removed files in a comparison: a rename is its
    /// old path and its new one.
    #[test]
    fn a_comparison_names_both_paths_of_a_rename() {
        let cmp = json!({"files": [
            {"filename": "src/routes/titles.ts", "status": "renamed", "previous_filename": "src/routes/books.ts"},
            {"filename": "src/copy.ts", "status": "copied", "previous_filename": "src/orig.ts"},
            {"filename": "src/gone.ts", "status": "removed"},
            {"filename": "src/a.ts", "status": "modified"}
        ]});
        assert_eq!(
            compare_paths(&cmp).unwrap(),
            [
                "src/a.ts",
                "src/copy.ts",
                "src/gone.ts",
                "src/orig.ts",
                "src/routes/books.ts",
                "src/routes/titles.ts"
            ]
            .map(String::from)
            .to_vec()
        );
        let many: Vec<Value> = (0..300)
            .map(|i| json!({"filename": format!("f{i}.ts")}))
            .collect();
        assert_eq!(compare_paths(&json!({"files": many})), None);
    }

    /// A file renamed while a pass runs: once the pass moves to the head,
    /// nothing is left under the old path, and the new path has its entries.
    #[tokio::test]
    async fn a_rename_during_a_pass_leaves_no_entries_under_the_old_path() {
        let mut base = at_h1();
        base.replace_files(
            &[],
            extract("src/routes/books.ts", "app.get('/books/:id', show);", &all),
        );
        let store = stored(base, 1);
        let cmp = json!({"files": [{"filename": "src/routes/titles.ts", "status": "renamed", "previous_filename": "src/routes/books.ts"}]});
        let at_h2: BTreeMap<&str, &str> =
            [("src/routes/titles.ts", "app.get('/books/:id', show);")].into();
        let changed: Changed = compare_paths(&cmp)
            .unwrap()
            .into_iter()
            .map(|p| {
                let src = at_h2.get(p.as_str()).map(|s| s.to_string());
                (p, src)
            })
            .collect();
        let mut branch = Branch::at("h2");
        branch.changes.insert(("h1".into(), "h2".into()), changed);
        let mut pass = push("acme/orders-api", "src/a.ts", "app.get('/a/one', h);");
        pass.commit = "h1".into();
        let Wrote::Saved(r) = write_pass(&store, &branch, "t", &mut pass, &all)
            .await
            .unwrap()
        else {
            panic!("written at the head");
        };
        assert!(r.entries.iter().all(|e| e.file != "src/routes/books.ts"));
        assert!(r
            .entries
            .iter()
            .any(|e| e.file == "src/routes/titles.ts" && e.key == "/books/{}"));
        assert!(!r.heads.contains_key("src/routes/books.ts"));
    }

    /// Two passes at the head overlap: each keeps the other's entries.
    #[tokio::test]
    async fn interleaved_passes_keep_both_passes_entries() {
        let mut base = rec(
            "acme/orders-api",
            extract("src/a.ts", "app.get('/a/one', h);", &all),
        );
        base.commit = "h2".into();
        let store = stored(base, 1);
        *store.race.lock().unwrap() =
            Some(push("acme/orders-api", "src/b.ts", "app.get('/b/two', h);"));
        let branch = Branch::at("h2");
        let mut ours = push("acme/orders-api", "src/c.ts", "app.get('/c/three', h);");
        let Wrote::Saved(r) = write_pass(&store, &branch, "t", &mut ours, &all)
            .await
            .unwrap()
        else {
            panic!("the pass should have been written after one retry");
        };
        assert_eq!(keys(&r), set(&["/a/one", "/b/two", "/c/three"]));
        let kept = store.kept.lock().unwrap().clone();
        assert_eq!((kept.0.unwrap(), kept.1), (r, 3));
    }

    /// A conflict that outlasts the tries writes nothing: the stored record
    /// is the other writer's, intact, and the caller is told.
    #[tokio::test]
    async fn a_conflict_past_the_tries_leaves_the_stored_record_intact() {
        let mut base = rec(
            "acme/orders-api",
            extract("src/a.ts", "app.get('/a/one', h);", &all),
        );
        base.commit = "h2".into();
        let mut store = stored(base.clone(), 4);
        store.stubborn = true;
        let branch = Branch::at("h2");
        let mut ours = push("acme/orders-api", "src/c.ts", "app.get('/c/three', h);");
        assert_eq!(
            write_pass(&store, &branch, "t", &mut ours, &all)
                .await
                .unwrap(),
            Wrote::Conflict
        );
        assert_eq!(store.kept.lock().unwrap().clone(), (Some(base), 4));
    }

    #[test]
    fn records_are_incremental_bounded_and_round_trip() {
        let mut r = rec("acme/a", extract("src/a.ts", "app.get('/a/b', h);", &all));
        r.replace_files(
            &["src/a.ts".into()],
            extract("src/a.ts", "app.get('/a/c', h);", &all),
        );
        assert_eq!(r.entries.len(), 1);
        assert_eq!(r.entries[0].key, "/a/c");
        let back = Record::from_body(&r.to_body()).unwrap();
        assert_eq!(back, r);
        let mut big = rec("acme/b", Vec::new());
        let many: Vec<Entry> = (0..MAX_ENTRIES + 50)
            .map(|i| Entry::new(Kind::Env, format!("VAR_{i}"), Side::Uses, "x.ts", i))
            .collect();
        big.replace_files(&[], many);
        assert_eq!(big.entries.len(), MAX_ENTRIES);
    }

    #[test]
    fn the_tool_answers_by_file_and_by_key() {
        let idx = bookstore();
        let (t, links) = answer(
            Some(&idx),
            "acme/orders-api",
            &json!({"path": "src/routes/books.ts"}),
        );
        assert!(t.contains("acme/storefront") && !links.is_empty());
        let (t, _) = answer(
            Some(&idx),
            "acme/orders-api",
            &json!({"key": "GET /books/:id"}),
        );
        assert!(t.contains("acme/orders-api exposes") && t.contains("acme/storefront uses"));
        let (t, _) = answer(None, "acme/orders-api", &json!({"key": "x"}));
        assert!(t.contains("search_repo"));
    }

    #[test]
    fn the_compat_section_never_names_a_private_repo_in_a_public_one() {
        let idx = bookstore();
        let links = idx.links("acme/orders-api", &["src/routes/books.ts".into()]);
        let owed = outside(&links, &["acme/orders-api".into()]);
        assert!(!owed.is_empty());
        let private = |r: &str| r == "acme/storefront";
        let public = compat_section(&owed, &[], true, &private).unwrap();
        assert!(public.starts_with(COMPAT_HEADING));
        assert!(!public.contains("acme/storefront") && !public.contains("src/pages/book.tsx"));
        let internal = compat_section(&owed, &[], false, &private).unwrap();
        assert!(internal.contains("acme/storefront at src/pages/book.tsx:1"));
        // A plan that changes the consumer too owes nothing.
        assert!(outside(
            &links,
            &["acme/orders-api".into(), "acme/storefront".into()]
        )
        .is_empty());
        assert!(has_compat(&public));
    }
}
