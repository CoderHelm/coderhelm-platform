//! The change is the smallest one that does what the ticket asks.
//!
//! Picture a ticket that asks to list a few books under one more genre. A
//! pull request that grows past it adds a second map and helpers beside the
//! existing one, turns an insert-only link sync into a replacing upsert that
//! deletes links nobody asked to delete, adds warnings, counters and a log
//! level change in code other jobs share, and a test of hundreds of lines
//! with fake clients and a payload nobody has seen. The right change is a
//! few map entries, an insert that does nothing on conflict, and one small
//! test.
//!
//! Each way the change grew is read here from the diff, with no model:
//!
//! - **A parallel structure** ([`Kind::Parallel`]): a new top-level map,
//!   list, constant table or helper whose name shares its words with an
//!   existing one in the same file (or another changed file). Extend the
//!   existing one.
//! - **Twin helpers in one change** ([`Kind::Twin`]): two new top-level
//!   helpers in the same diff whose bodies are copies of each other, read
//!   from the bodies and signatures, never from the names; a helper and one
//!   it calls are never twins ([`twin_helpers`]). The parallel
//!   check above compares a new definition with the code that was already
//!   there, so three near-identical helpers added together passed it: one
//!   change could add `slugToIds`, `dedupeTagsBySlug` and
//!   `dedupeTagOptionsBySlug` side by side. Share the logic in one.
//! - **Replacing where the base was additive** ([`Kind::Replacing`]): the
//!   diff adds deleting or overwriting semantics (`DELETE`, `ON CONFLICT DO
//!   UPDATE`, `TRUNCATE TABLE`, `REPLACE INTO`, an ORM delete) the base
//!   didn't have there. It blocks unless the ticket asks to delete, replace
//!   or overwrite; no reason in the coder's notes excuses it.
//! - **A log level changed** ([`Kind::LogLevel`]): the same log line or
//!   logger setting at another level. Other code reads those logs.
//! - **Reporting nobody asked for** ([`Kind::Reporting`]): new counters and
//!   log calls in a change whose ticket asks for no report, count or log.
//! - **A test out of proportion** ([`Kind::TestSize`]): many more test
//!   lines than changed code lines.
//! - **An invented outside payload** ([`Kind::InventedPayload`]): a test
//!   that fakes an outside call with a large payload literal while no probe
//!   record (`common::e2e::probe`) shows what the outside system returns.
//!
//! The coder may keep a [`Kind::Parallel`], [`Kind::LogLevel`],
//! [`Kind::Reporting`] or [`Kind::TestSize`] item by saying why on a line
//! `Wider than the ticket: <path>: <why>` in its notes ([`reasons`]).
//!
//! [`vendor_flips`] is the reviewer's check for a test assertion changed to
//! match another company's page while an acceptance criterion of the ticket
//! says otherwise: the product side changes first.

use serde::{Deserialize, Serialize};

use super::feature::reuse::{name_similarity, name_words};

/// Changed files: (path, status, patch), as the compare API gives them.
pub type Diff = [(String, String, String)];

/// How a change grew past its ticket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Parallel,
    Twin,
    Replacing,
    LogLevel,
    Reporting,
    TestSize,
    InventedPayload,
    MadeUpIds,
    WholePath,
}

/// One way the change is wider than its ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Widening {
    pub kind: Kind,
    pub path: String,
    /// What the diff shows, in a few words (names, the line).
    pub what: String,
}

impl Widening {
    /// The heading a report shows it under.
    pub fn point(&self) -> &'static str {
        match self.kind {
            Kind::Parallel => "A parallel structure next to an existing one",
            Kind::Twin => "Near-identical helpers added together",
            Kind::Replacing => "Deletes or overwrites where the code only added",
            Kind::LogLevel => "A log level changed",
            Kind::Reporting => "Reporting the ticket doesn't ask for",
            Kind::TestSize => "A test out of proportion to the change",
            Kind::InventedPayload => "A test payload nobody observed",
            Kind::MadeUpIds => "Made-up ids where the run looked up real ones",
            Kind::WholePath => "A whole code path rewritten for a few named records",
        }
    }

    /// Whether a reason in the coder's notes may keep it.
    pub fn excusable(&self) -> bool {
        !matches!(
            self.kind,
            Kind::Replacing | Kind::InventedPayload | Kind::MadeUpIds
        )
    }

    /// What the coder is told to do, one line.
    pub fn instruction(&self) -> String {
        let why = if self.excusable() {
            format!(
                " If the ticket truly needs it, say why on a line `Wider than the ticket: {}: <why>`.",
                self.path
            )
        } else {
            String::new()
        };
        let what = match self.kind {
            Kind::Parallel => format!(
                "`{}` adds {}. Extend the existing one (add the entries or the parameter there) and remove the new one.",
                self.path, self.what
            ),
            Kind::Twin => format!(
                "`{}` adds {}. Keep one helper with the shared logic (a parameter for what differs) and call it from both places.",
                self.path, self.what
            ),
            Kind::Replacing => format!(
                "`{}` now deletes or overwrites stored data ({}) where the base only added, and the ticket doesn't ask for that. Keep the write additive (insert, `ON CONFLICT DO NOTHING`) and remove the delete or overwrite.",
                self.path, self.what
            ),
            Kind::LogLevel => format!(
                "`{}` changes a log level ({}). Other code and people read those logs; put it back.",
                self.path, self.what
            ),
            Kind::Reporting => format!(
                "`{}` adds reporting the ticket doesn't ask for ({}). Remove the new counters and log lines; follow how the surrounding code already handles the case.",
                self.path, self.what
            ),
            Kind::TestSize => format!(
                "The tests are {} for this change. Cut them to the cases the ticket names: the new behaviour and that nothing else changed, through the code's real entry point.",
                self.what
            ),
            Kind::InventedPayload => format!(
                "`{}` fakes an outside call with a payload nobody observed ({}). Build the fixture from a real response (probe it, or copy an existing fixture in the repository), or test the change below the outside call.",
                self.path, self.what
            ),
            Kind::MadeUpIds => format!(
                "`{}` uses made-up ids ({}) while this run looked up the real records' ids. Use the ids the lookups returned, so the test is about the records the bug is about.",
                self.path, self.what
            ),
            Kind::WholePath => format!(
                "The change rewrites how every record of its kind is processed ({}), while the ticket names only a few. Narrow it to those records and things exactly like them: fix the lookup, table or mapping they go through (its matching or its entries) and leave the shared path as it is.",
                self.what
            ),
        };
        format!("{what}{why}")
    }
}

// ── Words ──────────────────────────────────────────────────────────────────

/// Whether the ticket's words ask for any of `words`.
pub fn ticket_asks(ticket: &str, words: &[&str]) -> bool {
    let t = ticket.to_lowercase();
    words.iter().any(|w| t.contains(w))
}

/// Ticket words that ask to delete, replace or overwrite.
pub const REPLACE_ASKS: &[&str] = &[
    "delete",
    "remove",
    "replace",
    "overwrite",
    "prune",
    "purge",
    "clean up",
    "cleanup",
    "dedup",
    "upsert",
    "update existing",
    "resync",
    "re-sync",
    "truncate",
    "unlink",
    "no longer",
    "drop ",
];

/// Ticket words that ask about logging.
pub const LOG_ASKS: &[&str] = &["log", "verbose", "noisy", "debug"];

/// Ticket words that ask for reporting.
pub const REPORT_ASKS: &[&str] = &[
    "report", "count", "metric", "summary", "warn", "alert", "log", "monitor", "observab",
];

const OUTSIDE_LINE: &str = "wider than the ticket:";

/// The coder's reasons for keeping a wider change, from its notes
/// (`Wider than the ticket: <path>: <why>`).
pub fn reasons(notes: &str) -> Vec<(String, String)> {
    notes
        .lines()
        .filter_map(|l| {
            let l = l.trim().trim_start_matches(['-', '*']).trim();
            let at = l.to_ascii_lowercase().find(OUTSIDE_LINE)?;
            let rest = l[at + OUTSIDE_LINE.len()..].trim();
            let (path, why) = rest.split_once(": ")?;
            let path = path.trim().trim_matches('`').trim();
            let why = why.trim();
            (!path.is_empty() && !why.is_empty()).then(|| (path.to_string(), why.to_string()))
        })
        .collect()
}

// ── Files and lines ────────────────────────────────────────────────────────

fn is_test(path: &str) -> bool {
    super::habits::is_test_path(path)
        || path.to_ascii_lowercase().contains("/e2e/")
        || path.to_ascii_lowercase().starts_with("e2e/")
        || path.contains("/fixtures/")
        || path.contains("/__fixtures__/")
        || path.contains("/testdata/")
}

fn code_file(path: &str) -> bool {
    let l = path.to_lowercase();
    [
        ".sql", ".ts", ".tsx", ".js", ".jsx", ".mjs", ".py", ".rb", ".go", ".rs", ".kt", ".java",
        ".cs", ".php", ".scala",
    ]
    .iter()
    .any(|e| l.ends_with(e))
        && !l.contains(".d.ts")
        && !l.contains("/generated/")
}

fn ext(path: &str) -> &str {
    path.rsplit('.').next().unwrap_or("")
}

/// A patch's added (`+`) or removed (`-`) lines, without headers.
fn lines_of(patch: &str, sign: char) -> Vec<&str> {
    let header = if sign == '+' { "+++" } else { "---" };
    patch
        .lines()
        .filter(|l| l.starts_with(sign) && !l.starts_with(header))
        .map(|l| &l[1..])
        .collect()
}

/// A patch's unchanged context lines.
fn context_of(patch: &str) -> Vec<&str> {
    patch
        .lines()
        .filter(|l| l.starts_with(' '))
        .map(|l| &l[1..])
        .collect()
}

fn non_blank(lines: &[&str]) -> usize {
    lines.iter().filter(|l| !l.trim().is_empty()).count()
}

// ── Definitions ────────────────────────────────────────────────────────────

/// What a top-level definition is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefKind {
    /// A map, list, set or object literal: a lookup table or config.
    Table,
    /// A function or method at the top level.
    Function,
}

/// A top-level definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Def {
    pub name: String,
    pub kind: DefKind,
}

fn ident(s: &str) -> Option<String> {
    let n: String = s
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '$')
        .collect();
    (n.len() >= 3 && !n.chars().next().is_some_and(|c| c.is_ascii_digit())).then_some(n)
}

fn table_value(v: &str) -> bool {
    let v = v.trim_start();
    [
        "{",
        "[",
        "(",
        "dict(",
        "frozenset(",
        "set(",
        "mappingproxytype(",
        "new map",
        "new set",
        "object.freeze(",
        "map[",
        "phf_map!",
        "hashmap",
        "btreemap",
        "&[",
    ]
    .iter()
    .any(|p| v.to_lowercase().starts_with(p))
}

/// The definition a line makes at the top level of a file, by language.
/// Indented lines (inside a class or function) define nothing here.
pub fn top_level_def(line: &str, path: &str) -> Option<Def> {
    if line.starts_with([' ', '\t']) || line.trim().is_empty() {
        return None;
    }
    let l = line.trim_end();
    match ext(path) {
        "py" => {
            if let Some(r) = l
                .strip_prefix("def ")
                .or_else(|| l.strip_prefix("async def "))
            {
                return ident(r).map(|name| Def {
                    name,
                    kind: DefKind::Function,
                });
            }
            let (lhs, rhs) = l.split_once('=')?;
            if rhs.starts_with('=') || lhs.contains('(') {
                return None;
            }
            let name = ident(lhs.split(':').next()?.trim())?;
            table_value(rhs).then_some(Def {
                name,
                kind: DefKind::Table,
            })
        }
        "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" => {
            let r = l.strip_prefix("export ").unwrap_or(l);
            let r = r.strip_prefix("default ").unwrap_or(r);
            let r = r.strip_prefix("async ").unwrap_or(r);
            if let Some(f) = r.strip_prefix("function ") {
                return ident(f.trim_start_matches('*').trim_start()).map(|name| Def {
                    name,
                    kind: DefKind::Function,
                });
            }
            let decl = ["const ", "let ", "var "]
                .iter()
                .find_map(|k| r.strip_prefix(k))?;
            let name = ident(decl)?;
            let rhs = decl.split_once('=')?.1.trim_start();
            let rhs_l = rhs.to_lowercase();
            // A generic arrow function: `<T extends X>(items: T[]) =>`, its
            // parameters often on the next lines.
            let generic_arrow = rhs_l.starts_with('<')
                && (rhs_l.contains("=>")
                    || rhs_l.contains(">(")
                    || rhs_l.trim_end().ends_with('('));
            if rhs_l.starts_with("(") && (rhs_l.contains("=>") || rhs_l.starts_with("(async"))
                || rhs_l.starts_with("async")
                || rhs_l.starts_with("function")
                || generic_arrow
            {
                return Some(Def {
                    name,
                    kind: DefKind::Function,
                });
            }
            table_value(rhs).then_some(Def {
                name,
                kind: DefKind::Table,
            })
        }
        "rs" => {
            let r = l
                .strip_prefix("pub(crate) ")
                .or_else(|| l.strip_prefix("pub(super) "))
                .or_else(|| l.strip_prefix("pub "))
                .unwrap_or(l);
            let r = r.strip_prefix("async ").unwrap_or(r);
            if let Some(f) = r.strip_prefix("fn ") {
                return ident(f).map(|name| Def {
                    name,
                    kind: DefKind::Function,
                });
            }
            let decl = ["static ", "const "]
                .iter()
                .find_map(|k| r.strip_prefix(k))?;
            let name = ident(decl)?;
            let (ty, rhs) = decl.split_once('=').unwrap_or((decl, ""));
            let ty = ty.to_lowercase();
            (ty.contains("map") || ty.contains('[') || ty.contains("set") || table_value(rhs))
                .then_some(Def {
                    name,
                    kind: DefKind::Table,
                })
        }
        "go" => {
            if let Some(f) = l.strip_prefix("func ") {
                return ident(f).map(|name| Def {
                    name,
                    kind: DefKind::Function,
                });
            }
            let decl = l.strip_prefix("var ")?;
            let name = ident(decl)?;
            let rhs = decl.split_once('=')?.1;
            table_value(rhs).then_some(Def {
                name,
                kind: DefKind::Table,
            })
        }
        "rb" => {
            let (lhs, rhs) = l.split_once('=')?;
            let name = ident(lhs.trim())?;
            (name
                .chars()
                .all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit())
                && table_value(rhs))
            .then_some(Def {
                name,
                kind: DefKind::Table,
            })
        }
        _ => None,
    }
}

/// Every top-level definition in `text`.
pub fn defs(text: &str, path: &str) -> Vec<Def> {
    text.lines()
        .filter_map(|l| top_level_def(l, path))
        .collect()
}

/// Whether a new definition parallels an existing one: the same kind, and
/// names that share at least two words and half of the smaller name's.
pub fn parallels(new: &Def, old: &Def) -> bool {
    if new.kind != old.kind || new.name == old.name {
        return false;
    }
    let a = name_words(&new.name);
    let b = name_words(&old.name);
    let shared = a.iter().filter(|w| b.contains(w)).count();
    let smaller = a.len().min(b.len()).max(1);
    shared >= 2 && shared * 2 >= smaller && name_similarity(&new.name, &old.name) >= 0.34
}

/// The new definitions of an edit that parallel one already in the file,
/// as (new, existing). An existing one the edit removes was renamed, not
/// paralleled.
pub fn parallel_in_edit(path: &str, old: &str, new: &str) -> Vec<(Def, Def)> {
    let before = defs(old, path);
    let after = defs(new, path);
    let mut out = Vec::new();
    for d in after
        .iter()
        .filter(|d| !before.iter().any(|b| b.name == d.name))
    {
        if let Some(e) = before
            .iter()
            .filter(|b| after.iter().any(|a| a.name == b.name))
            .find(|b| parallels(d, b))
        {
            out.push((d.clone(), e.clone()));
        }
    }
    out
}

/// The parallel structures a diff adds: new top-level definitions next to
/// a similar existing one in the same file's base (`base`, by path) or its
/// patch's context, or in another changed file's base.
///
/// Both sides are checked against the base: a definition the base already
/// has is never new (a changed signature shows as removed and added), and
/// when the file's base was read, "existing" means on the base. A review
/// once called a function that had been on the main branch for months the
/// new one, beside the builder the branch had really added.
pub fn parallel_structures(diff: &Diff, base: &[(String, String)]) -> Vec<Widening> {
    let mut out = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || !code_file(path) || is_test(path) {
            continue;
        }
        let removed: Vec<Def> = lines_of(patch, '-')
            .into_iter()
            .filter_map(|l| top_level_def(l, path))
            .collect();
        let added: Vec<Def> = lines_of(patch, '+')
            .into_iter()
            .filter_map(|l| top_level_def(l, path))
            .collect();
        let base_read = base.iter().any(|(p, _)| p == path);
        let on_base: Vec<Def> = base
            .iter()
            .filter(|(p, _)| p == path)
            .flat_map(|(_, t)| defs(t, path))
            .collect();
        let mut existing: Vec<Def> = on_base.clone();
        existing.extend(
            context_of(patch)
                .into_iter()
                .filter_map(|l| top_level_def(l, path))
                .filter(|d| !base_read || on_base.iter().any(|b| b.name == d.name)),
        );
        // Removed and not added back: gone. Removed and added back: its
        // signature changed, and it is still the existing one.
        existing.retain(|e| {
            !removed.iter().any(|r| r.name == e.name) || added.iter().any(|a| a.name == e.name)
        });
        for d in &added {
            let was_there = on_base.iter().any(|b| b.name == d.name)
                || removed.iter().any(|r| r.name == d.name);
            if was_there || existing.iter().any(|e| e.name == d.name) {
                continue;
            }
            if let Some(e) = existing.iter().find(|e| parallels(d, e)) {
                let what = format!("`{}` next to the existing `{}`", d.name, e.name);
                if !out.iter().any(|w: &Widening| w.what == what) {
                    out.push(Widening {
                        kind: Kind::Parallel,
                        path: path.clone(),
                        what,
                    });
                }
            }
        }
    }
    out
}

// ── Twin helpers in one change ─────────────────────────────────────────────

/// The new side of a patch: its added and unchanged lines, in order.
fn new_side(patch: &str) -> String {
    patch
        .lines()
        .filter(|l| (l.starts_with('+') && !l.starts_with("+++")) || l.starts_with(' '))
        .map(|l| &l[1..])
        .collect::<Vec<_>>()
        .join("\n")
}

const KEYWORDS: &[&str] = &[
    "export",
    "const",
    "let",
    "var",
    "return",
    "if",
    "else",
    "function",
    "async",
    "await",
    "new",
    "true",
    "false",
    "null",
    "undefined",
    "is",
    "fn",
    "pub",
    "def",
    "self",
    "this",
    "in",
    "of",
    "for",
    "extends",
    "None",
    "True",
    "False",
    "not",
    "and",
    "or",
    "mut",
    "impl",
];

/// A body's shape: keywords, punctuation and member names (`.filter`,
/// `.has`) kept; every other name made `_`, so two helpers that differ only
/// in their names and types read the same.
pub fn shape(body: &str) -> Vec<String> {
    let mut out = Vec::new();
    let chars: Vec<char> = body.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c.is_ascii_alphanumeric() || c == '_' || c == '$' {
            let start = i;
            while i < chars.len()
                && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '$')
            {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            let member = start > 0 && chars[start - 1] == '.';
            if KEYWORDS.contains(&word.as_str()) || member {
                out.push(word);
            } else {
                out.push("_".to_string());
            }
            continue;
        }
        out.push(c.to_string());
        i += 1;
    }
    out
}

/// How alike two bodies' shapes are, 0 to 1: shared runs of four tokens.
pub fn shape_similarity(a: &str, b: &str) -> f64 {
    let grams = |s: &str| -> std::collections::BTreeSet<String> {
        let t = shape(s);
        t.windows(4).map(|w| w.join(" ")).collect()
    };
    let (a, b) = (grams(a), grams(b));
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    a.intersection(&b).count() as f64 / a.union(&b).count() as f64
}

/// Whether `body` names `name` as a word: a call (`name(`, `.name(`,
/// `::name(`) or the function passed as a value.
fn names(body: &str, name: &str) -> bool {
    let bytes = body.as_bytes();
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';
    let mut from = 0;
    while let Some(i) = body[from..].find(name) {
        let at = from + i;
        let end = at + name.len();
        let before = at == 0 || !is_word(bytes[at - 1]);
        let after = end >= bytes.len() || !is_word(bytes[end]);
        if before && after {
            return true;
        }
        from = end;
    }
    false
}

/// A body without its first line (the definition, which names itself).
fn after_definition(body: &str) -> &str {
    body.split_once('\n').map(|(_, rest)| rest).unwrap_or("")
}

/// Whether two new helpers are twins: copies of one body, read from the
/// bodies and signatures alone. Bodies at least seven tenths alike; or at
/// least four tenths alike with the same signature (the same inputs and
/// output, parameter and return types kept), the same steps under other
/// names. Never from names, or from being added in the same change: two
/// helpers named alike that take other inputs and do other things are two
/// helpers. Never a helper and one it calls (a wrapper is not a copy).
/// Bodies of fewer than three lines are too short to compare.
pub fn twins(a: &Def, a_body: &str, b: &Def, b_body: &str) -> bool {
    if a.kind != DefKind::Function || b.kind != DefKind::Function || a.name == b.name {
        return false;
    }
    if names(after_definition(a_body), &b.name) || names(after_definition(b_body), &a.name) {
        return false;
    }
    let lines = |s: &str| s.lines().filter(|l| !l.trim().is_empty()).count();
    if lines(a_body) < 3 || lines(b_body) < 3 {
        return false;
    }
    let sim = shape_similarity(a_body, b_body);
    sim >= 0.7 || (sim >= 0.4 && same_signature(&typed_signature(a_body), &typed_signature(b_body)))
}

/// A definition's signature with its types: from its generic parameters
/// and parameter list (over as many lines as they take) to its body, with
/// the type names kept and the parameter names (a name before `:`) dropped.
/// A generic parameter reads `?`. So `(rows: Row[])` and `(codes: Code[])`
/// differ, `(items: Item[])` and `(rows: Item[])` don't.
fn typed_signature(body: &str) -> Vec<String> {
    let text: String = body.lines().collect::<Vec<_>>().join(" ");
    let Some(open) = text.find('(') else {
        return Vec::new();
    };
    // Generic parameters: `<T extends {...}, U>` before the parameters.
    let mut generics: Vec<String> = Vec::new();
    if let (Some(lt), Some(gt)) = (text[..open].find('<'), text[..open].rfind('>')) {
        if lt < gt {
            let mut depth = 0;
            let mut piece = String::new();
            for c in text[lt + 1..gt].chars().chain([',']) {
                match c {
                    '<' | '{' | '(' | '[' => depth += 1,
                    '>' | '}' | ')' | ']' => depth -= 1,
                    ',' if depth == 0 => {
                        if let Some(n) = ident(piece.trim()) {
                            generics.push(n);
                        } else if let Some(n) = piece.split_whitespace().next() {
                            generics.push(n.to_string());
                        }
                        piece.clear();
                        continue;
                    }
                    _ => {}
                }
                piece.push(c);
            }
        }
    }
    // The parameters to their closing parenthesis, then the return type to
    // where the body starts.
    let chars: Vec<char> = text[open..].chars().collect();
    let mut depth = 0;
    let mut end = chars.len();
    for (i, c) in chars.iter().enumerate() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    end = i + 1;
                    break;
                }
            }
            _ => {}
        }
    }
    let rest: String = chars[end..].iter().collect();
    let ret_end = ["{", "=>", "where "]
        .iter()
        .filter_map(|m| rest.find(m))
        .min()
        .unwrap_or(rest.len().min(120));
    let sig: Vec<char> = chars[..end]
        .iter()
        .copied()
        .chain(rest[..ret_end].chars())
        .collect();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < sig.len() {
        let c = sig[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c.is_ascii_alphanumeric() || c == '_' || c == '$' {
            let s = i;
            while i < sig.len()
                && (sig[i].is_ascii_alphanumeric() || sig[i] == '_' || sig[i] == '$')
            {
                i += 1;
            }
            let word: String = sig[s..i].iter().collect();
            let mut j = i;
            while j < sig.len() && sig[j] == ' ' {
                j += 1;
            }
            let param = sig.get(j) == Some(&':') && sig.get(j + 1) != Some(&':');
            if !param {
                out.push(if generics.contains(&word) {
                    "?".to_string()
                } else {
                    word
                });
            }
            continue;
        }
        out.push(c.to_string());
        i += 1;
    }
    out
}

/// Whether two typed signatures take and give the same things: token by
/// token, a generic parameter (`?`) standing for any one type.
fn same_signature(a: &[String], b: &[String]) -> bool {
    !a.is_empty()
        && a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| x == y || x == "?" || y == "?")
}

/// A new helper of a diff with its body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewHelper {
    pub path: String,
    pub def: Def,
    pub body: String,
}

/// The top-level definitions a diff adds (not renames of removed ones),
/// with their bodies from the patch's new side.
pub fn new_helpers(diff: &Diff) -> Vec<NewHelper> {
    let mut out = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || !code_file(path) || is_test(path) {
            continue;
        }
        let removed: Vec<String> = lines_of(patch, '-')
            .into_iter()
            .filter_map(|l| top_level_def(l, path))
            .map(|d| d.name)
            .collect();
        let context: Vec<String> = context_of(patch)
            .into_iter()
            .filter_map(|l| top_level_def(l, path))
            .map(|d| d.name)
            .collect();
        let text = new_side(patch);
        for d in lines_of(patch, '+')
            .into_iter()
            .filter_map(|l| top_level_def(l, path))
        {
            if removed.contains(&d.name)
                || context.contains(&d.name)
                || out
                    .iter()
                    .any(|h: &NewHelper| h.path == *path && h.def.name == d.name)
            {
                continue;
            }
            let body = body_of(&text, path, &d.name).unwrap_or_default();
            out.push(NewHelper {
                path: path.clone(),
                def: d,
                body,
            });
        }
    }
    out
}

/// New helpers in one diff that are twins of one added before them in it
/// ([`twins`]): the parallel check compares new code with old, never new
/// with new.
pub fn twin_helpers(diff: &Diff) -> Vec<Widening> {
    let found = new_helpers(diff);
    let mut out = Vec::new();
    for (i, b) in found.iter().enumerate() {
        if let Some(a) = found[..i]
            .iter()
            .find(|a| twins(&a.def, &a.body, &b.def, &b.body))
        {
            let where_a = if a.path == b.path {
                String::new()
            } else {
                format!(" (in `{}`)", a.path)
            };
            out.push(Widening {
                kind: Kind::Twin,
                path: b.path.clone(),
                what: format!(
                    "`{}` next to `{}`{where_a}, added in the same change",
                    b.def.name, a.def.name
                ),
            });
        }
    }
    out
}

// ── Replacing semantics ────────────────────────────────────────────────────

/// Statements that delete or overwrite stored rows, with how a report
/// names each.
const REPLACING: &[(&str, &str)] = &[
    ("do update", "`ON CONFLICT DO UPDATE`"),
    ("on_conflict_do_update", "`on_conflict_do_update`"),
    ("delete from", "`DELETE FROM`"),
    ("truncate table", "`TRUNCATE TABLE`"),
    ("insert or replace", "`INSERT OR REPLACE`"),
    ("replace into", "`REPLACE INTO`"),
    ("when matched then update", "`MERGE ... UPDATE`"),
    ("when matched then delete", "`MERGE ... DELETE`"),
    (
        "when not matched by source",
        "`MERGE ... NOT MATCHED BY SOURCE`",
    ),
    (".delete()", "an ORM delete"),
    ("delete_many(", "`delete_many`"),
    ("destroy_all", "`destroy_all`"),
    ("bulk_delete", "a bulk delete"),
    ("drop table", "`DROP TABLE`"),
];

fn count(lines: &[&str], token: &str) -> usize {
    lines
        .iter()
        .filter(|l| {
            let t = l.trim_start();
            !(t.starts_with("--") || t.starts_with('#') || t.starts_with("//"))
        })
        .map(|l| l.to_lowercase().matches(token).count())
        .sum()
}

/// Deleting or overwriting statements the diff adds where its base had
/// none of that kind: an insert-only path made replacing.
pub fn replacing(diff: &Diff, base: &[(String, String)]) -> Vec<Widening> {
    let mut out = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || !code_file(path) || is_test(path) {
            continue;
        }
        let added = lines_of(patch, '+');
        let removed = lines_of(patch, '-');
        let base_text = base
            .iter()
            .find(|(p, _)| p == path)
            .map(|(_, t)| t.as_str());
        let mut found = Vec::new();
        for (token, name) in REPLACING {
            let a = count(&added, token);
            if a == 0 || a <= count(&removed, token) {
                continue;
            }
            // The base file had none of it: the path was additive. In a new
            // file every one is new.
            let had = base_text
                .map(|t| t.to_lowercase().matches(token).count())
                .unwrap_or_else(|| count(&context_of(patch), token));
            if status == "added" || had == 0 {
                found.push(*name);
            }
        }
        if !found.is_empty() {
            out.push(Widening {
                kind: Kind::Replacing,
                path: path.clone(),
                what: found.join(", "),
            });
        }
    }
    out
}

// ── What a helper does to stored rows ──────────────────────────────────────

/// What a function does to rows already stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Writes {
    /// It adds rows and leaves existing ones as they are.
    InsertOnly,
    /// It deletes, overwrites or replaces existing rows; the statements
    /// that show it.
    Replacing(Vec<String>),
    /// It writes nothing the check can see.
    None,
}

const INSERTS: &[&str] = &[
    "insert into",
    "do nothing",
    "on_conflict_do_nothing",
    "bulk_create(",
    "insert_many(",
    "insert_one(",
    ".add(",
    ".create(",
    "get_or_create(",
];

/// The text of the top-level definition `name` in `text`: from its line to
/// the next top-level definition (or a line back at the left margin that
/// isn't a closing bracket or a decorator).
pub fn body_of(text: &str, path: &str, name: &str) -> Option<String> {
    let lines: Vec<&str> = text.lines().collect();
    let start = lines
        .iter()
        .position(|l| top_level_def(l, path).is_some_and(|d| d.name == name))?;
    let mut out = vec![lines[start]];
    for l in &lines[start + 1..] {
        let t = l.trim_start();
        let at_margin = !l.is_empty() && !l.starts_with([' ', '\t']);
        if at_margin && !(t.starts_with('}') || t.starts_with(')') || t.starts_with(']')) {
            break;
        }
        out.push(l);
    }
    Some(out.join("\n"))
}

/// What a function body does to stored rows: deleting or overwriting
/// statements (or a delete followed by an insert, a `.set(` that replaces a
/// relation) make it replacing; an insert with none of them, insert only.
pub fn write_semantics(body: &str) -> Writes {
    let lines: Vec<&str> = body
        .lines()
        .filter(|l| {
            let t = l.trim_start();
            !(t.starts_with('#') || t.starts_with("//") || t.starts_with("--"))
        })
        .collect();
    let low = lines.join("\n").to_lowercase();
    let mut how: Vec<String> = REPLACING
        .iter()
        .filter(|(t, _)| low.contains(t))
        .map(|(_, n)| n.to_string())
        .collect();
    let writes_db = [
        "execute(", "query(", ".save(", "insert", "session.", "cursor",
    ]
    .iter()
    .any(|w| low.contains(w));
    if low.contains(".set(") && writes_db {
        how.push("a `.set(` that replaces a relation".to_string());
    }
    let delete = low.find("delete ").or_else(|| low.find("delete("));
    let insert = low.rfind("insert");
    if let (Some(d), Some(i)) = (delete, insert) {
        if d < i && !how.iter().any(|h| h.contains("DELETE")) {
            how.push("a delete followed by an insert".to_string());
        }
    }
    if !how.is_empty() {
        return Writes::Replacing(how);
    }
    if INSERTS.iter().any(|t| low.contains(t)) {
        return Writes::InsertOnly;
    }
    Writes::None
}

/// Whether the code paths in `texts` only insert: at least one insert and
/// no deleting or overwriting statement.
pub fn inserts_only(texts: &[&str]) -> bool {
    let all = texts.join("\n");
    matches!(write_semantics(&all), Writes::InsertOnly)
}

// ── Logging and reporting ──────────────────────────────────────────────────

const LEVELS: &[&str] = &[
    "warning", "critical", "debug", "info", "warn", "error", "fatal", "trace",
];

fn level_free(line: &str) -> String {
    let mut s = line.trim().to_lowercase();
    for l in LEVELS {
        s = s.replace(l, "<lvl>");
    }
    s
}

fn has_level(line: &str) -> bool {
    let l = line.to_lowercase();
    LEVELS.iter().any(|w| l.contains(w))
        && (l.contains("log") || l.contains("!(") || l.contains("setlevel") || l.contains("level"))
}

/// Log lines and logger settings the diff keeps but moves to another level.
pub fn log_levels(diff: &Diff) -> Vec<Widening> {
    let mut out = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || is_test(path) {
            continue;
        }
        let removed: Vec<&str> = lines_of(patch, '-')
            .into_iter()
            .filter(|l| has_level(l))
            .collect();
        for a in lines_of(patch, '+').into_iter().filter(|l| has_level(l)) {
            if let Some(r) = removed.iter().find(|r| {
                level_free(r) == level_free(a) && r.trim().to_lowercase() != a.trim().to_lowercase()
            }) {
                out.push(Widening {
                    kind: Kind::LogLevel,
                    path: path.clone(),
                    what: format!(
                        "`{}` became `{}`",
                        common::truncate_str(r.trim(), 80),
                        common::truncate_str(a.trim(), 80)
                    ),
                });
                break;
            }
        }
    }
    out
}

fn is_counter(line: &str) -> bool {
    let l = line.to_lowercase().replace(' ', "");
    l.contains("+=1")
        || l.contains("++;")
        || l.contains(".inc(")
        || l.contains("counter(")
        || l.contains("fetch_add(")
}

fn is_log_call(line: &str) -> bool {
    let l = line.trim_start().to_lowercase();
    [
        "logger.",
        "logging.",
        "log.",
        "self.log.",
        "warn!(",
        "info!(",
        "debug!(",
        "console.warn(",
        "console.info(",
        "console.debug(",
        "warnings.warn(",
    ]
    .iter()
    .any(|p| l.starts_with(p) || l.contains(&format!(" {p}")) || l.contains(&format!("({p}")))
}

/// New counters and log calls in non-test code: (counters, log calls).
pub fn reporting_added(diff: &Diff) -> Vec<(String, usize, usize)> {
    diff.iter()
        .filter(|(p, s, _)| s != "removed" && code_file(p) && !is_test(p))
        .map(|(p, _, patch)| {
            let added = lines_of(patch, '+');
            let removed = lines_of(patch, '-');
            let counters = added.iter().filter(|l| is_counter(l)).count();
            let logs = added.iter().filter(|l| is_log_call(l)).count();
            let was_counters = removed.iter().filter(|l| is_counter(l)).count();
            let was_logs = removed.iter().filter(|l| is_log_call(l)).count();
            (
                p.clone(),
                counters.saturating_sub(was_counters),
                logs.saturating_sub(was_logs),
            )
        })
        .filter(|(_, c, l)| *c > 0 || *l > 0)
        .collect()
}

/// Reporting the diff adds that the ticket doesn't ask for: two or more new
/// counters, a counter and a log call, or three or more log calls in a file.
pub fn reporting(diff: &Diff) -> Vec<Widening> {
    reporting_added(diff)
        .into_iter()
        .filter(|(_, c, l)| *c >= 2 || (*c >= 1 && *l >= 1) || *l >= 3)
        .map(|(path, c, l)| Widening {
            kind: Kind::Reporting,
            path,
            what: format!("{c} new counter(s), {l} new log call(s)"),
        })
        .collect()
}

// ── Tests ──────────────────────────────────────────────────────────────────

/// Added test lines against added code lines: a test of more than 200
/// lines and twice the code, or more than 120 lines and four times it.
pub fn test_size(diff: &Diff) -> Vec<Widening> {
    let mut tests = 0;
    let mut code = 0;
    let mut biggest = (String::new(), 0usize);
    for (path, status, patch) in diff {
        if status == "removed" {
            continue;
        }
        let n = non_blank(&lines_of(patch, '+'));
        if is_test(path) {
            tests += n;
            if n > biggest.1 {
                biggest = (path.clone(), n);
            }
        } else if code_file(path) {
            code += n;
        }
    }
    let out_of_proportion = (tests > 200 && tests > 2 * code) || (tests > 120 && tests > 4 * code);
    if !out_of_proportion {
        return Vec::new();
    }
    vec![Widening {
        kind: Kind::TestSize,
        path: biggest.0,
        what: format!("{tests} added lines against {code} lines of changed code"),
    }]
}

/// Letters and digits only, lower case: `private-events`, `PrivateEvents`
/// and `/private_events` read the same.
fn squashed(text: &str) -> String {
    text.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// File stems that name no module of their own: the folder above names it.
const PLAIN_STEMS: &[&str] = &[
    "index", "page", "route", "layout", "main", "mod", "lib", "utils", "util", "types", "helpers",
    "init", "app", "view", "template", "default",
];

/// What a change edits, by name: each changed code file's module (its stem,
/// or its folder's name when the stem is a plain `index` or `page`), and
/// each top-level definition its hunks add or sit in. Names of fewer than
/// five letters are left out: they match too much.
fn edited_names(diff: &Diff) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || is_test(path) || !code_file(path) {
            continue;
        }
        let segs: Vec<&str> = path.split('/').collect();
        let stem = segs
            .last()
            .and_then(|n| n.split('.').next())
            .unwrap_or_default();
        let module = if PLAIN_STEMS.contains(&stem.to_ascii_lowercase().as_str()) {
            segs.iter()
                .rev()
                .skip(1)
                .find(|d| !d.starts_with('(') && !d.starts_with('[') && !d.is_empty())
                .copied()
                .unwrap_or(stem)
        } else {
            stem
        };
        out.push(module.to_string());
        for l in patch.lines() {
            let def = if let Some(h) = l.strip_prefix("@@") {
                // The hunk header names the definition the hunk sits in.
                h.split_once("@@")
                    .and_then(|(_, ctx)| top_level_def(ctx.trim(), path))
            } else {
                l.strip_prefix('+')
                    .filter(|_| !l.starts_with("+++"))
                    .and_then(|a| top_level_def(a, path))
            };
            if let Some(d) = def {
                out.push(d.name);
            }
        }
    }
    out.retain(|n| squashed(n).len() >= 5);
    out.sort();
    out.dedup();
    out
}

/// What a test file in the change exercises of the change itself: the
/// first edited module or definition ([`edited_names`]) its path or its
/// added lines name (an import, a call, the route a page serves). `None`
/// when it names none of them: then it tests something the change didn't
/// edit. A test of the changed behaviour is the proof of the change, and
/// its size is no evidence against it: an end-to-end spec a size check
/// once asked to cut was the one that caught a regression after merge.
pub fn exercises_change(test_path: &str, diff: &Diff) -> Option<String> {
    let (_, _, patch) = diff.iter().find(|(p, _, _)| p == test_path)?;
    let added = lines_of(patch, '+').join("\n");
    let text = squashed(&format!("{test_path}\n{added}"));
    edited_names(diff)
        .into_iter()
        .find(|n| text.contains(&squashed(n)) || added.contains(n.as_str()))
        .map(|n| format!("`{n}`"))
}

/// Test cases in one file that check the same behaviour the same way:
/// three or more added `it(`/`test(` cases whose bodies are the same once
/// their literals (strings, numbers) are taken out. One case with the
/// real ids, or one assertion over the list, covers them. A run once added
/// four near-identical cases per helper, about 600 test lines for a
/// 50-line fix.
pub fn repeated_cases(diff: &Diff) -> Vec<Widening> {
    let start =
        regex::Regex::new(r#"^\s*(?:it|test)(?:\.each\b.*)?\(\s*["'`]"#).expect("valid regex");
    let lit =
        regex::Regex::new(r#""[^"]*"|'[^']*'|`[^`]*`|\b\d+(?:\.\d+)?\b"#).expect("valid regex");
    let mut out = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || !is_test(path) {
            continue;
        }
        let mut cases: Vec<String> = Vec::new();
        let mut open = false;
        for line in lines_of(patch, '+') {
            if start.is_match(line) {
                cases.push(String::new());
                open = true;
            } else if line.trim_start().starts_with("})") {
                // The case's closing line: what follows isn't its body.
                open = false;
            } else if let Some(c) = cases.last_mut().filter(|_| open) {
                let shape = lit.replace_all(line.trim(), "_");
                if !shape.is_empty() {
                    c.push_str(&shape);
                    c.push('\n');
                }
            }
        }
        let mut counts: std::collections::BTreeMap<&str, usize> = Default::default();
        for c in cases.iter().filter(|c| c.lines().count() >= 2) {
            *counts.entry(c.as_str()).or_default() += 1;
        }
        if let Some(n) = counts.values().copied().filter(|n| *n >= 3).max() {
            out.push(Widening {
                kind: Kind::TestSize,
                path: path.clone(),
                what: format!(
                    "{n} added cases with the same body but their values: one case per behaviour"
                ),
            });
        }
    }
    out
}

const FAKES: &[&str] = &[
    "class fake",
    "class mock",
    "class stub",
    "magicmock(",
    "mock.patch(",
    "@patch(",
    "monkeypatch.setattr(",
    "responses.add(",
    "nock(",
    "route.fulfill(",
    "jest.mock(",
    "vi.mock(",
    "mockresolvedvalue(",
    "mockreturnvalue(",
    "httpretty.register_uri(",
    "requests_mock",
];

fn payload_key(line: &str) -> bool {
    let t = line.trim_start();
    let Some(q) = t.chars().next().filter(|c| matches!(c, '"' | '\'')) else {
        return false;
    };
    let rest = &t[1..];
    let Some(end) = rest.find(q) else {
        return false;
    };
    let key = &rest[..end];
    !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        && rest[end + 1..].trim_start().starts_with(':')
}

/// Test fixtures with invented ids (`item-a`, `id-1`) while the run's
/// lookups (`lookups`: their recorded lines) returned real ones
/// (`common::fixture_ids`).
pub fn made_up_ids(diff: &Diff, lookups: &[String]) -> Vec<Widening> {
    let looked = common::fixture_ids::looked_up_ids(lookups);
    let found = common::fixture_ids::made_up(diff, &looked);
    let mut out: Vec<Widening> = Vec::new();
    for m in found {
        match out.iter_mut().find(|w| w.path == m.path) {
            Some(w) => w.what = format!("{}, `{}`", w.what, m.value),
            None => out.push(Widening {
                kind: Kind::MadeUpIds,
                path: m.path,
                what: format!("`{}`", m.value),
            }),
        }
    }
    out
}

/// Tests that fake an outside call with a large payload literal (twelve or
/// more keys), or add a JSON fixture of that size, while no probe record
/// shows what the outside system returns.
pub fn invented_payloads(diff: &Diff, has_probe: bool) -> Vec<Widening> {
    if has_probe {
        return Vec::new();
    }
    let mut out = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || !is_test(path) {
            continue;
        }
        let added = lines_of(patch, '+');
        let keys = added.iter().filter(|l| payload_key(l)).count();
        let low = added.join("\n").to_lowercase();
        let fakes = FAKES.iter().filter(|f| low.contains(*f)).count();
        let fixture = path.ends_with(".json") && status == "added";
        if keys >= 12 && (fakes > 0 || fixture) {
            out.push(Widening {
                kind: Kind::InventedPayload,
                path: path.clone(),
                what: format!(
                    "{keys} payload keys{}",
                    if fakes > 0 {
                        format!(" behind {fakes} kind(s) of fake")
                    } else {
                        " in a new fixture".to_string()
                    }
                ),
            });
        }
    }
    out
}

// ── A whole path rewritten for a few records ───────────────────────────────

/// Changed code lines (added and removed, not entries of a map or list, not
/// comments) past which a change for a few named records rewrites a path.
pub const WHOLE_PATH_LINES: usize = 40;
/// Up to this many records named, a ticket is about those records.
pub const FEW_RECORDS: usize = 12;

/// Ticket words that ask for every record of a kind, beside "all" or
/// "every" before a noun ([`names_every_of_a_kind`]).
const EVERY_ASKS: &[&str] = &[
    "for all ",
    "for every ",
    "across all",
    "refactor",
    "rewrite",
];

/// Whether a ticket asks for every record of a kind: "all" before a plural
/// noun ("all records", "all listings") or "every" before a noun ("every
/// record"), whatever the kind is called.
pub fn names_every_of_a_kind(ticket: &str) -> bool {
    let t = ticket.to_lowercase();
    let words: Vec<&str> = t
        .split(|c: char| !c.is_alphanumeric() && c != '-')
        .filter(|w| !w.is_empty())
        .collect();
    words.windows(2).any(|w| {
        let noun = w[1];
        let alpha = noun.chars().all(|c| c.is_alphabetic() || c == '-');
        match w[0] {
            "all" => alpha && noun.len() >= 4 && noun.ends_with('s') && !noun.ends_with("ss"),
            "every" => alpha && noun.len() >= 3 && !matches!(noun, "time" | "other" | "one"),
            _ => false,
        }
    })
}

/// A changed line that is an entry of a map or list, a bracket, or a
/// comment: what a lookup fix adds without changing how records flow.
fn entry_line(line: &str) -> bool {
    let t = line.trim();
    if t.is_empty()
        || t.starts_with('#')
        || t.starts_with("//")
        || t.starts_with("--")
        || t.chars()
            .all(|c| matches!(c, '{' | '}' | '[' | ']' | '(' | ')' | ',' | ';'))
    {
        return true;
    }
    let quoted = t.starts_with('\'') || t.starts_with('"');
    quoted && (t.contains("':") || t.contains("\":") || t.ends_with("',") || t.ends_with("\","))
}

/// A change that rewrites a code path while its ticket names a few records
/// (`common::repro_first::ticket_ids`): more than [`WHOLE_PATH_LINES`]
/// changed code lines that are no entries of a map or list. A ticket that
/// names a few books shelved under the wrong genre needs a fix in the
/// existing lookup and a couple of entries, not hundreds of changed lines
/// across the job that loads every book. A `Wider than the
/// ticket:` line keeps it, with the reason the narrower change can't work.
pub fn whole_path(diff: &Diff, ticket: &str) -> Vec<Widening> {
    let named = common::repro_first::ticket_ids(ticket).len();
    if named == 0
        || named > FEW_RECORDS
        || ticket_asks(ticket, EVERY_ASKS)
        || names_every_of_a_kind(ticket)
    {
        return Vec::new();
    }
    let mut lines = 0;
    let mut files: Vec<(&str, usize)> = Vec::new();
    for (path, status, patch) in diff {
        if status == "removed" || !code_file(path) || is_test(path) {
            continue;
        }
        let n = lines_of(patch, '+')
            .into_iter()
            .chain(lines_of(patch, '-'))
            .filter(|l| !entry_line(l))
            .count();
        if n > 0 {
            lines += n;
            files.push((path, n));
        }
    }
    if lines <= WHOLE_PATH_LINES {
        return Vec::new();
    }
    files.sort_by_key(|f| std::cmp::Reverse(f.1));
    vec![Widening {
        kind: Kind::WholePath,
        path: files[0].0.to_string(),
        what: format!(
            "{lines} changed code lines across {} file(s), most in `{}`, for a ticket that names {named} record(s)",
            files.len(),
            files[0].0
        ),
    }]
}

// ── The check ──────────────────────────────────────────────────────────────

/// Everything a diff adds past its ticket. `base` holds the base text of
/// changed files where read; `ticket` is the ticket's own words (title,
/// body, people's answers); `has_probe` says a probe record is in the tree.
pub fn check(
    diff: &Diff,
    base: &[(String, String)],
    ticket: &str,
    has_probe: bool,
) -> Vec<Widening> {
    let mut out = parallel_structures(diff, base);
    out.extend(twin_helpers(diff));
    if !ticket_asks(ticket, REPLACE_ASKS) {
        out.extend(replacing(diff, base));
    }
    if !ticket_asks(ticket, LOG_ASKS) {
        out.extend(log_levels(diff));
    }
    if !ticket_asks(ticket, REPORT_ASKS) {
        out.extend(reporting(diff));
    }
    out.extend(test_size(diff));
    out.extend(repeated_cases(diff));
    out.extend(invented_payloads(diff, has_probe));
    out.extend(whole_path(diff, ticket));
    out
}

/// What still stands after the coder's reasons: an excusable item with a
/// reason for its path is kept as said, the rest go back.
pub fn standing<'a>(found: &'a [Widening], notes: &str) -> Vec<&'a Widening> {
    let why = reasons(notes);
    found
        .iter()
        .filter(|w| !(w.excusable() && why.iter().any(|(p, _)| p.trim() == w.path.trim())))
        .collect()
}

// ── Test assertions changed to match another company's page ────────────────

/// An assertion a test change flipped to what an outside page does, while
/// an acceptance criterion of the ticket says otherwise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VendorFlip {
    pub path: String,
    pub removed: String,
    pub added: String,
    pub criterion: String,
}

impl VendorFlip {
    /// The review finding's text.
    pub fn body(&self) -> String {
        format!(
            "`{}` changes `{}` to `{}`, matching what the outside page does, while the ticket's acceptance criterion says \"{}\". Change the product side first (the layout around the frame, the page's own code, the vendor's documented embed options) so the criterion holds, and keep the assertion. Change the test only when the product can't meet the criterion, with the measured reason in the plan and the pull request.",
            self.path,
            common::truncate_str(self.removed.trim(), 120),
            common::truncate_str(self.added.trim(), 120),
            self.criterion
        )
    }
}

/// The subject of an `expect(...)` and the rest of the assertion.
fn assertion(line: &str) -> Option<(String, String)> {
    let at = line.find("expect(")?;
    let rest = &line[at + 7..];
    let mut depth = 1;
    for (i, c) in rest.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some((
                        rest[..i].trim().to_string(),
                        rest[i + 1..].trim().to_string(),
                    ));
                }
            }
            _ => {}
        }
    }
    None
}

/// Assertions a patch changed: a removed and an added `expect` on the same
/// subject with another matcher or value.
pub fn assertion_flips(patch: &str) -> Vec<(String, String)> {
    let removed: Vec<&str> = lines_of(patch, '-');
    let mut out = Vec::new();
    for a in lines_of(patch, '+') {
        let Some((sa, ra)) = assertion(a) else {
            continue;
        };
        if let Some(r) = removed
            .iter()
            .find(|r| assertion(r).is_some_and(|(sr, rr)| sr == sa && rr != ra))
        {
            out.push((r.to_string(), a.to_string()));
        }
    }
    out
}

const CODE_WORDS: &[&str] = &[
    "expect",
    "await",
    "const",
    "locator",
    "frame",
    "frames",
    "tobe",
    "true",
    "false",
    "toequal",
    "page",
    "getbytestid",
    "evaluate",
    "document",
    "window",
    "toBeVisible",
    "tohave",
];

/// The words of `text` worth matching between a change and a criterion:
/// five-letter stems, code words left out.
pub(crate) fn stems(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_ascii_alphanumeric())
        .flat_map(name_words)
        .filter(|w| w.len() >= 5 && !CODE_WORDS.iter().any(|c| c.eq_ignore_ascii_case(w)))
        .map(|w| w.chars().take(5).collect())
        .collect()
}

/// The vendor flips in a changed test file: `outside` says the file drives
/// another company's page; each flipped assertion is matched to the
/// acceptance criterion it shares words with.
pub fn vendor_flips(
    path: &str,
    patch: &str,
    outside: bool,
    criteria: &[String],
) -> Vec<VendorFlip> {
    if !outside || criteria.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for (removed, added) in assertion_flips(patch) {
        let words = stems(&format!("{removed} {added}"));
        let best = criteria
            .iter()
            .map(|c| {
                let cw = stems(c);
                (words.iter().filter(|w| cw.contains(w)).count(), c)
            })
            .filter(|(n, _)| *n > 0)
            .max_by_key(|(n, _)| *n);
        if let Some((_, c)) = best {
            out.push(VendorFlip {
                path: path.to_string(),
                removed,
                added,
                criterion: c.clone(),
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(path: &str, status: &str, patch: &str) -> (String, String, String) {
        (path.into(), status.into(), patch.into())
    }

    #[test]
    fn definitions_by_language() {
        let py =
            "BOOK_EXTRA_SHELF_OVERRIDES = {\ndef get_book_extra_shelf_names(name):\n    X = {}";
        let got = defs(py, "catalog/shelves.py");
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].kind, DefKind::Table);
        assert_eq!(got[1].kind, DefKind::Function);
        let ts = "export const GENRE_MAP: Record<string, string> = {\nexport function genreFor(x) {\nconst handler = async (e) => {\nexport const firstBy = <T extends { value: string }>(";
        let got = defs(ts, "src/a.ts");
        assert_eq!(
            got.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(),
            vec!["GENRE_MAP", "genreFor", "handler", "firstBy"]
        );
        assert_eq!(got[3].kind, DefKind::Function);
        let rs = "pub const RULES: &[&str] = &[\npub(crate) fn rules_for() {}";
        assert_eq!(defs(rs, "a.rs").len(), 2);
    }

    #[test]
    fn a_second_map_next_to_the_first_is_a_parallel_structure() {
        let base = vec![(
            "catalog/shelves.py".to_string(),
            "BOOK_EXTRA_SHELF_OVERRIDES = {\n    \"a\": [\"Fiction\"],\n}\n\ndef get_book_extra_shelf_names(name):\n    return BOOK_EXTRA_SHELF_OVERRIDES.get(name, [])\n".to_string(),
        )];
        let patch = "@@ -1,3 +1,9 @@\n BOOK_EXTRA_SHELF_OVERRIDES = {\n+BOOK_POETRY_OVERRIDES = {\n+    \"b\": [\"Poetry\"],\n+}\n+def get_book_poetry_names(name):\n+    return BOOK_POETRY_OVERRIDES.get(name, [])\n";
        let w = parallel_structures(&[d("catalog/shelves.py", "modified", patch)], &base);
        assert_eq!(w.len(), 2, "{w:?}");
        assert!(w[0].what.contains("BOOK_POETRY_OVERRIDES"));
        assert!(w[0].what.contains("BOOK_EXTRA_SHELF_OVERRIDES"));
        assert!(w[1].what.contains("get_book_extra_shelf_names"));
        // Four new entries in the existing map are no new structure.
        let small = "@@ -1,3 +1,7 @@\n BOOK_EXTRA_SHELF_OVERRIDES = {\n+    \"c\": [\"Poetry\", \"Essays\"],\n";
        assert!(
            parallel_structures(&[d("catalog/shelves.py", "modified", small)], &base).is_empty()
        );
        // A rename is not a parallel.
        let rename = "-BOOK_EXTRA_SHELF_OVERRIDES = {\n+BOOK_SHELF_OVERRIDES = {\n";
        assert!(
            parallel_structures(&[d("catalog/shelves.py", "modified", rename)], &base).is_empty()
        );
    }

    #[test]
    fn insert_only_made_replacing_blocks_unless_asked() {
        let patch = "-    ON CONFLICT (book_id, shelf_id) DO NOTHING\n+    ON CONFLICT (book_id, shelf_id) DO UPDATE SET shelf_id = EXCLUDED.shelf_id\n+DELETE FROM book_shelves WHERE book_id = %s AND shelf_id <> ALL(%s)\n";
        let base = vec![(
            "catalog/sync.py".to_string(),
            "INSERT INTO book_shelves VALUES (%s, %s) ON CONFLICT (book_id, shelf_id) DO NOTHING"
                .to_string(),
        )];
        let diff = [d("catalog/sync.py", "modified", patch)];
        let w = check(
            &diff,
            &base,
            "Shelve these three books under Poetry as well",
            false,
        );
        let r: Vec<&Widening> = w.iter().filter(|w| w.kind == Kind::Replacing).collect();
        assert_eq!(r.len(), 1);
        assert!(r[0].what.contains("DO UPDATE") && r[0].what.contains("DELETE FROM"));
        assert!(!r[0].excusable());
        assert!(standing(&w, "Wider than the ticket: catalog/sync.py: cleaner").len() == w.len());
        // A ticket that asks to remove stale links may.
        assert!(
            check(&diff, &base, "Remove links that no longer apply", false)
                .iter()
                .all(|w| w.kind != Kind::Replacing)
        );
        // An additive insert is fine.
        let add = "+    INSERT INTO book_shelves VALUES (%s, %s) ON CONFLICT DO NOTHING\n";
        assert!(replacing(&[d("catalog/sync.py", "modified", add)], &base).is_empty());
    }

    #[test]
    fn log_levels_and_new_reporting() {
        let patch = "-logger.setLevel(logging.INFO)\n+logger.setLevel(logging.DEBUG)\n+    skipped += 1\n+    linked += 1\n+    log.warning(\"skipped %s\", ids)\n";
        let diff = [d("catalog/common/log.py", "modified", patch)];
        let w = check(&diff, &[], "Shelve three books under Poetry", false);
        assert!(w.iter().any(|w| w.kind == Kind::LogLevel), "{w:?}");
        assert!(w.iter().any(|w| w.kind == Kind::Reporting), "{w:?}");
        // A reason keeps an excusable item.
        let kept = standing(
            &w,
            "Wider than the ticket: catalog/common/log.py: the ticket's comment asks for the count",
        );
        assert!(kept.is_empty());
        // A ticket that asks for logging gets it.
        assert!(check(&diff, &[], "Log how many books were skipped", false).is_empty());
        // One new log line in a change is ordinary.
        let one = [d("a.py", "modified", "+    log.info(\"done\")\n")];
        assert!(reporting(&one).is_empty());
    }

    #[test]
    fn tests_in_proportion_and_payloads_observed() {
        let code: String = (0..20).map(|i| format!("+    x{i} = 1\n")).collect();
        let test: String = (0..430).map(|i| format!("+    assert y{i}\n")).collect();
        let diff = [
            d("catalog/sync.py", "modified", &code),
            d("tests/test_sync.py", "added", &test),
        ];
        let w = test_size(&diff);
        assert_eq!(w.len(), 1);
        assert!(w[0].what.contains("430 added lines against 20"));
        let small: String = (0..30).map(|i| format!("+    assert y{i}\n")).collect();
        assert!(test_size(&[
            d("catalog/sync.py", "modified", &code),
            d("tests/test_sync.py", "added", &small)
        ])
        .is_empty());

        let payload: String = std::iter::once("+class FakeSupplierClient:\n".to_string())
            .chain((0..14).map(|i| format!("+    \"field_{i}\": \"v\",\n")))
            .collect();
        let diff = [d("tests/test_sync.py", "added", &payload)];
        assert_eq!(invented_payloads(&diff, false).len(), 1);
        assert!(invented_payloads(&diff, true).is_empty());
    }

    #[test]
    fn a_test_flipped_to_the_vendor_while_a_criterion_says_otherwise() {
        let patch = "-  expect(await widgetOverflows(page)).toBe(false);\n+  expect(await widgetOverflows(page)).toBe(true);\n";
        let criteria = vec![
            "The reviews widget loads on the book page".to_string(),
            "The reviews widget never overflows its box".to_string(),
        ];
        let f = vendor_flips("e2e/reviews-widget.spec.ts", patch, true, &criteria);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].criterion, "The reviews widget never overflows its box");
        assert!(f[0].body().contains("Change the product side first"));
        // Our own page, or no criterion, is a test's own business.
        assert!(vendor_flips("e2e/reviews-widget.spec.ts", patch, false, &criteria).is_empty());
        assert!(vendor_flips("e2e/reviews-widget.spec.ts", patch, true, &[]).is_empty());
    }

    #[test]
    fn what_a_helper_does_to_existing_rows() {
        let text = "def upsert_series_links(cur, series_id, book_ids):\n    cur.execute(\"DELETE FROM series_book WHERE series_id = %s AND NOT (book_id = ANY(%s))\", (series_id, book_ids))\n    for b in book_ids:\n        cur.execute(\"INSERT INTO series_book VALUES (%s, %s) ON CONFLICT DO NOTHING\", (series_id, b))\n\n\ndef upsert_series_book_link(cur, series_id, book_id):\n    cur.execute(\"INSERT INTO series_book VALUES (%s, %s) ON CONFLICT DO NOTHING\", (series_id, book_id))\n\n\ndef series_names(name):\n    return OVERRIDES.get(name, [])\n";
        let replacing = body_of(text, "a.py", "upsert_series_links").unwrap();
        assert!(!replacing.contains("def upsert_series_book_link"));
        assert_eq!(
            write_semantics(&replacing),
            Writes::Replacing(vec!["`DELETE FROM`".to_string()])
        );
        let insert = body_of(text, "a.py", "upsert_series_book_link").unwrap();
        assert_eq!(write_semantics(&insert), Writes::InsertOnly);
        let read = body_of(text, "a.py", "series_names").unwrap();
        assert_eq!(write_semantics(&read), Writes::None);
        assert!(inserts_only(&[&insert]));
        assert!(!inserts_only(&[&insert, &replacing]));
        // An upsert that overwrites, and a relation replaced with `.set(`.
        assert!(matches!(
            write_semantics("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET v = 1"),
            Writes::Replacing(_)
        ));
        assert!(matches!(
            write_semantics("series.books.set(ids)\nseries.save()"),
            Writes::Replacing(_)
        ));
        assert_eq!(write_semantics("cache.set(k, v)"), Writes::None);
        // A TypeScript helper body ends at its closing brace.
        let ts = "export function linkAll(db, ids) {\n  return db.query('DELETE FROM l WHERE id = $1', ids);\n}\nexport const other = 1;\n";
        assert!(matches!(
            write_semantics(&body_of(ts, "a.ts", "linkAll").unwrap()),
            Writes::Replacing(_)
        ));
    }

    #[test]
    fn twin_helpers_added_together_are_found() {
        // Two new helpers whose names parallel each other.
        let patch = "@@ -1,3 +1,20 @@\n export const keyOf = (s: Item) => s.label.toLowerCase();\n+export const dedupeItemsByKey = (items: Item[]): Item[] => {\n+  const seen = new Set<string>();\n+  return items.filter((item) => {\n+    const key = keyOf(item);\n+    if (seen.has(key)) return false;\n+    seen.add(key);\n+    return true;\n+  });\n+};\n+export const dedupeItemOptionsByKey = <T extends { value: string }>(options: T[]): T[] => {\n+  const seen = new Set<string>();\n+  return options.filter((option) => {\n+    if (seen.has(option.value)) return false;\n+    seen.add(option.value);\n+    return true;\n+  });\n+};\n";
        let w = twin_helpers(&[d("src/utils/maps.ts", "modified", patch)]);
        assert_eq!(w.len(), 1, "{w:?}");
        assert_eq!(w[0].kind, Kind::Twin);
        assert!(w[0]
            .what
            .contains("`dedupeItemOptionsByKey` next to `dedupeItemsByKey`"));
        assert!(w[0].instruction().contains("Keep one helper"));
        // Different names, the same body shape: still twins.
        let a = "export const uniqueRows = (rows: Row[]): Row[] => {\n  const seen = new Set<string>();\n  return rows.filter((r) => {\n    if (seen.has(r.id)) return false;\n    seen.add(r.id);\n    return true;\n  });\n};";
        let b = "export const firstPerCode = (codes: Code[]): Code[] => {\n  const seen = new Set<string>();\n  return codes.filter((c) => {\n    if (seen.has(c.code)) return false;\n    seen.add(c.code);\n    return true;\n  });\n};";
        let def = |n: &str| Def {
            name: n.into(),
            kind: DefKind::Function,
        };
        assert!(shape_similarity(a, b) >= 0.5, "{}", shape_similarity(a, b));
        assert!(twins(&def("uniqueRows"), a, &def("firstPerCode"), b));
        // Two unrelated helpers are not.
        let c = "export const priceLabel = (cents: number): string => {\n  const dollars = Math.floor(cents / 100);\n  return `$${dollars}`;\n};";
        assert!(!twins(&def("uniqueRows"), a, &def("priceLabel"), c));
        // Names alike, other inputs and other work: not twins.
        let rows = "export const rowsOfTheShelf = (shelf: Shelf): Row[] => {\n  const out: Row[] = [];\n  for (const b of shelf.books) out.push({ id: b.id });\n  return out;\n};";
        let label = "export const rowsOfTheShelfLabel = (count: number, name: string): string => {\n  const n = count === 1 ? 'book' : 'books';\n  return `${name}: ${count} ${n}`;\n};";
        assert!(!twins(
            &def("rowsOfTheShelf"),
            rows,
            &def("rowsOfTheShelfLabel"),
            label
        ));
        // A helper and the one it calls: never twins, however alike.
        let inner = "export const firstPerCode = (codes: Code[]): Code[] => {\n  const seen = new Set<string>();\n  return codes.filter((c) => {\n    if (seen.has(c.code)) return false;\n    seen.add(c.code);\n    return true;\n  });\n};";
        let outer = "export const firstPerCodeSorted = (codes: Code[]): Code[] => {\n  const seen = new Set<string>();\n  return firstPerCode(codes).filter((c) => {\n    if (seen.has(c.code)) return false;\n    seen.add(c.code);\n    return true;\n  });\n};";
        assert!(shape_similarity(inner, outer) >= 0.7);
        assert!(!twins(
            &def("firstPerCode"),
            inner,
            &def("firstPerCodeSorted"),
            outer
        ));
        // A helper added next to an existing one is the parallel check's,
        // not reported twice.
        let one = "@@ -1,2 +1,4 @@\n export const slugToId = (all: Item[], slug: string) => {\n+export const slugToIds = (all: Item[], slug: string): string[] =>\n+  all.filter((s) => s.slug === slug).map((s) => s.id);\n";
        let diff = [d("src/utils/maps.ts", "modified", one)];
        assert!(twin_helpers(&diff).is_empty());
        assert_eq!(parallel_structures(&diff, &[]).len(), 1);
    }

    #[test]
    fn an_edit_that_adds_a_parallel_helper() {
        let old = "GENRE_OVERRIDES = {\n}\ndef genre_overrides_for(n):\n    pass\n";
        let new = format!("{old}KIDS_GENRE_OVERRIDES = {{\n}}\n");
        let p = parallel_in_edit("a.py", old, &new);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].1.name, "GENRE_OVERRIDES");
        assert!(parallel_in_edit("a.py", old, old).is_empty());
    }

    #[test]
    fn all_or_every_before_a_noun_asks_for_the_whole_kind() {
        // "All" before a plural, or "every" before a noun, asks for the kind.
        for t in [
            "Fix all invoices",
            "Update every author page",
            "Backfill all records",
            "every record",
        ] {
            assert!(names_every_of_a_kind(t), "{t}");
        }
        // Any kind does, whatever it is called.
        for t in [
            "Show the format filter on all shelves",
            "Every book needs a price",
            "Recompute ALL invoices",
            "Hide every title without a cover",
        ] {
            assert!(names_every_of_a_kind(t), "{t}");
        }
        // A few named records, or "all"/"every" before no noun, never do.
        for t in [
            "Fix ABC-12 and ABC-14",
            "Make sure all of it works",
            "all is well",
            "Retry every time it fails",
            "every other row",
            "Hide all access to the admin page",
        ] {
            assert!(!names_every_of_a_kind(t), "{t}");
        }
    }
}
