//! A review sized to fit its time, read in parts across as many worker
//! invocations as it needs, with one verdict at the end.
//!
//! One review job runs inside one worker invocation, which has a fixed
//! budget ([`BUDGET_SECS`]). A review used to read the whole pull request in
//! one pass. On a large change the pass ran past the budget; the job counted
//! that as a service error, was retried into the same wall, and ended with
//! no verdict and a note that asked a person to start it again.
//!
//! Now the work is sized before the reading starts ([`plan`]): every changed
//! file is classed by what it is ([`kind_of`]), costed ([`estimate_secs`]),
//! and packed into parts that each fit [`PART_SECS`]. Code gets the full
//! pass; test data, fixtures, docs and generated files get a lighter one
//! ([`Depth::Light`]). A pull request that fits one part is reviewed exactly
//! as before, in one pass over the whole diff.
//!
//! Parts are read in order. What each finished part answered is kept in an
//! [`AnswerStore`], keyed by the head commit and the part's files; the
//! [`Checkpoint`] the review job carries holds only those keys and counts, so
//! the queue message stays small however many parts there are
//! ([`MAX_MESSAGE_BYTES`]). When the time left in the
//! invocation is too short for the next part ([`next_step`]), or a part runs
//! out of time while it reads ([`Checkpoint::stalled`]), the job sends itself
//! on with the checkpoint and the next invocation goes on at the first part
//! not done, on the same head commit. When every part is done their answers
//! are merged into one review, and the review gets one verdict.
//!
//! Time is never a failure: only a real error is, and the job retries that
//! with backoff, resuming from its checkpoint, before it says once, as its
//! own problem, that the review didn't finish.
//!
//! Every review reads the whole pull request; what keeps a re-review's cost
//! down is reuse, never a narrower scope. A part's answers are also kept by
//! what it read ([`Part::content_key`]: each file's blob sha and patch, the
//! part's depth, and the reviewer build and pull request text the caller
//! adds to the key). A later review of the same pull request whose part reads
//! byte for byte the same files takes those answers instead of reading them
//! again ([`Checkpoint::reuse_unchanged`]), without the earlier findings'
//! status: at least one part is always read fresh, and it checks every
//! earlier finding at the new head. A reading with a finding whose truth
//! rests outside the part's own files ([`rests_outside`]: a tests finding,
//! or one on or citing another file) is never taken: that part is read
//! again, with the pull request's changed tests in front of it
//! ([`tests_outside`]).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// How long one review job may run: below the worker's 15 minute Lambda
/// timeout, so a job past it ends on its own terms and is never killed.
pub const BUDGET_SECS: u64 = 13 * 60;

/// Time kept for what follows the reading in the same invocation: the
/// critic, the checks on the findings, and posting the review.
pub const AFTER_READING_SECS: u64 = 210;

/// The estimated time one part may take: two parts, or one and everything
/// after the reading, fit one invocation.
pub const PART_SECS: u64 = 300;

/// A part isn't started with less time than this left in its invocation.
pub const MIN_START_SECS: u64 = 90;

/// Invocations in a row that finish no part before one try of a review
/// counts as a failure (each is a fresh [`BUDGET_SECS`]). A step that
/// finished a part is progress and never counts: a review of many parts
/// goes on for as many steps as its parts take ([`Checkpoint::step_on`]).
pub const MAX_STEPS: u32 = 8;

/// Tool steps the lighter pass has (the full pass has the reviewer's own).
pub const LIGHT_TURNS: usize = 8;

/// Times one file alone may run out of time before the review counts it as
/// a failure: once with the full pass, then twice with the lighter one.
pub const MAX_STALLS: u32 = 3;

/// The queue's limit on one message body. A review job carrying its
/// checkpoint stays well under it: the checkpoint holds file paths, keys and
/// counts, never the answers themselves.
pub const MAX_MESSAGE_BYTES: usize = 256 * 1024;

/// What a changed file is, for how closely it is read.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Code: anything not named below. Gets the full pass.
    Logic,
    /// A test's own code.
    Test,
    /// Test data: fixtures, golden files, recorded responses.
    Fixture,
    /// Prose: docs, changelogs, readmes.
    Docs,
    /// What a tool writes: lockfiles, snapshots, generated code.
    Generated,
}

impl Kind {
    /// Read with the lighter pass.
    pub fn light(self) -> bool {
        self != Kind::Logic
    }

    pub fn label(self) -> &'static str {
        match self {
            Kind::Logic => "code",
            Kind::Test => "tests",
            Kind::Fixture => "test data",
            Kind::Docs => "docs",
            Kind::Generated => "generated files",
        }
    }
}

const FIXTURE_DIRS: &[&str] = &[
    "fixtures",
    "fixture",
    "__fixtures__",
    "testdata",
    "test_data",
    "test-data",
    "golden",
    "goldens",
    "__mocks__",
    "mocks",
    "cassettes",
    "recordings",
    "snapshots",
];

const TEST_DIRS: &[&str] = &["test", "tests", "__tests__", "spec", "specs", "e2e"];

const DATA_EXTS: &[&str] = &[
    "json", "yaml", "yml", "csv", "tsv", "xml", "txt", "html", "sql", "ndjson", "jsonl", "snap",
    "golden", "har",
];

/// What the file at `path` is.
pub fn kind_of(path: &str) -> Kind {
    let p = path.to_ascii_lowercase();
    let name = p.rsplit('/').next().unwrap_or(&p);
    let dirs: Vec<&str> = p.split('/').rev().skip(1).collect();
    let ext = name.rsplit_once('.').map(|(_, e)| e).unwrap_or("");
    if crate::pr_facts::is_generated(&p) || name.ends_with(".map") || p.contains("__generated__") {
        return Kind::Generated;
    }
    if dirs.iter().any(|d| FIXTURE_DIRS.contains(d)) {
        return Kind::Fixture;
    }
    let in_tests = dirs.iter().any(|d| TEST_DIRS.contains(d));
    if in_tests && DATA_EXTS.contains(&ext) {
        return Kind::Fixture;
    }
    let test_name = name.contains(".test.")
        || name.contains(".spec.")
        || name.contains("_test.")
        || name.starts_with("test_")
        || ["Test.java", "Tests.java", "Test.kt", "Tests.cs"]
            .iter()
            .any(|t| path.ends_with(t))
        || name.ends_with("_spec.rb");
    if in_tests || test_name {
        return Kind::Test;
    }
    if crate::dep_fix::is_doc_path(&p) || name == "readme" || name.starts_with("readme.") {
        return Kind::Docs;
    }
    Kind::Logic
}

/// One changed file, as the compare lists it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Changed {
    pub path: String,
    pub additions: u64,
    pub deletions: u64,
}

impl Changed {
    /// The changed files of a GitHub compare, in its order.
    pub fn from_compare(compare: &Value) -> Vec<Changed> {
        compare["files"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[])
            .iter()
            .filter_map(|f| {
                Some(Changed {
                    path: f["filename"].as_str()?.to_string(),
                    additions: f["additions"].as_u64().unwrap_or(0),
                    deletions: f["deletions"].as_u64().unwrap_or(0),
                })
            })
            .collect()
    }

    fn lines(&self) -> u64 {
        self.additions + self.deletions
    }
}

/// How closely a part is read.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum Depth {
    /// The reviewer's whole pass: every tool step it has.
    #[default]
    Full,
    /// [`LIGHT_TURNS`] tool steps, told what the files are and what to
    /// look for in them.
    Light,
}

/// The estimated seconds a pass of `depth` over `files` takes: a base for
/// the model call, plus each file it opens and each changed line it reads.
pub fn estimate_secs(files: &[&Changed], depth: Depth) -> u64 {
    let n = files.len() as u64;
    let lines: u64 = files.iter().map(|f| f.lines()).sum();
    match depth {
        Depth::Full => 45 + 12 * n + lines * 6 / 10,
        Depth::Light => 20 + 2 * n + lines / 20,
    }
}

/// One part of a review: its files, how closely they are read, and, once
/// it is done, what the model answered for it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Part {
    pub files: Vec<String>,
    #[serde(default)]
    pub depth: Depth,
    #[serde(default)]
    pub est_secs: u64,
    /// Times this part ran out of time while it read.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub stalls: u32,
    /// The model's answers for this part, in order (a pass that ran out of
    /// tool steps goes on in a second one); set once it is done. Held in
    /// memory only: they never travel in the queue message.
    #[serde(skip)]
    pub answers: Option<Vec<Value>>,
    /// Where the answers are kept once the part is done ([`AnswerStore`]):
    /// what the queue message carries in their place.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<Kept>,
    /// The key of what this part reads ([`Part::content_key`]), when every
    /// file has a blob sha: its answers are kept under it too, for a later
    /// review of the same files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// Its answers came from an earlier review of the same files
    /// ([`Checkpoint::reuse_unchanged`]), not from a reading at this head.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reused: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// What each changed file of a compare is at its head: its blob sha and a
/// hash of its patch (a file the same at the head but against another base
/// reads differently), by path. A file without a blob sha is left out, and
/// a part holding one is never reused.
pub fn file_contents(compare: &Value) -> std::collections::HashMap<String, String> {
    use sha2::{Digest, Sha256};
    compare["files"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .filter_map(|f| {
            let path = f["filename"].as_str()?;
            let blob = f["sha"].as_str().filter(|b| !b.is_empty())?;
            let patch = Sha256::digest(f["patch"].as_str().unwrap_or("").as_bytes());
            Some((
                path.to_string(),
                format!("{blob}:{}", &hex::encode(patch)[..16]),
            ))
        })
        .collect()
}

/// Extensions a bare file name in backticks is read as a file by. Outside
/// backticks a name is a file only with a directory or a line number.
const FILE_EXTS: &[&str] = &[
    "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "py", "go", "java", "kt", "kts", "rb", "cs",
    "swift", "php", "c", "h", "cc", "cpp", "hpp", "scala", "css", "scss", "less", "html", "vue",
    "svelte", "json", "yaml", "yml", "toml", "md", "mdx", "sql", "sh", "tf", "graphql", "proto",
    "xml", "gradle", "snap",
];

/// One place `text` cites: the path as written, and its lines when given
/// (`path:12` or `path:12-18`).
type Citation = (String, Option<(u64, u64)>);

/// The file a token names, with its lines: `None` when it isn't one.
fn citation(raw: &str, in_code: bool) -> Option<Citation> {
    if raw.contains("://") {
        return None;
    }
    let tok = raw.trim_end_matches(['.', ':', '!', '?']);
    let tok = tok.split('#').next().unwrap_or(tok);
    let (path, line) = tok.split_once(':').unwrap_or((tok, ""));
    let path = path.trim_start_matches("./");
    let name = path.rsplit('/').next().unwrap_or(path);
    let (stem, ext) = name.rsplit_once('.')?;
    let ext_ok = !ext.is_empty()
        && ext.len() <= 8
        && ext.starts_with(|c: char| c.is_ascii_alphabetic())
        && ext.chars().all(|c| c.is_ascii_alphanumeric());
    if stem.is_empty() || !ext_ok || path.starts_with('.') || path.contains("..") {
        return None;
    }
    let lines = {
        let (a, b) = line.split_once('-').unwrap_or((line, line));
        match (a.trim().parse::<u64>(), b.trim().parse::<u64>()) {
            (Ok(a), Ok(b)) if a > 0 => Some((a, b.max(a))),
            (Ok(a), Err(_)) if a > 0 => Some((a, a)),
            _ => None,
        }
    };
    let known = FILE_EXTS.contains(&ext.to_ascii_lowercase().as_str());
    (path.contains('/') || lines.is_some() || (in_code && known)).then(|| (path.to_string(), lines))
}

/// Words that make a clause something other than a claim that the cited
/// line holds the code it quotes: an absence ("never checks `x`"), a
/// proposal ("use `x`") or a comparison ("instead of `x`").
const NOT_A_PRESENCE_CLAIM: &[&str] = &[
    "never", "not", "no", "none", "nothing", "without", "lack", "lacks", "lacking", "missing",
    "misses", "absent", "nor", "neither", "cannot", "fails", "fail", "instead", "should", "must",
    "need", "needs", "add", "adds", "use", "replace", "rather", "unlike", "only", "except",
    "unless", "forgot", "forgets", "omits", "omit", "skips", "skip", "ignores",
];

/// The clause's words claim the cited line holds what it quotes: none of
/// them says absent, proposes, or compares.
fn claims_presence(prose: &str) -> bool {
    !prose
        .split(|c: char| !c.is_ascii_alphabetic() && c != '\'')
        .map(|w| w.to_ascii_lowercase())
        .any(|w| w.ends_with("n't") || NOT_A_PRESENCE_CLAIM.contains(&w.as_str()))
}

/// Every place `text` cites, in order, each with the code its clause says
/// is there: the spans in backticks that aren't themselves a file, in the
/// same clause (up to a full stop, a semicolon or a line break), when the
/// clause claims the line holds them ([`claims_presence`]); a clause saying
/// the code is absent, or proposing it, quotes nothing for this. In a clause
/// citing more than one place, a quote belongs to the citation before it
/// (the first one, for quotes ahead of every citation), never to the others.
fn citations_with_quotes(text: &str) -> Vec<(Citation, Vec<String>)> {
    let mut out: Vec<(Citation, Vec<String>)> = Vec::new();
    // Where the current clause's citations start in `out`, its quotes seen
    // before any citation, and its words.
    let mut clause_start = 0;
    let mut leading: Vec<String> = Vec::new();
    let mut prose = String::new();
    let end_clause = |out: &mut Vec<(Citation, Vec<String>)>, start: usize, prose: &str| {
        if !claims_presence(prose) {
            for (_, quotes) in out.iter_mut().skip(start) {
                quotes.clear();
            }
        }
    };
    for (n, span) in text.split('`').enumerate() {
        let in_code = n % 2 == 1;
        if !in_code {
            // Where the last clause break in the span ends: the words before
            // it close the current clause, the rest open the next.
            let cut = ['\n', '.', ';']
                .iter()
                .filter_map(|b| {
                    span.char_indices()
                        .filter(|(i, c)| {
                            c == b
                                && (*b == '\n'
                                    || span[i + 1..].is_empty()
                                    || span[i + 1..].starts_with(char::is_whitespace))
                        })
                        .map(|(i, _)| i + 1)
                        .next_back()
                })
                .max();
            match cut {
                Some(at) => {
                    prose.push_str(&span[..at]);
                    end_clause(&mut out, clause_start, &prose);
                    clause_start = out.len();
                    leading.clear();
                    prose = span[at..].to_string();
                }
                None => prose.push_str(span),
            }
        }
        let mut any = false;
        for raw in span.split(|c: char| c.is_whitespace() || "()[]{}<>,;\"'|".contains(c)) {
            if let Some(c) = citation(raw, in_code) {
                any = true;
                let first = out.len() == clause_start;
                out.push((c, Vec::new()));
                if first {
                    out.last_mut().unwrap().1.append(&mut leading);
                }
            }
        }
        let quote = span.trim().trim_end_matches("()");
        if in_code && !any && quote.chars().filter(|c| !c.is_whitespace()).count() >= 3 {
            match out.get_mut(clause_start..).and_then(|c| c.last_mut()) {
                Some((_, quotes)) => quotes.push(quote.to_string()),
                None => leading.push(quote.to_string()),
            }
        }
    }
    end_clause(&mut out, clause_start, &prose);
    out
}

/// The files `text` cites, without their lines: a `path:line`, a path with
/// a directory, or a file name in backticks. Links are not files.
pub fn cited_paths(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for ((path, _), _) in citations_with_quotes(text) {
        if !out.contains(&path) {
            out.push(path);
        }
    }
    out
}

/// Lines either side of a cited line its quoted code may sit on: a line a
/// model cites drifts by a few, never by a screen.
pub const CITED_LINE_SLACK: u64 = 8;

/// Lines of a file a quote may stand on and still say where it is: code
/// quoted from more of them (`null`, `count`) places nothing.
const QUOTE_MAX_LINES: usize = 5;

/// Why a finding's words don't hold at the head: a `path:line` it cites
/// where none of the code quoted beside it is, while that code is elsewhere
/// in the file (moved off the line, or left only on other elements). Only
/// the quotes in the citation's own clause are held against it, and only
/// ones the file holds on a few lines; `content` gives a cited path's file
/// at the head (`None` when it can't be read, which is never taken as
/// proof). Code the file doesn't hold anywhere (a fix it proposes, a name
/// from another file) proves nothing either way, so such a finding stands.
pub fn misquoted(text: &str, content: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    for ((path, lines), quotes) in citations_with_quotes(text) {
        let Some((from, to)) = lines else {
            continue;
        };
        if quotes.is_empty() {
            continue;
        }
        let Some(file) = content(&path) else {
            continue;
        };
        let all: Vec<&str> = file.lines().collect();
        // Each quote with the lines it starts on in the file.
        let placed: Vec<(&String, Vec<usize>)> = quotes
            .iter()
            .map(|q| {
                let first = q.lines().next().unwrap_or(q);
                let at: Vec<usize> = all
                    .iter()
                    .enumerate()
                    .filter(|(_, l)| l.contains(first))
                    .map(|(i, _)| i + 1)
                    .collect();
                (q, at)
            })
            .filter(|(q, at)| {
                !at.is_empty() && at.len() <= QUOTE_MAX_LINES && file.contains(q.as_str())
            })
            .collect();
        if placed.is_empty() {
            continue;
        }
        let lo = from.saturating_sub(CITED_LINE_SLACK).max(1) as usize;
        let hi = (to + CITED_LINE_SLACK) as usize;
        let near = placed
            .iter()
            .any(|(_, at)| at.iter().any(|n| (lo..=hi).contains(n)));
        if !near {
            let (q, at) = &placed[0];
            let line = if from == to {
                from.to_string()
            } else {
                format!("{from}-{to}")
            };
            let at: Vec<String> = at.iter().map(|n| n.to_string()).collect();
            return Some(format!(
                "`{path}:{line}` doesn't hold `{q}` at the head (it is at line {})",
                at.join(", ")
            ));
        }
    }
    None
}

/// The one of `files` that `cited` names: the same path, or the only one it
/// is the tail of (a file name alone, as findings often cite it).
pub fn resolve_cited<'a>(files: &'a [String], cited: &str) -> Option<&'a String> {
    let hits: Vec<&String> = files
        .iter()
        .filter(|f| {
            *f == cited || f.ends_with(&format!("/{cited}")) || cited.ends_with(&format!("/{f}"))
        })
        .collect();
    (hits.len() == 1).then(|| hits[0])
}

/// `cited` names one of `files`: the same path, or its tail (a file name
/// alone, as findings often cite it).
fn names_one_of(files: &[String], cited: &str) -> bool {
    files.iter().any(|f| {
        f == cited || f.ends_with(&format!("/{cited}")) || cited.ends_with(&format!("/{f}"))
    })
}

/// The pull request's changed files that `texts` (earlier findings still
/// open) cite, other than `own`: what a part checking those findings again
/// must see, since its own files may not hold them.
pub fn cited_changed(texts: &[&str], changed: &[String], own: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for t in texts {
        for c in cited_paths(t) {
            if let Some(p) = resolve_cited(changed, &c) {
                if !own.contains(p) && !out.contains(p) {
                    out.push(p.clone());
                }
            }
        }
    }
    out
}

/// Why an earlier reading of a part's `files` can't be taken at a new head
/// although those files are byte for byte the same: one of its findings
/// rests on something outside them. A tests finding ("no test asserts
/// this") is a claim about the pull request's tests and the repository's;
/// a finding anchored on another file, or citing one in its words, is about
/// code the part's key doesn't cover, and a line it cites may be gone.
/// Such a reading is read again, so the finding is checked at the head.
/// `None` when every finding rests on the part's own files.
pub fn rests_outside(files: &[String], answers: &[Value]) -> Option<String> {
    let s = |v: &Value| v.as_str().unwrap_or("").trim().to_ascii_lowercase();
    for a in answers {
        for f in a["findings"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
            let title = f["title"].as_str().unwrap_or("");
            if s(&f["category"]) == "tests" || s(&f["basis"]) == "tests" {
                return Some(format!("a tests finding, \"{title}\""));
            }
            let file = f["file"].as_str().unwrap_or("").trim();
            if file.is_empty() || !names_one_of(files, file) {
                return Some(format!("\"{title}\" is on `{file}`, outside the part"));
            }
            let words = ["title", "body", "suggestion", "source"]
                .iter()
                .filter_map(|k| f[*k].as_str())
                .collect::<Vec<_>>()
                .join("\n");
            if let Some(other) = cited_paths(&words)
                .into_iter()
                .find(|c| !names_one_of(files, c))
            {
                return Some(format!("\"{title}\" cites `{other}`, outside the part"));
            }
        }
    }
    None
}

/// The pull request's changed test files part `index` doesn't hold, when it
/// holds code: what a tests finding there, new or earlier, is checked
/// against. Empty for a review in one part (it reads every file).
pub fn tests_outside(ck: &Checkpoint, index: usize) -> Vec<String> {
    let Some(part) = ck.parts.get(index) else {
        return Vec::new();
    };
    if ck.whole() || !part.files.iter().any(|f| kind_of(f) == Kind::Logic) {
        return Vec::new();
    }
    ck.parts
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != index)
        .flat_map(|(_, p)| p.files.iter())
        .filter(|f| kind_of(f) == Kind::Test)
        .cloned()
        .collect()
}

/// A finished part's answers in the [`AnswerStore`]: the key and how many
/// answers it holds.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Kept {
    pub key: String,
    pub answers: usize,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl Part {
    fn of(files: &[&Changed], depth: Depth) -> Part {
        Part {
            files: files.iter().map(|f| f.path.clone()).collect(),
            depth,
            est_secs: estimate_secs(files, depth),
            stalls: 0,
            answers: None,
            kept: None,
            content: None,
            reused: false,
        }
    }

    /// The key of what this part reads, whatever the head: its depth, each
    /// file's path and content ([`file_contents`]) and `basis` (the reviewer
    /// build and the pull request's own text). `None` when a file's content
    /// isn't known.
    pub fn content_key(
        &self,
        contents: &std::collections::HashMap<String, String>,
        basis: &str,
    ) -> Option<String> {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(basis.as_bytes());
        h.update(format!("\n{:?}\n", self.depth));
        for f in &self.files {
            h.update(f.as_bytes());
            h.update(b"=");
            h.update(contents.get(f)?.as_bytes());
            h.update(b"\n");
        }
        Some(format!("content#{}", &hex::encode(h.finalize())[..32]))
    }

    /// Read: its answers are here, or kept in the store.
    pub fn done(&self) -> bool {
        self.answers.is_some() || self.kept.is_some()
    }

    /// The key this part's answers are kept under on `head`: the commit and
    /// what the part reads, so a part planned differently never takes
    /// another's answers.
    pub fn store_key(&self, head: &str) -> String {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(format!("{:?}\n", self.depth));
        for f in &self.files {
            h.update(f.as_bytes());
            h.update(b"\n");
        }
        format!("{head}#{}", &hex::encode(h.finalize())[..16])
    }
}

/// Where finished parts' answers are kept between invocations, so the queue
/// message carries only their keys ([`Kept`]). Kept answers outlive the
/// review job by a while and then expire.
#[async_trait::async_trait]
pub trait AnswerStore: Send + Sync {
    async fn put(&self, key: &str, answers: &[Value]) -> Result<(), String>;
    /// `None` when nothing is kept under `key` (never written, or expired).
    async fn get(&self, key: &str) -> Result<Option<Vec<Value>>, String>;
}

/// An [`AnswerStore`] in memory: for tests.
#[derive(Default)]
pub struct MemoryAnswers(std::sync::Mutex<std::collections::HashMap<String, Vec<Value>>>);

impl MemoryAnswers {
    pub fn len(&self) -> usize {
        self.0.lock().map(|m| m.len()).unwrap_or(0)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Forget everything, as an expired store would.
    pub fn clear(&self) {
        if let Ok(mut m) = self.0.lock() {
            m.clear();
        }
    }
}

#[async_trait::async_trait]
impl AnswerStore for MemoryAnswers {
    async fn put(&self, key: &str, answers: &[Value]) -> Result<(), String> {
        self.0
            .lock()
            .map_err(|e| e.to_string())?
            .insert(key.to_string(), answers.to_vec());
        Ok(())
    }
    async fn get(&self, key: &str) -> Result<Option<Vec<Value>>, String> {
        Ok(self.0.lock().map_err(|e| e.to_string())?.get(key).cloned())
    }
}

/// Files packed in order into parts of `depth` that each fit [`PART_SECS`];
/// a file too big for any part is a part of its own.
fn pack(files: &[&Changed], depth: Depth) -> Vec<Part> {
    let mut parts = Vec::new();
    let mut cur: Vec<&Changed> = Vec::new();
    for f in files {
        let mut with = cur.clone();
        with.push(f);
        if !cur.is_empty() && estimate_secs(&with, depth) > PART_SECS {
            parts.push(Part::of(&cur, depth));
            cur = vec![f];
        } else {
            cur = with;
        }
    }
    if !cur.is_empty() {
        parts.push(Part::of(&cur, depth));
    }
    parts
}

/// The parts a review of `files` is read in. One part over everything at
/// the full depth when the whole change fits [`PART_SECS`] (the review as it
/// always was); otherwise the code in full parts first, then the rest in
/// light ones. Files stay in path order, so a directory reads together.
pub fn plan(files: &[Changed]) -> Vec<Part> {
    let all: Vec<&Changed> = files.iter().collect();
    if estimate_secs(&all, Depth::Full) <= PART_SECS {
        return vec![Part::of(&all, Depth::Full)];
    }
    let mut sorted = all.clone();
    sorted.sort_by(|a, b| a.path.cmp(&b.path));
    let (code, bulk): (Vec<&Changed>, Vec<&Changed>) =
        sorted.into_iter().partition(|f| !kind_of(&f.path).light());
    let mut parts = pack(&code, Depth::Full);
    parts.extend(pack(&bulk, Depth::Light));
    parts
}

/// Where a review read in parts is: carried by the review job from one
/// invocation to the next.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Checkpoint {
    /// The commit every part reads; a checkpoint for another commit is not
    /// used.
    pub head_sha: String,
    pub parts: Vec<Part>,
    /// Invocations this try of the review has run in, this one included.
    #[serde(default)]
    pub steps: u32,
    /// Parts done when the last step ended, so the next step knows whether
    /// it finished any.
    #[serde(default)]
    pub done_before: u32,
    /// Steps in a row that finished no part.
    #[serde(default)]
    pub idle_steps: u32,
}

/// What a review job does next with its parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Read part `index`, within `secs` seconds.
    Read { index: usize, secs: u64 },
    /// Too little time is left here: send the review on to a new
    /// invocation, which goes on from this part.
    Continue,
    /// Every part is read.
    Done,
}

impl Checkpoint {
    pub fn new(head_sha: &str, parts: Vec<Part>) -> Self {
        Checkpoint {
            head_sha: head_sha.to_string(),
            parts,
            steps: 1,
            done_before: 0,
            idle_steps: 0,
        }
    }

    /// One part over the whole change: the review as it always was.
    pub fn whole(&self) -> bool {
        self.parts.len() <= 1
    }

    pub fn total(&self) -> usize {
        self.parts.len()
    }

    pub fn done(&self) -> usize {
        self.parts.iter().filter(|p| p.done()).count()
    }

    /// The first part not read yet.
    pub fn next(&self) -> Option<usize> {
        self.parts.iter().position(|p| !p.done())
    }

    /// Part `index` is read: what the model answered for it.
    pub fn finish(&mut self, index: usize, answers: Vec<Value>) {
        if let Some(p) = self.parts.get_mut(index) {
            p.answers = Some(answers);
        }
    }

    /// Keep part `index`'s answers in `store`, so the checkpoint can carry
    /// only their key. When the store refuses them, the part stays done in
    /// this invocation (its answers are here) but a checkpoint sent on reads
    /// it again, rather than carrying the answers.
    pub async fn keep(&mut self, index: usize, store: &dyn AnswerStore) -> Result<(), String> {
        let head = self.head_sha.clone();
        let Some(p) = self.parts.get_mut(index) else {
            return Ok(());
        };
        let Some(answers) = p.answers.as_ref() else {
            return Ok(());
        };
        let key = p.store_key(&head);
        store.put(&key, answers).await?;
        // A reading at this head is kept by what it read too, for a later
        // review of the same files; a reused one is already there.
        if let (Some(content), false) = (p.content.as_ref(), p.reused) {
            if let Err(e) = store.put(content, answers).await {
                tracing::warn!(key = %content, error = %e, "A part's answers couldn't be kept by content; a later review reads those files again");
            }
        }
        p.kept = Some(Kept {
            key,
            answers: answers.len(),
        });
        Ok(())
    }

    /// Before reading: give every part its content key ([`Part::content_key`])
    /// and take, for each part not read yet whose files an earlier review of
    /// the pull request read byte for byte, that reading's answers, without
    /// the earlier findings' status (`prior`, `change_of_mind`), which only a
    /// reading at this head can give. A reading with a finding whose truth
    /// rests on files outside the part ([`rests_outside`]: a tests finding,
    /// one anchored or citing another file) is never taken: the key says only
    /// that the part's own files are the same, so the part is read again. A
    /// review in one part is always read, and at least one part of every
    /// review is read fresh at this head. How many parts were taken.
    pub async fn reuse_unchanged(
        &mut self,
        store: &dyn AnswerStore,
        contents: &std::collections::HashMap<String, String>,
        basis: &str,
    ) -> usize {
        if self.whole() {
            return 0;
        }
        for p in &mut self.parts {
            p.content = p.content_key(contents, basis);
        }
        let mut found: Vec<(usize, Vec<Value>)> = Vec::new();
        for (i, p) in self.parts.iter().enumerate() {
            let (false, Some(key)) = (p.done(), p.content.as_ref()) else {
                continue;
            };
            match store.get(key).await {
                Ok(Some(a)) if !a.is_empty() => match rests_outside(&p.files, &a) {
                    Some(why) => {
                        tracing::info!(part = i, why = %why, "An earlier reading of a part has a finding resting on files outside it; the part is read again at this head");
                    }
                    None => found.push((i, a)),
                },
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(key = %key, error = %e, "An earlier reading of a part couldn't be read; the part is read again");
                }
            }
        }
        // One part at least is a reading at this head.
        let fresh = self
            .parts
            .iter()
            .enumerate()
            .filter(|(i, p)| !p.reused && !found.iter().any(|(j, _)| j == i))
            .count();
        if fresh == 0 {
            found.pop();
        }
        let n = found.len();
        for (i, mut answers) in found {
            for a in &mut answers {
                if let Some(o) = a.as_object_mut() {
                    o.remove("prior");
                    o.remove("change_of_mind");
                }
            }
            self.parts[i].answers = Some(answers);
            self.parts[i].reused = true;
            if let Err(e) = self.keep(i, store).await {
                tracing::warn!(part = i, error = %e, "A reused part couldn't be kept for the next step; it is read again there");
            }
        }
        n
    }

    /// Bring back the answers of every part read in an earlier invocation.
    /// A part whose answers can't be read back whole (expired, or the store
    /// failed) is read again: it is no longer done. How many are.
    pub async fn restore(&mut self, store: &dyn AnswerStore) -> usize {
        let mut again = 0;
        for p in &mut self.parts {
            let Some(kept) = p.kept.clone() else {
                continue;
            };
            if p.answers.is_some() {
                continue;
            }
            match store.get(&kept.key).await {
                Ok(Some(a)) if a.len() == kept.answers => p.answers = Some(a),
                got => {
                    if let Err(e) = got {
                        tracing::warn!(key = %kept.key, error = %e, "A part's kept answers couldn't be read; it is read again");
                    }
                    p.kept = None;
                    again += 1;
                }
            }
        }
        again
    }

    /// Every answer of every part read, in part order.
    pub fn answers(&self) -> Vec<&Value> {
        self.parts
            .iter()
            .filter_map(|p| p.answers.as_ref())
            .flatten()
            .collect()
    }

    /// The checkpoint is for this commit and this change: the same files.
    pub fn fits(&self, head_sha: &str, files: &[Changed]) -> bool {
        if self.head_sha != head_sha || self.parts.is_empty() {
            return false;
        }
        let mut mine: Vec<&str> = self
            .parts
            .iter()
            .flat_map(|p| p.files.iter().map(String::as_str))
            .collect();
        let mut theirs: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
        mine.sort_unstable();
        theirs.sort_unstable();
        mine == theirs
    }

    /// Part `index` ran out of time while it read. It is made smaller for
    /// the next invocation: split in two, or a single file read lightly. A
    /// single file that keeps running out of time is a real failure: why.
    pub fn stalled(&mut self, index: usize, files: &[Changed]) -> Result<(), String> {
        let Some(part) = self.parts.get(index).cloned() else {
            return Ok(());
        };
        let of = |paths: &[String]| -> Vec<&Changed> {
            paths
                .iter()
                .filter_map(|p| files.iter().find(|f| &f.path == p))
                .collect()
        };
        if part.files.len() > 1 {
            let half = part.files.len().div_ceil(2);
            let mut first = Part::of(&of(&part.files[..half]), part.depth);
            let mut second = Part::of(&of(&part.files[half..]), part.depth);
            first.stalls = part.stalls;
            second.stalls = part.stalls;
            self.parts.splice(index..=index, [first, second]);
            return Ok(());
        }
        let stalls = part.stalls + 1;
        if stalls >= MAX_STALLS {
            let what = part
                .files
                .first()
                .map(|f| format!("`{f}`"))
                .unwrap_or_else(|| "the change".to_string());
            return Err(format!(
                "the model didn't finish reading {what} in {stalls} tries of up to {PART_SECS}s"
            ));
        }
        let p = &mut self.parts[index];
        p.stalls = stalls;
        p.depth = Depth::Light;
        p.est_secs = estimate_secs(&of(&p.files), Depth::Light);
        Ok(())
    }

    /// The most invocations one try may take whatever it finishes: every
    /// part read twice over, and [`MAX_STEPS`] more.
    pub fn most_steps(&self) -> u32 {
        MAX_STEPS + 2 * self.parts.len() as u32
    }

    /// The checkpoint the next invocation starts from, or why this try of
    /// the review has taken too many. A step that finished a part is
    /// progress: only [`MAX_STEPS`] in a row that finished none end the try
    /// (a review of many parts read a few a step used to end at step
    /// [`MAX_STEPS`] with most of its parts unread, still making progress,
    /// and was retried as a failure).
    pub fn step_on(mut self) -> Result<Checkpoint, String> {
        self.steps += 1;
        let done = self.done() as u32;
        if done > self.done_before {
            self.idle_steps = 0;
        } else {
            self.idle_steps += 1;
        }
        self.done_before = done;
        if self.idle_steps >= MAX_STEPS {
            return Err(format!(
                "the review read no new part in {MAX_STEPS} steps of {BUDGET_SECS}s each"
            ));
        }
        if self.steps > self.most_steps() {
            return Err(format!(
                "the review didn't finish its {} parts in {} steps of {BUDGET_SECS}s each",
                self.total(),
                self.most_steps()
            ));
        }
        Ok(self)
    }

    /// "part 2 of 5" for part `index`.
    pub fn label(&self, index: usize) -> String {
        format!("part {} of {}", index + 1, self.total())
    }
}

/// What to do next, with `left_secs` until the reading must stop in this
/// invocation and `read_here` parts already read in it. A part starts when
/// its estimate (and a quarter more) fits; the first part of an invocation
/// starts with any reasonable time left, since a later one has no more.
pub fn next_step(ck: &Checkpoint, left_secs: u64, read_here: usize) -> Next {
    let Some(index) = ck.next() else {
        return Next::Done;
    };
    let need = ck.parts[index].est_secs + ck.parts[index].est_secs / 4;
    if left_secs < MIN_START_SECS || (read_here > 0 && left_secs < need) {
        return Next::Continue;
    }
    Next::Read {
        index,
        secs: left_secs,
    }
}

/// How one part's read went.
#[derive(Debug, Clone, PartialEq)]
pub enum PartRead {
    /// Read: what the model answered.
    Read(Vec<Value>),
    /// It ran out of the time it had.
    OutOfTime,
    /// A real error (the model call failed, its answer couldn't be read).
    Failed(String),
}

/// How the reading ended in this invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// Every part is read: merge them into one review.
    Done,
    /// The rest goes on in the next invocation, from the checkpoint.
    Continue,
}

/// Where the reading is, kept by the job while it reads: a job stopped from
/// outside at its budget goes on from here ([`after_timeout`]).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Progress {
    pub checkpoint: Checkpoint,
    /// The part being read when it stopped.
    pub reading: Option<usize>,
    pub files: Vec<Changed>,
}

/// What reads the parts: the reviewer's pass, or a test's fake.
#[async_trait::async_trait]
pub trait PartReader: Send {
    /// Seconds until the reading must stop in this invocation.
    fn left_secs(&self) -> u64;
    /// The checkpoint as it stands, and the part being read now.
    fn progress(&mut self, ck: &Checkpoint, reading: Option<usize>);
    /// Read part `index` of `ck`.
    async fn read(&mut self, ck: &Checkpoint, index: usize) -> PartRead;
}

/// Read the parts of `ck` not read yet, in order, for as long as this
/// invocation has time ([`next_step`]); each part runs under the time it was
/// given, and the first part of an invocation that runs out of it is made
/// smaller for the next one ([`Checkpoint::stalled`]). The answers of parts
/// read before come back from `store` first, and each part read here is kept
/// there before the reading goes on. `Err` only for a real error.
pub async fn read_parts<R: PartReader + ?Sized>(
    ck: &mut Checkpoint,
    files: &[Changed],
    reader: &mut R,
    store: &dyn AnswerStore,
) -> Result<Reading, String> {
    ck.restore(store).await;
    let mut read_here = 0;
    loop {
        match next_step(ck, reader.left_secs(), read_here) {
            Next::Done => {
                reader.progress(ck, None);
                return Ok(Reading::Done);
            }
            Next::Continue => {
                reader.progress(ck, None);
                return Ok(Reading::Continue);
            }
            Next::Read { index, secs } => {
                reader.progress(ck, Some(index));
                let limit = std::time::Duration::from_secs(secs);
                let got = tokio::time::timeout(limit, reader.read(ck, index))
                    .await
                    .unwrap_or(PartRead::OutOfTime);
                match got {
                    PartRead::Read(answers) => {
                        ck.finish(index, answers);
                        if let Err(e) = ck.keep(index, store).await {
                            tracing::warn!(part = index, error = %e, "A part's answers couldn't be kept; a later step reads it again");
                        }
                        read_here += 1;
                        reader.progress(ck, None);
                    }
                    // Made smaller only when it had the invocation's whole
                    // time: one started late just goes on in the next.
                    PartRead::OutOfTime => {
                        if read_here == 0 {
                            ck.stalled(index, files)?;
                        }
                        reader.progress(ck, None);
                        return Ok(Reading::Continue);
                    }
                    PartRead::Failed(why) => {
                        reader.progress(ck, None);
                        return Err(why);
                    }
                }
            }
        }
    }
}

/// The checkpoint a job stopped at its budget from outside goes on from:
/// what it had read ([`Progress`], the part in flight made smaller), or the
/// checkpoint it started with, or a fresh start on `head`. `Err` when this
/// try of the review has taken too many invocations.
pub fn after_timeout(
    progress: Option<Progress>,
    carried: Option<&Checkpoint>,
    head: &str,
) -> Result<Checkpoint, String> {
    let ck = match progress {
        Some(p) => {
            let mut ck = p.checkpoint;
            if let Some(i) = p.reading {
                ck.stalled(i, &p.files)?;
            }
            ck
        }
        None => carried
            .filter(|c| c.head_sha == head)
            .cloned()
            .unwrap_or_else(|| Checkpoint::new(head, Vec::new())),
    };
    ck.step_on()
}

/// The checkpoint a job starts from on `head` with `files`: the one it
/// carries when it fits, else a new plan (keeping the count of steps taken
/// on this head, so a review can't start over forever).
pub fn resume_or_plan(carried: Option<&Checkpoint>, head: &str, files: &[Changed]) -> Checkpoint {
    match carried {
        Some(c) if c.fits(head, files) => c.clone(),
        prev => {
            let mut ck = Checkpoint::new(head, plan(files));
            if let Some(p) = prev.filter(|p| p.head_sha == head) {
                ck.steps = p.steps.max(1);
                ck.idle_steps = p.idle_steps;
            }
            ck
        }
    }
}

/// What the lighter pass is told about its files.
pub const LIGHT_NOTE: &str = "These files are tests, test data, docs or generated files, so \
     this part is a lighter pass: check that each still agrees with the code it exercises or \
     describes (a fixture that no longer matches the schema or the type it stands for, a test \
     that asserts nothing or asserts the wrong thing, a doc that contradicts the code, a \
     generated file edited by hand) and report only real defects. Open other files only when a \
     finding needs it.";

/// The note on top of part `index`'s diff: which part it is, what the
/// other parts cover, and how closely to read it.
pub fn part_note(ck: &Checkpoint, index: usize) -> String {
    let Some(part) = ck.parts.get(index) else {
        return String::new();
    };
    let others: Vec<String> = ck
        .parts
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != index)
        .flat_map(|(_, p)| p.files.iter().map(|f| format!("`{f}`")))
        .collect();
    let shown = 40;
    let mut list = others
        .iter()
        .take(shown)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if others.len() > shown {
        list.push_str(&format!(" and {} more", others.len() - shown));
    }
    let mut note = format!(
        "(This review is read in {} parts so each fits its time, and the parts make one \
         review with one verdict. This is {}: review the changes to the files below. The other \
         parts cover {}. Read any of those with the tools when a finding here needs it.)",
        ck.total(),
        ck.label(index),
        if list.is_empty() {
            "nothing else".to_string()
        } else {
            list
        },
    );
    if part.depth == Depth::Light {
        note.push(' ');
        note.push_str(LIGHT_NOTE);
    }
    note
}

/// The check's title while the review goes on in its next invocation.
pub fn continuing_title(head: &str, ck: &Checkpoint) -> String {
    format!(
        "Reviewing {} in {} parts: {} done, the next one starts now",
        crate::review_check::short(head),
        ck.total(),
        ck.done()
    )
}

/// The check's summary while the review goes on in its next invocation.
pub fn continuing_summary(head: &str, ck: &Checkpoint) -> String {
    let short = crate::review_check::short(head);
    let (code, light): (Vec<&Part>, Vec<&Part>) =
        ck.parts.iter().partition(|p| p.depth == Depth::Full);
    format!(
        "This pull request is larger than one review step, so CoderHelm reviews `{short}` in {} \
         parts ({} of code, {} of tests, test data, docs or generated files, read more lightly) \
         and posts one verdict when the last part is done. {} of {} are done; the next part \
         starts now, in this check.",
        ck.total(),
        code.len(),
        light.len(),
        ck.done(),
        ck.total(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, adds: u64) -> Changed {
        Changed {
            path: path.into(),
            additions: adds,
            deletions: 0,
        }
    }

    /// A review of many parts that finishes two parts a step keeps going
    /// until every part is read: steps that make progress never end the try
    /// (it used to fail at step [`MAX_STEPS`] with parts left, be retried,
    /// and end with no verdict). Steps that finish nothing still do.
    #[test]
    fn a_review_that_keeps_finishing_parts_is_never_cut_off() {
        let files: Vec<Changed> = (0..60)
            .map(|i| file(&format!("src/m{i}.rs"), 900))
            .collect();
        let mut c = Checkpoint::new("h", plan(&files));
        let total = c.total();
        assert!(total > MAX_STEPS as usize * 2, "{total} parts");
        let mut i = 0;
        while let Some(next) = c.next() {
            c.finish(next, vec![]);
            if let Some(n) = c.next() {
                c.finish(n, vec![]);
            }
            i += 1;
            if c.next().is_some() {
                c = c.step_on().unwrap_or_else(|e| panic!("step {i}: {e}"));
            }
        }
        assert_eq!(c.done(), total);
        assert!(c.steps > MAX_STEPS);
        // No progress: the try ends after MAX_STEPS steps in a row.
        let mut stuck = Checkpoint::new("h", plan(&files));
        stuck.finish(0, vec![]);
        stuck = stuck.step_on().unwrap();
        for _ in 1..MAX_STEPS {
            stuck = stuck.step_on().unwrap();
        }
        assert!(stuck.step_on().unwrap_err().contains("no new part"));
    }

    #[test]
    fn files_are_classed_by_what_they_are() {
        for (path, kind) in [
            ("src/orders/checkout.ts", Kind::Logic),
            ("services/catalog/src/price.rs", Kind::Logic),
            ("tests/fixtures/orders.json", Kind::Fixture),
            ("src/catalog/__fixtures__/shelf.ts", Kind::Fixture),
            ("api/testdata/books.golden", Kind::Fixture),
            ("tests/data/authors.yaml", Kind::Fixture),
            ("src/cart/cart.test.ts", Kind::Test),
            ("tests/checkout_flow.rs", Kind::Test),
            ("store/test_pricing.py", Kind::Test),
            ("src/main/java/acme/ShelfTest.java", Kind::Test),
            ("src/main/java/acme/Latest.java", Kind::Logic),
            ("docs/shipping.md", Kind::Docs),
            ("README.md", Kind::Docs),
            ("package-lock.json", Kind::Generated),
            ("src/__snapshots__/cart.test.ts.snap", Kind::Generated),
        ] {
            assert_eq!(kind_of(path), kind, "{path}");
        }
    }

    #[test]
    fn a_small_change_is_one_whole_part_as_before() {
        let files = vec![file("src/a.ts", 40), file("tests/fixtures/a.json", 30)];
        let parts = plan(&files);
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].depth, Depth::Full);
        assert_eq!(parts[0].files.len(), 2);
        assert!(Checkpoint::new("h", parts).whole());
    }

    #[test]
    fn a_big_change_splits_code_from_bulk_and_every_part_fits() {
        let mut files: Vec<Changed> = (0..12)
            .map(|i| file(&format!("src/shelf/s{i}.ts"), 40))
            .collect();
        files.extend((0..40).map(|i| file(&format!("tests/fixtures/book{i}.json"), 20)));
        let parts = plan(&files);
        assert!(parts.len() > 1);
        let full: Vec<&Part> = parts.iter().filter(|p| p.depth == Depth::Full).collect();
        let light: Vec<&Part> = parts.iter().filter(|p| p.depth == Depth::Light).collect();
        assert!(full
            .iter()
            .all(|p| p.files.iter().all(|f| f.starts_with("src/"))));
        assert!(light
            .iter()
            .all(|p| p.files.iter().all(|f| f.starts_with("tests/"))));
        assert_eq!(light.len(), 1, "forty fixtures are one light part");
        for p in &parts {
            assert!(p.est_secs <= PART_SECS, "{p:?}");
        }
        // Code first: its findings are what the verdict rests on.
        assert_eq!(parts[0].depth, Depth::Full);
        let n: usize = parts.iter().map(|p| p.files.len()).sum();
        assert_eq!(n, files.len(), "every file is in one part");
    }

    #[test]
    fn time_decides_whether_the_next_part_starts_here() {
        let files: Vec<Changed> = (0..30).map(|i| file(&format!("src/s{i}.ts"), 30)).collect();
        let mut ck = Checkpoint::new("h", plan(&files));
        assert!(ck.total() > 1);
        let est = ck.parts[0].est_secs;
        assert_eq!(
            next_step(&ck, 500, 0),
            Next::Read {
                index: 0,
                secs: 500
            }
        );
        ck.finish(0, vec![serde_json::json!({"findings": []})]);
        assert_eq!(next_step(&ck, est, 1), Next::Continue, "no headroom");
        assert!(matches!(
            next_step(&ck, est * 2, 1),
            Next::Read { index: 1, .. }
        ));
        assert_eq!(next_step(&ck, 30, 0), Next::Continue, "too little to start");
        for i in 0..ck.total() {
            ck.finish(i, vec![]);
        }
        assert_eq!(next_step(&ck, 500, 0), Next::Done);
    }

    #[test]
    fn a_stalled_part_gets_smaller_then_lighter_then_fails() {
        let files: Vec<Changed> = (0..4).map(|i| file(&format!("src/s{i}.ts"), 50)).collect();
        let mut ck = Checkpoint::new("h", plan(&files));
        let before = ck.total();
        ck.stalled(0, &files).unwrap();
        assert_eq!(ck.total(), before + 1, "split in two");
        assert!(ck.fits("h", &files), "still every file, once");
        let mut one = Checkpoint::new("h", vec![Part::of(&[&files[0]], Depth::Full)]);
        one.stalled(0, &files).unwrap();
        assert_eq!(one.parts[0].depth, Depth::Light);
        one.stalled(0, &files).unwrap();
        let err = one.stalled(0, &files).unwrap_err();
        assert!(err.contains("`src/s0.ts`"), "{err}");
    }

    #[tokio::test]
    async fn steps_are_bounded_and_the_checkpoint_survives_the_queue() {
        let store = MemoryAnswers::default();
        let mut ck = Checkpoint::new("h", plan(&[file("a.rs", 1)]));
        ck.finish(0, vec![serde_json::json!({"summary": "ok"})]);
        ck.keep(0, &store).await.unwrap();
        let body = serde_json::to_string(&ck).unwrap();
        assert!(
            !body.contains("\"summary\""),
            "no answer in the message: {body}"
        );
        let mut back: Checkpoint = serde_json::from_str(&body).unwrap();
        assert_eq!(back.done(), 1);
        assert_eq!(back.restore(&store).await, 0);
        assert_eq!(back, ck);
        assert_eq!(back.answers().len(), 1);
        // Answers the store no longer has are read again, never lost.
        let mut lost: Checkpoint = serde_json::from_str(&body).unwrap();
        store.clear();
        assert_eq!(lost.restore(&store).await, 1);
        assert_eq!(lost.done(), 0);
        let mut c = Checkpoint::new("h", vec![]);
        for _ in 1..MAX_STEPS {
            c = c.step_on().unwrap();
        }
        assert!(c.step_on().unwrap_err().contains("8 steps"));
        assert!(!Checkpoint::new("other", plan(&[file("a.rs", 1)])).fits("h", &[file("a.rs", 1)]));
    }

    #[test]
    fn the_status_texts_name_the_commit_and_leave_nothing_empty() {
        let files: Vec<Changed> = (0..30)
            .map(|i| file(&format!("src/s{i}.ts"), 30))
            .chain((0..20).map(|i| file(&format!("tests/fixtures/f{i}.json"), 10)))
            .collect();
        let mut ck = Checkpoint::new("9fceb02d0ae598e9", plan(&files));
        ck.finish(0, vec![]);
        let head = "9fceb02d0ae598e9";
        for text in [
            continuing_title(head, &ck),
            continuing_summary(head, &ck),
            part_note(&ck, 0),
            part_note(&ck, ck.total() - 1),
        ] {
            assert_eq!(crate::rendered::empty_slot(&text), None, "{text}");
            assert!(!text.contains("re-review"), "{text}");
        }
        assert!(continuing_title(head, &ck).contains("9fceb02"));
        assert!(part_note(&ck, ck.total() - 1).contains(LIGHT_NOTE));
    }

    const MODEL: &str = "src/shelf/rating.ts";
    const CHART: &str = "src/shelf/stars.tsx";
    const SPEC: &str = "src/shelf/rating.spec.ts";

    /// A shelf change read in three parts: the rating code, the star chart,
    /// and the rating's spec (light). `spec` and `chart` are those files'
    /// blob shas at the head.
    fn shelf(spec: &str, chart: &str) -> (Vec<Changed>, std::collections::HashMap<String, String>) {
        let files = vec![file(MODEL, 400), file(CHART, 400), file(SPEC, 60)];
        let contents = [(MODEL, "m1"), (CHART, chart), (SPEC, spec)]
            .into_iter()
            .map(|(p, b)| (p.to_string(), format!("{b}:0")))
            .collect();
        (files, contents)
    }

    /// The first review at the head with spec `s1` and chart `c1`: every
    /// part read, the rating part answering `rating`.
    async fn first_review(store: &MemoryAnswers, rating: Value) {
        let (files, contents) = shelf("s1", "c1");
        let mut ck = Checkpoint::new("h1", plan(&files));
        assert_eq!(ck.total(), 3, "{:?}", ck.parts);
        assert_eq!(ck.reuse_unchanged(store, &contents, "build").await, 0);
        for i in 0..ck.total() {
            let answer = if ck.parts[i].files == [MODEL] {
                rating.clone()
            } else {
                serde_json::json!({"findings": []})
            };
            ck.finish(i, vec![answer]);
            ck.keep(i, store).await.unwrap();
        }
    }

    /// The next review, at a head where the spec is `spec` and the chart
    /// `chart`: whether the rating part was taken from the first.
    async fn rating_reused(store: &MemoryAnswers, spec: &str, chart: &str) -> bool {
        let (files, contents) = shelf(spec, chart);
        let mut ck = Checkpoint::new("h2", plan(&files));
        ck.reuse_unchanged(store, &contents, "build").await;
        ck.parts.iter().find(|p| p.files == [MODEL]).unwrap().reused
    }

    #[tokio::test]
    async fn a_tests_finding_is_never_taken_when_only_the_spec_changed() {
        let store = MemoryAnswers::default();
        first_review(
            &store,
            serde_json::json!({"findings": [{"file": MODEL, "line": 12, "severity": "blocking",
                "category": "tests", "title": "No spec asserts the too-few-to-rate case",
                "body": "Add a case for a book with one rating."}]}),
        )
        .await;
        // The spec now asserts the case; the rating code is byte for byte
        // the same. The earlier "no test" claim is checked again, not posted.
        assert!(!rating_reused(&store, "s2", "c1").await);
        let (files, contents) = shelf("s2", "c1");
        let mut ck = Checkpoint::new("h2", plan(&files));
        ck.reuse_unchanged(&store, &contents, "build").await;
        assert!(ck
            .answers()
            .iter()
            .all(|a| !a.to_string().contains("too-few-to-rate")));
    }

    #[tokio::test]
    async fn a_finding_on_another_file_is_read_again() {
        let store = MemoryAnswers::default();
        first_review(
            &store,
            serde_json::json!({"findings": [{"file": CHART, "line": 40, "severity": "blocking",
                "category": "bug", "title": "Stars round the rating down",
                "body": "The chart floors the average the rating code returns."}]}),
        )
        .await;
        assert!(!rating_reused(&store, "s1", "c1").await);
    }

    #[tokio::test]
    async fn a_finding_citing_a_line_elsewhere_is_never_posted_from_the_cache() {
        let store = MemoryAnswers::default();
        first_review(
            &store,
            serde_json::json!({"findings": [{"file": MODEL, "line": 20, "severity": "blocking",
                "category": "bug", "title": "Rating marks drawn twice",
                "body": "`stars.tsx:318` sets `data-marks` on the root svg as well as here."}]}),
        )
        .await;
        // The chart moved on and line 318 is gone: the finding is read again.
        assert!(!rating_reused(&store, "s1", "c2").await);
    }

    #[tokio::test]
    async fn a_finding_on_the_parts_own_lines_is_still_taken() {
        let store = MemoryAnswers::default();
        first_review(
            &store,
            serde_json::json!({"findings": [{"file": MODEL, "line": 20, "severity": "blocking",
                "category": "bug", "title": "Average divides by zero",
                "body": "`rating.ts:20` divides by `count` before checking it (see `src/shelf/rating.ts:18`). Node.js returns NaN; e.g. a new book."}]}),
        )
        .await;
        assert!(rating_reused(&store, "s2", "c2").await);
    }

    #[test]
    fn a_cited_line_without_its_quoted_code_is_misquoted() {
        let file: String = (1..=60)
            .map(|n| {
                if n == 50 {
                    "<rect data-marks />".to_string()
                } else {
                    format!("// {n}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        let content = |p: &str| (p == "stars.tsx").then(|| file.clone());
        let why = misquoted("`stars.tsx:10` sets `data-marks` on the svg", &content).unwrap();
        assert!(why.contains("line 50"), "{why}");
        // A line a few off still holds it.
        assert_eq!(
            misquoted("`stars.tsx:46` sets `data-marks`", &content),
            None
        );
        // Code the file holds nowhere is a proposal, not a claim on the line.
        assert_eq!(
            misquoted("`stars.tsx:10` should use `isFinite`", &content),
            None
        );
        // A file that can't be read proves nothing.
        assert_eq!(
            misquoted("`other.tsx:10` sets `data-marks`", &content),
            None
        );
    }

    #[test]
    fn a_quote_is_held_only_against_its_own_citation() {
        // `parse_x` is called at a.rs:10 and named in b.rs far from line 55.
        let a: String = (1..=30)
            .map(|n| {
                if n == 10 {
                    "let v = parse_x(raw);".to_string()
                } else {
                    format!("// {n}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        let b: String = (1..=300)
            .map(|n| {
                if n == 200 {
                    "// parse_x is defined in a.rs".to_string()
                } else {
                    format!("// {n}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        let content = |p: &str| match p {
            "a.rs" => Some(a.clone()),
            "b.rs" => Some(b.clone()),
            _ => None,
        };
        for text in [
            "`a.rs:10` calls `parse_x` but `b.rs:55` never validates it.",
            "`a.rs:10` calls `parse_x()`; compare `b.rs:55`.",
            "It calls `parse_x` at `a.rs:10`. See `b.rs:55` for the check.",
        ] {
            assert_eq!(misquoted(text, &content), None, "{text}");
        }
        // Its own citation still answers for it.
        assert!(misquoted("`b.rs:55` calls `parse_x`", &content).is_some());
    }

    #[test]
    fn a_line_said_to_lack_some_code_is_never_misquoted() {
        // `isFinite` is used once, far from line 60.
        let file: String = (1..=80)
            .map(|n| {
                if n == 10 {
                    "if (!Number.isFinite(v)) return 0;".to_string()
                } else {
                    format!("// {n}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        let content = |p: &str| (p == "rate.ts").then(|| file.clone());
        for text in [
            "`rate.ts:60` never checks `isFinite`",
            "`rate.ts:60` doesn't call `isFinite` before dividing",
            "`rate.ts:60` divides without `isFinite`",
            "`rate.ts:60` should use `isFinite` as line 10 does",
            "`isFinite` is missing at `rate.ts:60`",
            "Guard `rate.ts:60` with `isFinite` instead of the bare division",
        ] {
            assert_eq!(misquoted(text, &content), None, "{text}");
        }
        // Saying the line has it, when it doesn't, still is.
        assert!(misquoted("`rate.ts:60` calls `isFinite` on the average", &content).is_some());
    }

    #[test]
    fn common_and_multi_line_quotes_never_drop_a_finding() {
        let file: String = (1..=80)
            .map(|n| match n {
                10 => "if (count == null) {".to_string(),
                11 => "  return 0;".to_string(),
                _ if n % 9 == 0 => "let n = count ?? null;".to_string(),
                _ => format!("// {n}"),
            })
            .collect::<Vec<_>>()
            .join("\n");
        let content = |p: &str| (p == "rate.ts").then(|| file.clone());
        // A token on many lines places nothing.
        assert_eq!(
            misquoted("`rate.ts:60` compares `count` to `null`", &content),
            None
        );
        // A quote across two lines is found where it starts.
        assert_eq!(
            misquoted(
                "`rate.ts:10` has `if (count == null) {\n  return 0;` and returns early",
                &content
            ),
            None
        );
    }

    #[test]
    fn cited_paths_reads_files_not_words() {
        assert_eq!(
            cited_paths(
                "`stars.tsx:318` and src/shelf/rating.ts:4-9, see `util.rs`; e.g. Node.js, \
                 `data.length`, 1.5/2.0, https://example.com/a.ts and `./lib/x.py#L3`."
            ),
            vec!["stars.tsx", "src/shelf/rating.ts", "util.rs", "lib/x.py"]
        );
    }

    #[test]
    fn a_code_part_is_shown_the_tests_other_parts_hold() {
        let (files, _) = shelf("s1", "c1");
        let ck = Checkpoint::new("h", plan(&files));
        let at = |f: &str| ck.parts.iter().position(|p| p.files[0] == f).unwrap();
        assert_eq!(tests_outside(&ck, at(MODEL)), vec![SPEC.to_string()]);
        assert!(
            tests_outside(&ck, at(SPEC)).is_empty(),
            "a tests part holds them"
        );
        let whole = Checkpoint::new("h", plan(&[file(MODEL, 4), file(SPEC, 4)]));
        assert!(
            tests_outside(&whole, 0).is_empty(),
            "one part reads every file"
        );
    }
}
