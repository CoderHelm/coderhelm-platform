//! Every agent reads every repository of the team's installation, and no
//! text CoderHelm posts says it can't.
//!
//! A person asked on a pull request why a card read "Ages 1 - 4 years" for
//! data of 3 months to 4 years. The answer named the website's age
//! formatter as the cause and said it couldn't open that formatter from
//! this repository, so the rounding wasn't confirmed. The website was
//! another repository the same team had connected, and CoderHelm's GitHub
//! app could read it. The round that answered had only the tools of the
//! repository it worked in.
//!
//! Two invariants, enforced in code:
//!
//! - **Every agent has the installation.** [`defs`] are the read-only
//!   cross-repository tools ([`LIST_REPOS`], [`READ_REPO_FILE`],
//!   [`SEARCH_REPO`]) over every repository the team's GitHub installation
//!   can read, and [`prompt`] tells the model so. The worker offers them in
//!   its one model loop (`agent::provider`), so the coder, every fix round,
//!   the reviewer, ticket replies and triage all have them; Chat and team
//!   agents read the same repositories through their own code tools.
//! - **No claim of blindness without a refusal.** Person-facing text that
//!   says CoderHelm can't see, open, access, read or confirm something
//!   ([`claim`]) is rejected ([`allowed`]) unless a tool call in the same
//!   turn returned a refusal ([`Refusal`]), and then the sentence must name
//!   that repository or path and the refusal. A loop's answer that fails is
//!   sent back once to look first, and what still fails is taken out
//!   ([`strip`]) before anyone reads it.

use std::sync::LazyLock;

use regex::Regex;
use serde_json::{json, Value};

use crate::repo_read::{CodeReader, ReadError};

/// Lists the installation's repositories.
pub const LIST_REPOS: &str = "list_repos";
/// Reads a file of any of them, by lines.
pub const READ_REPO_FILE: &str = "read_repo_file";
/// Searches code in one or all of them.
pub const SEARCH_REPO: &str = "search_repo";
/// The cross-repository tools, in the order they are offered.
pub const TOOLS: [&str; 3] = [LIST_REPOS, READ_REPO_FILE, SEARCH_REPO];

/// Most repositories listed for one loop.
pub const MAX_REPOS: usize = 500;
/// Most search hits returned for one call.
const MAX_HITS: usize = 20;

/// The words every agent's system prompt carries, naming its own tools to
/// list repositories, read a file and search code.
pub fn prompt_for(list: &str, read: &str, search: &str) -> String {
    format!(
        "Every repository in the team's GitHub installation is readable to you, not only the \
         one this work is in: list them with {list}, read any file with {read}, and search \
         code with {search}. When an answer or a cause lies in another repository (a website, \
         an app, a shared library), read it there and cite the exact file and line. Look \
         before answering: never write that you can't open, see, access or confirm something \
         you haven't tried to read. Only when a read was refused, name the repository or path \
         and the refusal it returned."
    )
}

/// [`prompt_for`] with this module's tools.
pub fn prompt() -> String {
    prompt_for(LIST_REPOS, READ_REPO_FILE, SEARCH_REPO)
}

/// True for one of the cross-repository tools.
pub fn is_reach_tool(name: &str) -> bool {
    TOOLS.contains(&name)
}

/// The tools' definitions (`name`, `description`, `input_schema`).
pub fn defs() -> Vec<Value> {
    let repo = json!({
        "type": "string",
        "description": "The repository, as owner/name or its name alone (list_repos names them)"
    });
    vec![
        json!({
            "name": LIST_REPOS,
            "description": "List every repository the team's GitHub installation can read, with its default branch and description. Use it to find where code lives when it isn't in the repository this work is in.",
            "input_schema": {"type": "object", "properties": {}}
        }),
        json!({
            "name": READ_REPO_FILE,
            "description": "Read a file of any repository in the team's installation (read only), by line range, at its default branch. The reply numbers the lines and gives the link to cite them.",
            "input_schema": {"type": "object", "properties": {
                "repo": repo,
                "path": {"type": "string", "description": "The file's path in that repository"},
                "start_line": {"type": "integer", "description": "First line (1-based); leave out for the top"},
                "end_line": {"type": "integer", "description": "Last line; leave out for a page"}
            }, "required": ["repo", "path"]}
        }),
        json!({
            "name": SEARCH_REPO,
            "description": "Search code in one repository of the team's installation, or in all of them when `repo` is left out (read only). Returns files with matching lines.",
            "input_schema": {"type": "object", "properties": {
                "query": {"type": "string", "description": "Words, a name or a string to find"},
                "repo": repo
            }, "required": ["query"]}
        }),
    ]
}

/// A read a tool call was refused: the repository, the path (empty for a
/// listing or a search), the status and the host's words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub repo: String,
    pub path: String,
    pub status: u16,
    pub said: String,
}

/// What one cross-repository call came to: the model's reply, the refusal
/// when the read was refused, and what it read (for the private-content
/// check, [`leak`]).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Outcome {
    pub text: String,
    pub refusal: Option<Refusal>,
    pub seen: Vec<Read>,
}

/// Content a call read: the repository (`owner/name`), the path, and the
/// lines it returned.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Read {
    pub repo: String,
    pub path: String,
    pub lines: Vec<String>,
}

/// The status a read error stands for: 404 for what isn't there, the
/// host's own status when it named one, 503 otherwise.
pub fn status_of(e: &ReadError) -> u16 {
    static STATUS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"status (\d{3})").expect("regex"));
    match e {
        ReadError::NotFound(_) => 404,
        ReadError::Unavailable(m) => STATUS
            .captures(m)
            .and_then(|c| c[1].parse().ok())
            .unwrap_or(503),
    }
}

fn refused(repo: &str, path: &str, e: &ReadError) -> Outcome {
    let status = status_of(e);
    Outcome {
        text: format!("Refused ({status}): {e}"),
        refusal: Some(Refusal {
            repo: repo.to_string(),
            path: path.to_string(),
            status,
            said: e.to_string(),
        }),
        seen: Vec::new(),
    }
}

/// The outcome of a call when the team has no installation to read: a
/// refusal, said as it is.
pub fn without_access(name: &str, why: &str) -> Outcome {
    Outcome {
        text: format!("Refused (403): {why}"),
        refusal: Some(Refusal {
            repo: String::new(),
            path: String::new(),
            status: 403,
            said: format!("{name}: {why}"),
        }),
        seen: Vec::new(),
    }
}

fn line_of(input: &Value, key: &str) -> Option<usize> {
    input[key]
        .as_u64()
        .or_else(|| input[key].as_str().and_then(|s| s.trim().parse().ok()))
        .map(|n| n as usize)
        .filter(|n| *n > 0)
}

/// Runs one cross-repository call over `reader`.
pub async fn call(reader: &CodeReader<'_>, name: &str, input: &Value) -> Outcome {
    let repo = input["repo"].as_str().unwrap_or("").trim();
    match name {
        LIST_REPOS => {
            let mut text = format!(
                "{} repositories in the team's installation:\n",
                reader.repos().len()
            );
            for r in reader.repos() {
                text.push_str(&format!("- {} (default branch {})", r.name, r.branch));
                if let Some(role) = &r.role {
                    text.push_str(&format!(", {role}"));
                }
                if let Some(d) = &r.description {
                    text.push_str(&format!(": {d}"));
                }
                text.push('\n');
            }
            Outcome {
                text,
                ..Default::default()
            }
        }
        READ_REPO_FILE => {
            let path = input["path"].as_str().unwrap_or("").trim();
            match reader
                .read(
                    repo,
                    path,
                    line_of(input, "start_line"),
                    line_of(input, "end_line"),
                )
                .await
            {
                Ok(slice) => Outcome {
                    text: format!(
                        "{}\nCite as {}/{}:{}-{} ({})",
                        slice.numbered(),
                        slice.repo,
                        slice.path,
                        slice.start,
                        slice.end,
                        slice.url()
                    ),
                    refusal: None,
                    seen: vec![Read {
                        repo: slice.repo.clone(),
                        path: slice.path.clone(),
                        lines: slice.text.lines().map(str::to_string).collect(),
                    }],
                },
                Err(e) => refused(repo, path, &e),
            }
        }
        SEARCH_REPO => {
            let query = input["query"].as_str().unwrap_or("");
            let repos: Vec<String> = if repo.is_empty() {
                Vec::new()
            } else {
                vec![repo.to_string()]
            };
            match reader.search(&repos, query).await {
                Ok(hits) if hits.is_empty() => Outcome {
                    text: format!("Nothing matched `{query}`."),
                    ..Default::default()
                },
                Ok(hits) => {
                    let mut text = String::new();
                    let mut seen = Vec::new();
                    for h in hits.iter().take(MAX_HITS) {
                        text.push_str(&format!("{} {}\n", h.repo, h.path));
                        for f in h.fragments.iter().take(3) {
                            text.push_str(&format!("    {}\n", f.trim()));
                        }
                        seen.push(Read {
                            repo: h.repo.clone(),
                            path: h.path.clone(),
                            lines: h
                                .fragments
                                .iter()
                                .take(3)
                                .flat_map(|f| f.lines().map(str::to_string))
                                .collect(),
                        });
                    }
                    Outcome {
                        text,
                        refusal: None,
                        seen,
                    }
                }
                Err(e) => refused(repo, "", &e),
            }
        }
        _ => Outcome {
            text: format!("{name} isn't a cross-repository tool."),
            ..Default::default()
        },
    }
}

/// A refusal another read tool's error stands for: a 401, 403, 404 or 410
/// it names, with the repository and path of its call.
pub fn refusal_in(name: &str, input: &Value, error: &str) -> Option<Refusal> {
    static CODE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\b(401|403|404|410)\b").expect("regex"));
    static GONE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(?:wasn't found|was not found|not found|there is no)\b").expect("regex")
    });
    let status = match CODE.captures(error) {
        Some(c) => c[1].parse().ok()?,
        None if GONE.is_match(error) => 404,
        None => return None,
    };
    Some(Refusal {
        repo: input["repo"].as_str().unwrap_or_default().to_string(),
        path: input["path"].as_str().unwrap_or_default().to_string(),
        status,
        said: format!("{name}: {}", crate::truncate_str(error, 300)),
    })
}

// ── Private content in public places ───────────────────────────────────────
//
// Reading stays allowed everywhere, so answers stay right. What a reply
// posted where people outside the installation can read it (a public
// repository's pull request, issue or comment) never carries is what came
// from a private repository: no line of it verbatim, no code from it, and
// no private repository's name or a path read in it. A reply that trips
// [`leak`] is asked to state its conclusion in plain words; what still
// trips is taken out ([`redact`]). It never turns into "I can't see it".

/// The words a loop replying in a public repository is told when its
/// answer carried private content.
pub fn conclusion_only(why: &str) -> String {
    format!(
        "This reply is posted in a public repository, and people outside the team can read \
         it. It carries content from a private repository of the team ({why}). Write the \
         whole answer again: state the conclusion in plain words, with no line or code \
         quoted from a private repository and no private repository's name or path. Don't \
         say you can't see or read it: you read it, so give the answer it led to."
    )
}

/// A line read from a private repository that is long enough to be its
/// content rather than a common word or a brace.
fn quotable(line: &str) -> Option<&str> {
    let t = line.trim();
    (t.chars().filter(|c| c.is_alphanumeric()).count() >= 12).then_some(t)
}

/// The words of `reads` a public reply never carries: each repository's
/// `owner/name`, its name alone when it is distinctive (five characters or
/// more) and something of it was read, and each path read. A repository
/// only known by name (no path, no lines: one the contract index named)
/// is matched by its `owner/name`, so a common word that happens to be a
/// repository's name stays readable.
fn names(reads: &[Read]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for r in reads {
        out.push(r.repo.to_lowercase());
        let short = r.repo.rsplit('/').next().unwrap_or(&r.repo).to_lowercase();
        let read = !r.path.is_empty() || !r.lines.is_empty();
        if read && short.chars().count() >= 5 {
            out.push(short);
        }
        if !r.path.is_empty() {
            out.push(r.path.to_lowercase());
        }
    }
    out.sort();
    out.dedup();
    out
}

fn has_word(hay: &str, word: &str) -> bool {
    let low = hay.to_lowercase();
    let mut from = 0;
    while let Some(i) = low[from..].find(word) {
        let at = from + i;
        let before = low[..at].chars().next_back();
        let after = low[at + word.len()..].chars().next();
        let edge =
            |c: Option<char>| c.is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == '-'));
        if edge(before) && edge(after) {
            return true;
        }
        from = at + word.len();
    }
    false
}

/// What in `text` (a reply posted in a public repository) came from the
/// private `reads`: a line of their content verbatim, or a private
/// repository's name or a path read in it. `None` when nothing did.
pub fn leak(text: &str, reads: &[Read]) -> Option<String> {
    if reads.is_empty() {
        return None;
    }
    for r in reads {
        for l in &r.lines {
            if let Some(q) = quotable(l) {
                if text.contains(q) {
                    return Some(format!("a line of `{}` quoted", r.path));
                }
            }
        }
    }
    names(reads)
        .into_iter()
        .find(|n| has_word(text, n))
        .map(|_| "a private repository or path named".to_string())
}

/// `text` with every part [`leak`] finds taken out: lines that quote
/// private content, and sentences that name a private repository or path.
/// A JSON answer is redacted value by value and stays valid JSON.
pub fn redact(text: &str, reads: &[Read]) -> String {
    if reads.is_empty() {
        return text.to_string();
    }
    if is_structured(text) {
        if let Ok(mut v) = serde_json::from_str::<Value>(text.trim()) {
            redact_value(&mut v, reads);
            return v.to_string();
        }
    }
    redact_prose(text, reads)
}

fn redact_value(v: &mut Value, reads: &[Read]) {
    match v {
        Value::String(s) => *s = redact_prose(s, reads),
        Value::Array(a) => a.iter_mut().for_each(|x| redact_value(x, reads)),
        Value::Object(o) => o.values_mut().for_each(|x| redact_value(x, reads)),
        _ => {}
    }
}

fn redact_prose(text: &str, reads: &[Read]) -> String {
    let quotes: Vec<&str> = reads
        .iter()
        .flat_map(|r| r.lines.iter().filter_map(|l| quotable(l)))
        .collect();
    let names = names(reads);
    let mut out: Vec<String> = Vec::new();
    let mut fence: Vec<String> = Vec::new();
    let mut fenced = false;
    for line in text.lines() {
        let t = line.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            if fenced {
                fence.push(line.to_string());
                // A code block holding anything private goes whole.
                let body = fence.join("\n");
                if !quotes.iter().any(|q| body.contains(q))
                    && !names.iter().any(|n| has_word(&body, n))
                {
                    out.append(&mut fence);
                }
                fence.clear();
            } else {
                fence.push(line.to_string());
            }
            fenced = !fenced;
            continue;
        }
        if fenced {
            fence.push(line.to_string());
            continue;
        }
        let private =
            |s: &str| quotes.iter().any(|q| s.contains(q)) || names.iter().any(|n| has_word(s, n));
        if !private(line) {
            out.push(line.to_string());
            continue;
        }
        let kept: Vec<String> = sentences_of(line)
            .into_iter()
            .filter(|s| !private(s))
            .map(|s| s.trim().to_string())
            .collect();
        let kept = kept.join(" ");
        if !kept.trim().is_empty() {
            let indent = &line[..line.len() - line.trim_start().len()];
            out.push(format!("{indent}{kept}"));
        }
    }
    // An unclosed fence is checked as it stands.
    if !fence.is_empty() {
        let body = fence.join("\n");
        if !quotes.iter().any(|q| body.contains(q)) && !names.iter().any(|n| has_word(&body, n)) {
            out.append(&mut fence);
        }
    }
    out.join("\n").trim().to_string()
}

// ── Every surface of a public repository ──────────────────────────────────
//
// A reply is one surface. Code, commit messages, pull request titles and
// bodies, review comments and release notes written into a public
// repository are the others, and they are written by other steps than the
// loop that read: the coder reads a consumer in a private repository, the
// description step writes the body later, maybe in another invocation of
// the worker. So every read of a private repository by work posting to a
// public one is kept by the public repository it posts to and the
// installation that read it ([`note_private`]): in this process, and in
// the store ([`set_store`]) under the run that read it, for
// [`LEDGER_KEEP_SECS`]. Every text CoderHelm writes into that repository
// is checked against both: the GitHub client fills this process from the
// store first ([`refill`]), then takes private content out
// ([`guard_public`]). A private-to-private change keeps nothing and is
// never edited: it may reference freely.

/// How long what a run read stays kept for its public repository.
pub const LEDGER_KEEP_SECS: u64 = 6 * 3600;
/// Reads kept for one public repository at most (the oldest go first).
pub const LEDGER_MAX_READS: usize = 2_000;
/// Public repositories kept at most.
const LEDGER_MAX_TARGETS: usize = 500;
/// How long a fill from the store holds before the next write reads it again.
pub const REFILL_SECS: u64 = 30;
/// Stored batches read for one public repository at most.
pub const REFILL_MAX_ITEMS: usize = 200;

/// Keyed by the installation that read and the public repository its work
/// posts to (`{installation}:{owner/name}`): one installation's reads are
/// never held against another's writes.
#[allow(clippy::type_complexity)]
static LEDGER: LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, (std::time::Instant, Vec<Read>)>>,
> = LazyLock::new(Default::default);

/// When each `{installation}:{owner/name}` was last filled from the store.
static REFILLED: LazyLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> =
    LazyLock::new(Default::default);

fn ledger_key(installation: u64, target: &str) -> String {
    format!("{installation}:{}", target.trim().to_lowercase())
}

/// Where the reads are kept across processes: one batch per write, under
/// the ledger's key and the run that read it, gone after its time.
pub trait LedgerStore: Send + Sync {
    /// Keeps one batch (`body`: gzipped JSON reads) until `expires` (epoch
    /// seconds).
    fn put<'a>(
        &'a self,
        key: &'a str,
        run: &'a str,
        body: Vec<u8>,
        expires: i64,
    ) -> LedgerFut<'a, Result<(), String>>;
    /// Every batch kept under `key` that hasn't expired, at most `max`.
    fn load<'a>(&'a self, key: &'a str, max: usize) -> LedgerFut<'a, Result<Vec<Vec<u8>>, String>>;
}

/// A store call's future.
pub type LedgerFut<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

static STORE: LazyLock<std::sync::RwLock<Option<std::sync::Arc<dyn LedgerStore>>>> =
    LazyLock::new(Default::default);
static PENDING: LazyLock<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>> =
    LazyLock::new(Default::default);

/// Sets the store (the worker sets DynamoDB's at start).
pub fn set_store(store: std::sync::Arc<dyn LedgerStore>) {
    *STORE.write().unwrap_or_else(|e| e.into_inner()) = Some(store);
}

fn store() -> Option<std::sync::Arc<dyn LedgerStore>> {
    STORE.read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// The reads not kept yet, now kept in this process.
fn remember(key: String, reads: &[Read]) -> Vec<Read> {
    let mut l = LEDGER.lock().unwrap_or_else(|e| e.into_inner());
    let keep = std::time::Duration::from_secs(LEDGER_KEEP_SECS);
    l.retain(|_, (at, _)| at.elapsed() < keep);
    if l.len() >= LEDGER_MAX_TARGETS && !l.contains_key(&key) {
        if let Some(oldest) = l
            .iter()
            .min_by_key(|(_, (at, _))| *at)
            .map(|(k, _)| k.clone())
        {
            l.remove(&oldest);
        }
    }
    let (at, kept) = l
        .entry(key)
        .or_insert_with(|| (std::time::Instant::now(), Vec::new()));
    *at = std::time::Instant::now();
    let mut new = Vec::new();
    for r in reads {
        if !kept.contains(r) {
            kept.push(r.clone());
            new.push(r.clone());
        }
    }
    if kept.len() > LEDGER_MAX_READS {
        let over = kept.len() - LEDGER_MAX_READS;
        kept.drain(..over);
    }
    new
}

/// Keeps what `run` of `installation`, posting to the public repository
/// `target`, read in private ones (the caller knows `target` is public and
/// `reads` private): in this process, and in the store for a later
/// invocation ([`flush`] waits for the store's writes).
pub fn note_private(installation: u64, target: &str, run: &str, reads: &[Read]) {
    if reads.is_empty() || target.trim().is_empty() {
        return;
    }
    let key = ledger_key(installation, target);
    let new = remember(key.clone(), reads);
    if new.is_empty() {
        return;
    }
    let (Some(store), Ok(rt)) = (store(), tokio::runtime::Handle::try_current()) else {
        return;
    };
    let body = crate::app_map::gzip(&serde_json::to_vec(&new).unwrap_or_default());
    let expires = chrono::Utc::now().timestamp() + LEDGER_KEEP_SECS as i64;
    let run = if run.is_empty() { "step" } else { run }.to_string();
    let handle = rt.spawn(async move {
        if let Err(e) = store.put(&key, &run, body, expires).await {
            tracing::warn!(error = %e, "Private reads could not be kept for a later step; this step still checks them");
        }
    });
    PENDING
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(handle);
}

/// Waits until every read noted so far is in the store.
pub async fn flush() {
    let pending: Vec<_> = std::mem::take(&mut *PENDING.lock().unwrap_or_else(|e| e.into_inner()));
    for h in pending {
        let _ = h.await;
    }
}

/// Fills this process with what any run of `installation` posting to
/// `target` kept in the store, at most every [`REFILL_SECS`]: a write in a
/// later invocation is checked against reads made in an earlier one.
pub async fn refill(installation: u64, target: &str) {
    let Some(store) = store() else {
        return;
    };
    let key = ledger_key(installation, target);
    {
        let r = REFILLED.lock().unwrap_or_else(|e| e.into_inner());
        if r.get(&key)
            .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(REFILL_SECS))
        {
            return;
        }
    }
    match store.load(&key, REFILL_MAX_ITEMS).await {
        Ok(batches) => {
            let reads: Vec<Read> = batches
                .iter()
                .filter_map(|b| crate::app_map::gunzip(b, 8 * 1024 * 1024))
                .filter_map(|raw| serde_json::from_slice::<Vec<Read>>(&raw).ok())
                .flatten()
                .collect();
            if !reads.is_empty() {
                remember(key.clone(), &reads);
            }
            REFILLED
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, std::time::Instant::now());
        }
        Err(e) => {
            tracing::warn!(error = %e, "Private reads could not be read back; this process's own are still checked")
        }
    }
}

/// Forgets what this process keeps for `installation` and `target`, as a
/// fresh process would start (tests of [`refill`]).
pub fn forget_in_process(installation: u64, target: &str) {
    let key = ledger_key(installation, target);
    LEDGER
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&key);
    REFILLED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&key);
}

/// The store on DynamoDB: `pk = PRIV#{installation}:{owner/name}`,
/// `sk = RUN#{run}#{nanos}`, the gzipped reads and a `ttl`.
pub struct DynamoLedger {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
}

impl LedgerStore for DynamoLedger {
    fn put<'a>(
        &'a self,
        key: &'a str,
        run: &'a str,
        body: Vec<u8>,
        expires: i64,
    ) -> LedgerFut<'a, Result<(), String>> {
        Box::pin(self.put_item(key, run, body, expires))
    }

    fn load<'a>(&'a self, key: &'a str, max: usize) -> LedgerFut<'a, Result<Vec<Vec<u8>>, String>> {
        Box::pin(self.query(key, max))
    }
}

impl DynamoLedger {
    async fn put_item(
        &self,
        key: &str,
        run: &str,
        body: Vec<u8>,
        expires: i64,
    ) -> Result<(), String> {
        use aws_sdk_dynamodb::primitives::Blob;
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default();
        self.dynamo
            .put_item()
            .table_name(&self.table)
            .item("pk", A::S(format!("PRIV#{key}")))
            .item("sk", A::S(format!("RUN#{run}#{nanos}")))
            .item("body", A::B(Blob::new(body)))
            .item("ttl", A::N(expires.to_string()))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(e)))
    }

    async fn query(&self, key: &str, max: usize) -> Result<Vec<Vec<u8>>, String> {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let now = chrono::Utc::now().timestamp();
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let page = self
                .dynamo
                .query()
                .table_name(&self.table)
                .key_condition_expression("pk = :pk")
                .filter_expression("#ttl > :now")
                .expression_attribute_names("#ttl", "ttl")
                .expression_attribute_values(":pk", A::S(format!("PRIV#{key}")))
                .expression_attribute_values(":now", A::N(now.to_string()))
                .scan_index_forward(false)
                .set_exclusive_start_key(start.take())
                .send()
                .await
                .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(e)))?;
            for it in page.items() {
                if let Some(b) = it.get("body").and_then(|b| b.as_b().ok()) {
                    out.push(b.as_ref().to_vec());
                }
                if out.len() >= max {
                    return Ok(out);
                }
            }
            match page.last_evaluated_key() {
                Some(k) if !k.is_empty() => start = Some(k.clone()),
                _ => return Ok(out),
            }
        }
    }
}

/// What `installation`'s work posting to `target` read in private
/// repositories, kept.
pub fn private_for(installation: u64, target: &str) -> Vec<Read> {
    let l = LEDGER.lock().unwrap_or_else(|e| e.into_inner());
    match l.get(&ledger_key(installation, target)) {
        Some((at, reads)) if at.elapsed() < std::time::Duration::from_secs(LEDGER_KEEP_SECS) => {
            reads.clone()
        }
        _ => Vec::new(),
    }
}

/// `text` as it may be written into `target`: unchanged when nothing
/// private was read for it (a private repository, or nothing read), else
/// with what came from a private repository taken out ([`redact`]).
pub fn guard_public(installation: u64, target: &str, text: &str) -> String {
    let reads = private_for(installation, target);
    if leak(text, &reads).is_none() {
        return text.to_string();
    }
    tracing::warn!(
        target,
        "Text for a public repository carried private content; taken out"
    );
    redact(text, &reads)
}

/// What the coder is told when a file it writes into a public repository
/// copies a private one.
pub fn code_refused(why: &str) -> String {
    format!(
        "Refused: this repository is public, and this write carries content from a private          repository of the team ({why}). Write the code in your own words for this repository:          no line copied from a private repository and no private repository's name or path in          code, comments or messages. Keep the behaviour you need."
    )
}

// ── The guard on what people read ──────────────────────────────────────────

/// A sentence in which CoderHelm says, in the first person, that it can't
/// see, open, access, read or confirm something: every alternative has its
/// subject (I, we, CoderHelm, the agent). A sentence about the code or the
/// product ("the function can't access the cache", "users cannot open the
/// page", "anonymous users have no access to /admin") is never one.
static CLAIM: LazyLock<Regex> = LazyLock::new(|| {
    let not = r"(?:can['’]?t|cannot|can not|couldn['’]?t|could not|am unable to|was unable to|were unable to|unable to|am not able to|wasn['’]?t able to|weren['’]?t able to|not able to|have no way to|had no way to)";
    let lack = r"(?:don['’]?t|do not|doesn['’]?t|does not|didn['’]?t|did not)\s+have";
    let who = r"(?:I|we|CoderHelm|the agent)";
    let alternatives = [
        format!(
            r"\b{who}\s+{not}\s+(?:\w+\s+){{0,2}}?(?:open|see|access|read|view|reach|inspect|look at|look into|check|confirm|verify)\b"
        ),
        format!(r"\b{who}\s+{lack}\s+(?:\w+\s+){{0,2}}?(?:access|visibility|permission)\b"),
        format!(r"\b{who}\s+(?:have|has|had)\s+no\s+(?:access|visibility)\b"),
        format!(
            r"\boutside\s+(?:of\s+)?(?:this|the current)\s+(?:repo|repository),?\s+so\s+{who}\b"
        ),
        format!(
            r"\bso\s+{who}\s+(?:haven['’]?t|have not|hasn['’]?t|has not)\s+(?:confirmed|verified)\b"
        ),
    ];
    Regex::new(&format!("(?i){}", alternatives.join("|"))).expect("regex")
});

/// Words that name a refusal in a sentence.
const REFUSAL_WORDS: &[&str] = &[
    "not found",
    "forbidden",
    "refused",
    "denied",
    "wasn't found",
    "was not found",
];

/// The first sentence of `text` that claims CoderHelm can't see something,
/// or `None`.
pub fn claim(text: &str) -> Option<String> {
    sentences(text)
        .into_iter()
        .find(|s| CLAIM.is_match(s))
        .map(|s| s.trim().to_string())
}

/// Whether `sentence` names one of `refusals` the way an honest line does:
/// the repository (its full or short name) or the path, and the refusal
/// (its status, or a word for it).
fn names_refusal(sentence: &str, refusals: &[Refusal]) -> bool {
    let low = sentence.to_lowercase();
    refusals.iter().any(|r| {
        let short = r.repo.rsplit('/').next().unwrap_or(&r.repo);
        let place = (!r.path.is_empty() && low.contains(&r.path.to_lowercase()))
            || (!r.repo.is_empty() && low.contains(&r.repo.to_lowercase()))
            || (short.len() > 2 && low.contains(&short.to_lowercase()));
        let how =
            low.contains(&r.status.to_string()) || REFUSAL_WORDS.iter().any(|w| low.contains(w));
        place && how
    })
}

/// `Ok` when every claim in `text` of not seeing something is backed by a
/// refusal a tool returned in the same turn (`refusals`) and names it;
/// `Err` with the first sentence that isn't.
pub fn allowed(text: &str, refusals: &[Refusal]) -> Result<(), String> {
    for s in sentences(text) {
        if CLAIM.is_match(&s) && !names_refusal(&s, refusals) {
            return Err(s.trim().to_string());
        }
    }
    Ok(())
}

/// Whether `text` as a whole is structured output (a JSON object or
/// array), which the guard never reads or edits.
pub fn is_structured(text: &str) -> bool {
    let t = text.trim();
    (t.starts_with('{') || t.starts_with('[')) && serde_json::from_str::<Value>(t).is_ok()
}

/// The lines of `text` the guard reads, by index: prose only. Fenced code
/// blocks and lines that look like data (JSON keys and values, list
/// literals, table rows of code) are left out, and structured text has
/// none.
fn prose_lines(text: &str) -> Vec<usize> {
    if is_structured(text) {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut fenced = false;
    for (i, line) in text.lines().enumerate() {
        let t = line.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            fenced = !fenced;
            continue;
        }
        if fenced || line.starts_with("    ") || line.starts_with('\t') {
            continue;
        }
        let data = t.starts_with('{')
            || t.starts_with('[')
            || t.starts_with('"')
            || t.starts_with("//")
            || t.starts_with('#') && !t.starts_with("# ") && !t.starts_with("##");
        if !data {
            out.push(i);
        }
    }
    out
}

/// `text` with every prose sentence [`allowed`] refuses taken out. Code,
/// data and structured output are returned exactly as they were.
pub fn strip(text: &str, refusals: &[Refusal]) -> String {
    let prose = prose_lines(text);
    let lines: Vec<&str> = text.split('\n').collect();
    let mut out: Vec<String> = Vec::with_capacity(lines.len());
    let mut changed = false;
    for (i, line) in lines.iter().enumerate() {
        if !prose.contains(&i) || !CLAIM.is_match(line) {
            out.push(line.to_string());
            continue;
        }
        let kept: Vec<String> = sentences_of(line)
            .into_iter()
            .filter(|s| !CLAIM.is_match(s) || names_refusal(s, refusals))
            .map(|s| s.trim().to_string())
            .collect();
        let indent = &line[..line.len() - line.trim_start().len()];
        let kept = kept.join(" ");
        changed = true;
        if !kept.trim().is_empty() {
            out.push(format!("{indent}{kept}"));
        }
    }
    if !changed {
        return text.to_string();
    }
    out.join("\n")
}

/// What a loop whose answer claimed blindness is told, once, before its
/// answer is taken.
pub fn look_first(sentence: &str) -> String {
    format!(
        "Your answer says: \"{sentence}\". Nothing was refused to you. Every repository in the \
         team's installation is readable: find the code with list_repos or search_repo, read it \
         with read_repo_file, and answer with the exact file and line. If a read is refused, say \
         which repository or path and the refusal it returned. Then give your whole answer again."
    )
}

/// The prose sentences of `text`, each with its closing mark: cut after
/// `.`, `!` or `?` followed by a space, and at each line break. Code and
/// data lines are left out ([`prose_lines`]).
fn sentences(text: &str) -> Vec<String> {
    let prose = prose_lines(text);
    text.lines()
        .enumerate()
        .filter(|(i, _)| prose.contains(i))
        .flat_map(|(_, l)| sentences_of(l))
        .collect()
}

/// One line's sentences.
fn sentences_of(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        cur.push(c);
        if matches!(c, '.' | '!' | '?') && chars.peek().is_some_and(|n| n.is_whitespace()) {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(repo: &str, path: &str, status: u16) -> Refusal {
        Refusal {
            repo: repo.into(),
            path: path.into(),
            status,
            said: "x".into(),
        }
    }

    #[test]
    fn claims_of_not_seeing_are_found() {
        for t in [
            "The 2 comes from the storefront's label helper. I can't open that helper from this repo, so I haven't confirmed the rounding.",
            "CoderHelm doesn't have access to the billing service.",
            "I don't have access to that repository.",
            "The helper is outside this repo, so I can't tell how it rounds.",
            "I couldn't confirm it because the code is in another repository.",
            "We cannot see the mobile app's code.",
            "CoderHelm has no access to the storefront.",
        ] {
            assert!(claim(t).is_some(), "{t}");
            assert!(allowed(t, &[]).is_err(), "{t}");
        }
    }

    #[test]
    fn plain_text_is_not_a_claim() {
        for t in [
            "The test can't reach the database without the fixture.",
            "Users cannot open the page before signing in.",
            "Read `src/labels.ts` line 12: the helper rounds months down to years.",
            "This change is outside the scope of the ticket.",
            "The cause is outside this repository: the queue's timeout is set in the account.",
            "`deploy` waits on a change outside this repository.",
            "The function can't access the cache before it is warmed.",
            "The endpoint can't verify the signature because the secret is empty.",
            "Users can't confirm their email because the link expired.",
            "Anonymous users have no access to /admin.",
            "The queue timeout lives outside this repository.",
            "The worker couldn't read the file because its path was relative.",
        ] {
            assert_eq!(claim(t), None, "{t}");
            assert_eq!(allowed(t, &[]), Ok(()), "{t}");
            assert_eq!(strip(t, &[]), t, "{t}");
        }
    }

    #[test]
    fn code_and_structured_output_are_never_edited() {
        let json = r#"{"body": "First. I couldn't verify the cache. Third."}"#;
        assert_eq!(strip(json, &[]), json);
        assert!(serde_json::from_str::<Value>(&strip(json, &[])).is_ok());
        let pretty = "{\n  \"finding\": \"I can't open the helper.\",\n  \"line\": 3\n}";
        assert_eq!(strip(pretty, &[]), pretty);
        assert_eq!(allowed(pretty, &[]), Ok(()));
        let fenced = "The cache warms on start.\n```rust\n    // we can't read this until the lock is held\n    let x = 1;\n```\nDone.";
        assert_eq!(strip(fenced, &[]), fenced);
        // Prose around the code is still read, and only the claim goes.
        let mixed = format!("{fenced}\nI can't open the helper from here.");
        assert_eq!(strip(&mixed, &[]), fenced);
        // An indented prose line keeps its indentation.
        assert_eq!(
            strip("- The age rounds. I can't see the helper.", &[]),
            "- The age rounds."
        );
    }

    #[test]
    fn a_real_refusal_named_lets_the_line_through() {
        let r = [refusal("acme/storefront", "src/labels.ts", 404)];
        let honest =
            "I couldn't read `src/labels.ts` in acme/storefront: GitHub answered 404 not found.";
        assert_eq!(allowed(honest, &r), Ok(()));
        // The same refusal, not named: still a guess.
        let vague = "I can't open that helper from this repo.";
        assert!(allowed(vague, &r).is_err());
        assert_eq!(
            strip(&format!("The age is rounded. {vague}"), &r),
            "The age is rounded."
        );
        assert_eq!(strip(honest, &r), honest);
    }

    #[test]
    fn every_public_surface_is_guarded_and_private_targets_are_not() {
        let reads = [
            Read {
                repo: "acme/pricing-engine".into(),
                path: "src/discounts.ts".into(),
                lines: vec!["export const memberDiscount = (cart) => cart.total * 0.15;".into()],
            },
            Read {
                repo: "acme/orders".into(),
                path: String::new(),
                lines: Vec::new(),
            },
        ];
        note_private(7, "acme/open-shelf", "run-1", &reads);
        let body = "Prices now match acme/pricing-engine.\nMembers get their discount.\nSee acme/orders for the caller.";
        let kept = guard_public(7, "ACME/open-shelf", body);
        assert_eq!(kept, "Members get their discount.");
        // A repository known only by name is matched by owner/name alone.
        assert_eq!(
            guard_public(7, "acme/open-shelf", "Two orders were placed."),
            "Two orders were placed."
        );
        // Another installation's writes are never held to these reads.
        assert_eq!(guard_public(8, "acme/open-shelf", body), body);
        // A target nothing was kept for (private, or nothing read) is untouched.
        assert_eq!(guard_public(7, "acme/back-office", body), body);
        let code = "const d = (cart) => cart.total * 0.15;\nexport const memberDiscount = (cart) => cart.total * 0.15;";
        assert!(leak(code, &private_for(7, "acme/open-shelf")).is_some());
        assert!(code_refused("x").starts_with("Refused"));
    }

    /// A store in memory, as DynamoDB keeps the batches.
    #[derive(Default)]
    struct Mem(std::sync::Mutex<std::collections::HashMap<String, Vec<Vec<u8>>>>);

    impl LedgerStore for Mem {
        fn put<'a>(
            &'a self,
            key: &'a str,
            _run: &'a str,
            body: Vec<u8>,
            _: i64,
        ) -> LedgerFut<'a, Result<(), String>> {
            self.0
                .lock()
                .unwrap()
                .entry(key.into())
                .or_default()
                .push(body);
            Box::pin(async { Ok(()) })
        }
        fn load<'a>(
            &'a self,
            key: &'a str,
            max: usize,
        ) -> LedgerFut<'a, Result<Vec<Vec<u8>>, String>> {
            let got: Vec<Vec<u8>> = {
                let m = self.0.lock().unwrap();
                m.get(key)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .take(max)
                    .collect()
            };
            Box::pin(async move { Ok(got) })
        }
    }

    /// A write in a later invocation (a fresh process) is checked against
    /// what an earlier one read.
    #[tokio::test]
    async fn a_write_in_a_fresh_process_is_held_to_an_earlier_read() {
        set_store(std::sync::Arc::new(Mem::default()));
        let read = Read {
            repo: "acme/pricing-engine".into(),
            path: "src/tiers.ts".into(),
            lines: vec!["export const goldTier = (cart) => cart.total * 0.8;".into()],
        };
        note_private(11, "acme/open-shop", "run-9", &[read]);
        flush().await;
        forget_in_process(11, "acme/open-shop");
        assert!(private_for(11, "acme/open-shop").is_empty());
        let body = "Gold prices now follow acme/pricing-engine.\nGold members pay less.";
        refill(11, "acme/open-shop").await;
        assert_eq!(
            guard_public(11, "acme/open-shop", body),
            "Gold members pay less."
        );
        // Another installation fills nothing from it.
        refill(12, "acme/open-shop").await;
        assert_eq!(guard_public(12, "acme/open-shop", body), body);
    }

    #[test]
    fn refusal_statuses_are_read() {
        assert_eq!(status_of(&ReadError::NotFound("x".into())), 404);
        assert_eq!(
            status_of(&ReadError::Unavailable(
                "GitHub didn't let CoderHelm read acme/web (status 403).".into()
            )),
            403
        );
        assert_eq!(status_of(&ReadError::Unavailable("down".into())), 503);
    }
}
