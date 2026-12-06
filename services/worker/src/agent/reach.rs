//! The cross-repository tools in every worker model loop.
//!
//! `provider::converse_as` is the one place a worker agent's loop starts
//! (the coder, every fix round, the reviewer, ticket replies, triage,
//! skills). There, a loop that is offered tools is also offered
//! `common::repo_reach`'s read-only tools over every repository of the
//! team's GitHub installation ([`offer`]), its system prompt says so
//! ([`prompt`]), and its calls to them run here ([`Exec`]), each refusal
//! kept. The loop's answer is then held to `repo_reach::allowed` with the
//! refusals of that same loop.
//!
//! The same loop is offered the installation's contract index
//! (`common::contracts`, the `find_consumers` tool) and told to ask it
//! before it changes or explains a contract. Work posting to a public
//! repository keeps what it read in a private one (`repo_reach::
//! note_private`), and a write tool's input that copies it is refused
//! with the reason, so code written there never carries it.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use common::mcp_remote::http::GuardedHttps;
use common::repo_reach::{self, Read, Refusal};
use common::repo_read::{CodeReader, GitHubHost, RepoInfo};
use serde_json::{json, Value};

use super::llm::{ToolDefinition, ToolExecutor};

/// The transport every installation read goes through.
static HTTP: GuardedHttps = GuardedHttps;

/// How long a team's token and repository list are kept between loops.
const KEEP: Duration = Duration::from_secs(600);
/// How long a failed read of them is kept: a passing GitHub error turns the
/// tools off for a moment, not for ten minutes.
const KEEP_FAILED: Duration = Duration::from_secs(30);

/// What a team's loops read with: the installation token and every
/// repository it can read.
#[derive(Clone)]
pub struct Access {
    token: String,
    pub repos: Vec<RepoInfo>,
    /// `owner/name` (lower case) of each repository GitHub says is
    /// public. Any other is private, a failed read included.
    pub public: BTreeSet<String>,
    /// The installation the token is for.
    pub installation: u64,
}

impl Access {
    /// The host the reads go to.
    pub fn host(&self) -> GitHubHost<'static> {
        GitHubHost {
            http: &HTTP,
            auth: format!("Bearer {}", self.token),
        }
    }
}

type Kept = (Instant, Result<Access, String>);

static CACHE: LazyLock<Mutex<HashMap<String, Kept>>> = LazyLock::new(Default::default);

/// The team's access, read at most every [`KEEP`]: `Err` says why there is
/// none (no installation, a refused token), as the tools then say.
pub async fn access(state: &crate::WorkerState, team: &str) -> Result<Access, String> {
    if let Some((at, a)) = CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(team)
        .cloned()
    {
        let keep = if a.is_ok() { KEEP } else { KEEP_FAILED };
        if at.elapsed() < keep {
            return a;
        }
    }
    let got = read_access(state, team).await;
    CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(team.to_string(), (Instant::now(), got.clone()));
    got
}

async fn read_access(state: &crate::WorkerState, team: &str) -> Result<Access, String> {
    let id = crate::passes::review_reminder::team_installation_id(state, team)
        .await
        .filter(|id| *id > 0)
        .ok_or("the team has no GitHub installation stored")?;
    let gh = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        id,
        &state.http,
    )
    .map_err(|e| format!("the GitHub app couldn't be used: {e}"))?;
    let token = gh
        .installation_token()
        .await
        .map_err(|e| format!("GitHub refused the installation's token: {e}"))?;
    let mut a = Access {
        token,
        repos: Vec::new(),
        public: BTreeSet::new(),
        installation: id,
    };
    (a.repos, a.public) = a
        .host()
        .installation_listing(repo_reach::MAX_REPOS)
        .await
        .map_err(|e| e.to_string())?;
    Ok(a)
}

/// The team's installation id, when its listing couldn't be read: what a
/// loop reads is still kept under the installation that will write.
pub async fn installation_of(state: &crate::WorkerState, team: &str) -> u64 {
    crate::passes::review_reminder::team_installation_id(state, team)
        .await
        .unwrap_or(0)
}

/// `tools` with the cross-repository tools after them, each once. A loop
/// offered no tools is left as it is: it answers from its prompt.
pub fn offer(tools: &[ToolDefinition]) -> Vec<ToolDefinition> {
    let mut out: Vec<ToolDefinition> = tools
        .iter()
        .map(|t| ToolDefinition {
            name: t.name.clone(),
            description: t.description.clone(),
            input_schema: t.input_schema.clone(),
        })
        .collect();
    if out.is_empty() {
        return out;
    }
    for d in repo_reach::defs()
        .into_iter()
        .chain([common::contracts::def()])
    {
        let name = d["name"].as_str().unwrap_or_default().to_string();
        if out.iter().any(|t| t.name == name) {
            continue;
        }
        out.push(ToolDefinition {
            name,
            description: d["description"].as_str().unwrap_or_default().to_string(),
            input_schema: d["input_schema"].clone(),
        });
    }
    out
}

/// `system` with `repo_reach::prompt` after it (once), for a loop
/// offered the tools.
pub fn prompt(system: &str) -> String {
    let words = format!("{} {}", repo_reach::prompt(), common::contracts::prompt());
    if system.contains(&words) {
        return system.to_string();
    }
    format!("{}\n\n{words}", system.trim_end())
}

/// Whether a tool writes what its input carries (a file's content, an
/// edit, a commit): what such a call writes into a public repository is
/// held to `repo_reach::leak`.
pub fn writes(name: &str) -> bool {
    let n = name.to_lowercase();
    let reads = ["read", "search", "list", "graph_", "map_", "find", "get_"];
    if reads.iter().any(|r| n.starts_with(r)) {
        return false;
    }
    [
        "write",
        "edit",
        "create_file",
        "replace",
        "insert",
        "patch",
        "append",
        "commit",
        "apply",
    ]
    .iter()
    .any(|w| n.contains(w))
}

/// Every string a tool's input carries, one after another.
fn input_text(v: &Value, out: &mut String) {
    match v {
        Value::String(s) => {
            out.push_str(s);
            out.push('\n');
        }
        Value::Array(a) => a.iter().for_each(|x| input_text(x, out)),
        Value::Object(o) => o.values().for_each(|x| input_text(x, out)),
        _ => {}
    }
}

/// Whether `repo` (`owner/name`, or its name alone) is one of `public`.
/// A repository the listing doesn't name as public is private.
pub fn is_public(public: &BTreeSet<String>, repo: &str) -> bool {
    let r = repo.trim().to_lowercase();
    if r.is_empty() {
        return false;
    }
    if r.contains('/') {
        return public.contains(&r);
    }
    public
        .iter()
        .any(|p| p.rsplit('/').next() == Some(r.as_str()))
}

/// What the installation's listing says about repositories' visibility,
/// read so that privacy fails closed: a repository whose visibility isn't
/// known is private as a source (what was read in it is kept from public
/// writes) and public as a target (what is written there is held). Only a
/// target the listing names, and doesn't name as public, is private.
/// Reading is never limited by it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Visibility {
    /// Every repository the listing named (lower case); `None` when the
    /// listing couldn't be read.
    listed: Option<BTreeSet<String>>,
    /// The repositories it named public (lower case).
    public: BTreeSet<String>,
}

impl Visibility {
    /// From a listing: every repository it named, and those public.
    pub fn known<I: IntoIterator<Item = String>>(listed: I, public: &BTreeSet<String>) -> Self {
        Visibility {
            listed: Some(listed.into_iter().map(|r| r.to_lowercase()).collect()),
            public: public.iter().map(|r| r.to_lowercase()).collect(),
        }
    }

    /// No listing: nothing is known.
    pub fn unknown() -> Self {
        Visibility::default()
    }

    /// From the team's access, or its failure.
    pub fn of(access: &Result<Access, String>) -> Self {
        match access {
            Ok(a) => Self::known(a.repos.iter().map(|r| r.name.clone()), &a.public),
            Err(_) => Self::unknown(),
        }
    }

    /// Whether what was read in `repo` is kept from public writes: every
    /// repository not known public.
    pub fn source_private(&self, repo: &str) -> bool {
        !is_public(&self.public, repo)
    }

    /// Whether what is written into `repo` is held: every repository not
    /// known private (listed, and not public).
    pub fn target_public(&self, repo: &str) -> bool {
        if is_public(&self.public, repo) {
            return true;
        }
        match &self.listed {
            Some(listed) => !is_public(listed, repo),
            None => true,
        }
    }
}

/// A loop's executor with the cross-repository tools in front of it.
pub struct Exec<'a> {
    inner: &'a dyn ToolExecutor,
    reader: Option<&'a CodeReader<'a>>,
    missing: String,
    refusals: Mutex<Vec<Refusal>>,
    /// The repository this loop's reply goes to and the repositories known
    /// public, when that repository is public; `None` otherwise (nothing to
    /// keep apart).
    public_reply: Option<(u64, String, Visibility)>,
    private_reads: Mutex<Vec<Read>>,
    /// The installation's contract index, for `find_consumers`, and the
    /// repository the work is in.
    index: Option<Arc<common::contracts::Index>>,
    here: String,
    /// The run the loop works for: what it reads is kept under it.
    run: String,
}

impl<'a> Exec<'a> {
    /// `reader` over the team's installation, or `missing`: why there is
    /// none.
    pub fn new(
        inner: &'a dyn ToolExecutor,
        reader: Option<&'a CodeReader<'a>>,
        missing: &str,
    ) -> Self {
        Exec {
            inner,
            reader,
            missing: missing.to_string(),
            refusals: Mutex::new(Vec::new()),
            public_reply: None,
            private_reads: Mutex::new(Vec::new()),
            index: None,
            here: String::new(),
            run: String::new(),
        }
    }

    /// The run this loop works for (`repo_reach::note_private` keeps its
    /// reads under it).
    pub fn for_run(mut self, run: &str) -> Self {
        self.run = run.to_string();
        self
    }

    /// The installation's contract index for `find_consumers`, asked from
    /// `here` (the work's repository).
    pub fn with_index(mut self, index: Option<Arc<common::contracts::Index>>, here: &str) -> Self {
        self.index = index;
        self.here = here.to_string();
        self
    }

    /// This loop's reply goes to `target` (`owner/name`). When `target` is
    /// public (`public` names it), every read of a private repository is
    /// kept for the reply's check (`repo_reach::leak`). A private target,
    /// or none, keeps nothing: the reply may quote what it read.
    pub fn posting_to(mut self, target: &str, vis: &Visibility, installation: u64) -> Self {
        if !target.trim().is_empty() && vis.target_public(target) {
            self.public_reply = Some((installation, target.to_string(), vis.clone()));
        }
        self
    }

    /// What this loop read from private repositories while its reply goes
    /// to a public one.
    pub fn private_reads(&self) -> Vec<Read> {
        self.private_reads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn keep_reads(&self, reads: Vec<Read>) {
        let Some((installation, target, vis)) = &self.public_reply else {
            return;
        };
        let private: Vec<Read> = reads
            .into_iter()
            // The target's own content is never another repository's.
            .filter(|r| !r.repo.eq_ignore_ascii_case(target) && vis.source_private(&r.repo))
            .collect();
        if !private.is_empty() {
            // Kept for every later write into the public repository too:
            // the pull request, its commits and its comments.
            repo_reach::note_private(*installation, target, &self.run, &private);
            self.private_reads
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(private);
        }
    }

    /// Why a write tool's input may not be written into this loop's public
    /// repository (it copies a private one), or `None`.
    fn refused_write(&self, name: &str, input: &Value) -> Option<String> {
        let (installation, target, _) = self.public_reply.as_ref()?;
        if !writes(name) {
            return None;
        }
        let mut reads = self.private_reads();
        reads.extend(repo_reach::private_for(*installation, target));
        let mut text = String::new();
        input_text(input, &mut text);
        repo_reach::leak(&text, &reads)
    }

    /// Every refusal a call of this loop returned so far.
    pub fn refusals(&self) -> Vec<Refusal> {
        self.refusals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn keep(&self, r: Refusal) {
        self.refusals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(r);
    }
}

#[async_trait::async_trait]
impl ToolExecutor for Exec<'_> {
    async fn execute(
        &self,
        name: &str,
        input: &Value,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        if repo_reach::is_reach_tool(name) {
            let out = match self.reader {
                Some(r) => repo_reach::call(r, name, input).await,
                None => repo_reach::without_access(name, &self.missing),
            };
            if let Some(r) = out.refusal {
                self.keep(r);
            }
            self.keep_reads(out.seen);
            return Ok(json!(out.text));
        }
        if name == common::contracts::TOOL {
            let (text, links) = common::contracts::answer(self.index.as_deref(), &self.here, input);
            self.keep_reads(
                links
                    .iter()
                    .map(|l| Read {
                        repo: l.repo.clone(),
                        path: l
                            .at
                            .rsplit_once(':')
                            .map(|(p, _)| p)
                            .unwrap_or("")
                            .to_string(),
                        lines: Vec::new(),
                    })
                    .collect(),
            );
            return Ok(json!(text));
        }
        if let Some(why) = self.refused_write(name, input) {
            tracing::warn!(tool = name, why = %why, "A write into a public repository copied a private one; refused");
            return Ok(json!(repo_reach::code_refused(&why)));
        }
        let out = self.inner.execute(name, input).await;
        match &out {
            Err(e) => {
                if let Some(r) = repo_reach::refusal_in(name, input, &e.to_string()) {
                    self.keep(r);
                }
            }
            // Another tool that read a named repository: what it returned
            // is that repository's content.
            Ok(v) => {
                if let Some(repo) = input["repo"].as_str().filter(|r| !r.trim().is_empty()) {
                    let text = v
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| v.to_string());
                    self.keep_reads(vec![Read {
                        repo: repo.to_string(),
                        path: input["path"].as_str().unwrap_or_default().to_string(),
                        lines: text.lines().map(str::to_string).collect(),
                    }]);
                }
            }
        }
        out
    }
}

/// Whether a look-first retry's result can stand as the answer: an answer
/// with words in it, not an error and not the loop's out-of-time reply.
pub fn usable_retry(retry: &Result<String, String>) -> bool {
    matches!(retry, Ok(t) if !t.trim().is_empty() && t != super::anthropic::TIMED_OUT_REPLY)
}

/// The answer a loop gives after its guard: the retry's when it is usable
/// ([`usable_retry`]), else the first answer, which is never lost; either
/// with what still claims blindness taken out of its prose.
pub fn kept_answer(
    first: &str,
    retry: Option<Result<String, String>>,
    refusals: &[Refusal],
) -> String {
    let answer = match retry {
        Some(Ok(t)) if usable_retry(&Ok(t.clone())) => t,
        _ => first.to_string(),
    };
    repo_reach::strip(&answer, refusals)
}

/// The answer a loop replying in a public repository gives after its
/// answer carried private content: the retry's when it is usable and
/// carries none, else the first; either with the blindness guard's strip
/// and what still came from `reads` taken out (`repo_reach::redact`).
pub fn public_answer(
    first: &str,
    retry: Option<Result<String, String>>,
    reads: &[Read],
    refusals: &[Refusal],
) -> String {
    let answer = match retry {
        Some(Ok(t))
            if usable_retry(&Ok(t.clone()))
                && repo_reach::leak(&t, reads).is_none()
                && repo_reach::allowed(&t, refusals).is_ok() =>
        {
            t
        }
        _ => first.to_string(),
    };
    repo_reach::redact(&repo_reach::strip(&answer, refusals), reads)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.into(),
            description: String::new(),
            input_schema: json!({}),
        }
    }

    #[test]
    fn every_loop_with_tools_gets_the_installation() {
        let names = |t: Vec<ToolDefinition>| t.into_iter().map(|t| t.name).collect::<Vec<_>>();
        let coder = names(offer(&[tool("read_file"), tool("edit_file")]));
        for t in repo_reach::TOOLS {
            assert_eq!(coder.iter().filter(|n| *n == t).count(), 1, "{t}");
        }
        assert_eq!(
            coder
                .iter()
                .filter(|n| *n == common::contracts::TOOL)
                .count(),
            1
        );
        // Offered once, even when a loop names one itself.
        let again = names(offer(&[tool(repo_reach::LIST_REPOS)]));
        assert_eq!(again.len(), 4);
        // A loop with no tools answers from its prompt.
        assert!(offer(&[]).is_empty());
        let p = prompt("You review code.");
        assert!(p.contains(&repo_reach::prompt()));
        assert!(p.ends_with(&common::contracts::prompt()));
        assert_eq!(prompt(&p), p);
    }

    struct Wrote;
    #[async_trait::async_trait]
    impl ToolExecutor for Wrote {
        async fn execute(
            &self,
            _name: &str,
            _input: &Value,
        ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
            Ok(json!("written"))
        }
    }

    /// Privacy fails closed: with no listing, every source is private and
    /// every target public; with one, an unlisted target is public, an
    /// unlisted source private, and a listed, non-public target private.
    #[tokio::test]
    async fn visibility_fails_closed_when_the_listing_is_unknown() {
        let none = Visibility::of(&Err("the listing failed".into()));
        assert!(none.target_public("acme/back-office") && none.source_private("acme/open-catalog"));
        let known = Visibility::known(
            [
                "acme/open-catalog".to_string(),
                "acme/back-office".to_string(),
            ],
            &["acme/open-catalog".to_string()].into(),
        );
        assert!(
            known.target_public("acme/open-catalog") && !known.target_public("acme/back-office")
        );
        assert!(known.target_public("acme/beyond-the-listing"));
        assert!(
            known.source_private("acme/beyond-the-listing")
                && !known.source_private("acme/open-catalog")
        );
        // A loop with no listing, posting anywhere: a copy of another
        // repository is refused, its own repository's content is not.
        let line = "export const shelfPrice = (book) => book.list * 0.85;";
        let exec = Exec::new(&Wrote, None, "").posting_to("acme/back-office", &none, 7);
        exec.keep_reads(vec![Read {
            repo: "acme/open-catalog".into(),
            path: "src/shelf.ts".into(),
            lines: vec![line.into()],
        }]);
        let copied = json!({"path": "src/price.ts", "content": line});
        assert!(exec
            .execute("write_file", &copied)
            .await
            .unwrap()
            .as_str()
            .unwrap()
            .starts_with("Refused"));
        let own = Exec::new(&Wrote, None, "").posting_to("acme/back-office", &none, 7);
        own.keep_reads(vec![Read {
            repo: "acme/back-office".into(),
            path: "src/own.ts".into(),
            lines: vec!["export const ownHelper = (value) => value * 2;".into()],
        }]);
        let mine = json!({"path": "src/x.ts", "content": "export const ownHelper = (value) => value * 2;"});
        assert_eq!(
            own.execute("write_file", &mine).await.unwrap(),
            json!("written")
        );
    }

    /// Code written into a public repository never copies a private one;
    /// into a private one it may.
    #[tokio::test]
    async fn a_public_write_that_copies_a_private_repo_is_refused() {
        let public = Visibility::known(
            [
                "acme/open-catalog".to_string(),
                "acme/back-office".to_string(),
                "acme/pricing-rules".to_string(),
            ],
            &["acme/open-catalog".to_string()].into(),
        );
        let line = "export const shelfPrice = (book) => book.list * 0.85;";
        let read = Read {
            repo: "acme/pricing-rules".into(),
            path: "src/shelf.ts".into(),
            lines: vec![line.into()],
        };
        let exec = Exec::new(&Wrote, None, "").posting_to("acme/open-catalog", &public, 7);
        exec.keep_reads(vec![read.clone()]);
        let copied = json!({"path": "src/price.ts", "content": format!("{line}\n")});
        let out = exec.execute("write_file", &copied).await.unwrap();
        assert!(out.as_str().unwrap().starts_with("Refused"));
        let own =
            json!({"path": "src/price.ts", "content": "export const price = (b) => b.list;\n"});
        assert_eq!(
            exec.execute("write_file", &own).await.unwrap(),
            json!("written")
        );
        // A later step writing into the same public repository is held too.
        assert!(!repo_reach::private_for(7, "acme/open-catalog").is_empty());
        let private = Exec::new(&Wrote, None, "").posting_to("acme/back-office", &public, 7);
        private.keep_reads(vec![read]);
        assert_eq!(
            private.execute("write_file", &copied).await.unwrap(),
            json!("written")
        );
        assert!(writes("write_file") && writes("str_replace_edit") && !writes("read_file"));
    }

    #[test]
    fn a_failed_retry_keeps_the_first_answer() {
        let first = "The label rounds months down. I can't open the helper.";
        let kept = "The label rounds months down.";
        assert_eq!(kept_answer(first, None, &[]), kept);
        assert_eq!(kept_answer(first, Some(Err("network".into())), &[]), kept);
        assert_eq!(
            kept_answer(
                first,
                Some(Ok(super::super::anthropic::TIMED_OUT_REPLY.to_string())),
                &[]
            ),
            kept
        );
        assert_eq!(kept_answer(first, Some(Ok("  ".into())), &[]), kept);
        let better = "`src/format/ages.ts` line 2 raises 0 to 1.";
        assert_eq!(kept_answer(first, Some(Ok(better.into())), &[]), better);
        // Structured output passes untouched.
        let json = r#"{"summary": "I can't open the helper."}"#;
        assert_eq!(kept_answer(json, None, &[]), json);
    }

    #[test]
    fn a_tools_404_is_a_refusal() {
        let r = repo_reach::refusal_in(
            "read_file",
            &json!({"path": "src/x.ts"}),
            "GitHub answered 404 Not Found",
        )
        .unwrap();
        assert_eq!((r.status, r.path.as_str()), (404, "src/x.ts"));
        assert_eq!(
            repo_reach::refusal_in("read_file", &json!({}), "timed out"),
            None
        );
    }
}
