use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::agent::provider::ModelProvider;
use crate::agent::{llm, provider};
use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, TokenUsage};
use crate::passes::repo_pick::{self, RepoPick};
use crate::WorkerState;

#[derive(Debug, Serialize, Deserialize)]
pub struct TriageResult {
    pub complexity: String,
    pub summary: String,
    pub branch_slug: String,
    pub clarity: String,
    pub questions: Vec<String>,
    /// What the ticket asks for, as the model read it. A triage saved before
    /// the field existed reads as a bug: the flow every run had then.
    #[serde(default)]
    pub intent: TicketIntent,
}

/// What a ticket asks for. Decides how the planner frames the work: a bug is
/// traced to its cause (in the code or in data), new work is planned as what
/// to build and what only a person can decide.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TicketIntent {
    /// Something that worked, or should work, is wrong.
    #[default]
    Bug,
    /// Something new to build, create or add.
    Feature,
    /// Upkeep with no new behaviour: a dependency bump, config, cleanup.
    Chore,
    /// A request for information, not a change.
    Question,
}

impl TicketIntent {
    /// Reads the model's value. Anything it can't name is a bug, so an
    /// unreadable answer keeps the root-cause flow.
    pub fn parse(s: &str) -> TicketIntent {
        match s.trim().to_ascii_lowercase().as_str() {
            "feature" | "new_feature" | "new feature" | "enhancement" | "improvement" | "story" => {
                TicketIntent::Feature
            }
            "chore" => TicketIntent::Chore,
            "question" => TicketIntent::Question,
            _ => TicketIntent::Bug,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            TicketIntent::Bug => "bug",
            TicketIntent::Feature => "feature",
            TicketIntent::Chore => "chore",
            TicketIntent::Question => "question",
        }
    }

    /// A bug: the only intent framed as "where is the fault".
    pub fn is_bug(self) -> bool {
        self == TicketIntent::Bug
    }
}

impl<'de> Deserialize<'de> for TicketIntent {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = Option::<String>::deserialize(d)?;
        Ok(s.as_deref().map(TicketIntent::parse).unwrap_or_default())
    }
}

pub async fn run(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
) -> Result<TriageResult, Box<dyn std::error::Error + Send + Sync>> {
    let system = "You are a ticket triage agent for a GitHub issue. \
                  Analyze the issue and classify it. Return only valid JSON.";

    // Give the classifier a glimpse of the actual codebase — complexity is
    // defined in file counts, which is unknowable from ticket text alone.
    // Top-level structure is cheap (one tree call) and materially grounds
    // the simple/medium/complex guess. Best-effort: skipped on any error.
    let tree_hint = match github
        .get_tree(&msg.repo_owner, &msg.repo_name, &msg.base_branch)
        .await
    {
        Ok(tree) => {
            let mut top_dirs: Vec<String> = tree
                .iter()
                .filter_map(|e| e.path.split('/').next().map(|s| s.to_string()))
                .collect();
            top_dirs.sort();
            top_dirs.dedup();
            top_dirs.truncate(40);
            if top_dirs.is_empty() {
                String::new()
            } else {
                format!(
                    "\n\nRepository top-level structure (for sizing the change):\n{}",
                    top_dirs.join(", ")
                )
            }
        }
        Err(_) => String::new(),
    };

    let has_images = !msg.image_attachments.is_empty();
    let image_hint = if has_images {
        "\n\nIMPORTANT: This ticket includes image attachments (screenshots, mockups, or designs) below. \
         Treat them as primary context — they may contain UI designs, error messages, architecture diagrams, \
         or visual specifications that fully describe what needs to be built. \
         A ticket with a clear title and descriptive images IS clear enough to implement, even if the text body is short or empty."
    } else {
        ""
    };

    // Answers people gave to an earlier run's questions are part of the
    // ticket.
    let body = format!(
        "{}{}",
        msg.body,
        common::run_questions::answers_note(&msg.answers)
    );
    let prompt = format!(
        r#"Analyze this GitHub issue and return a JSON classification.

## Issue
Repository: {owner}/{repo}
Number: #{number}
Title: {title}

Body:
{body}{image_hint}{tree_hint}

## Instructions
Return a JSON object with these fields:
- "complexity": "simple" (1-3 files), "medium" (4-10 files), "complex" (10+ files)
- "summary": one-line summary of what needs to be implemented
- "branch_slug": short kebab-case slug for the branch suffix (e.g., "add-retry-logic")
- "clarity": "clear" if you have enough info to implement, "needs_clarification" if not
- "questions": list of specific questions if clarity is "needs_clarification" (empty list if clear)
- "intent": what the ticket asks for, read from its meaning (not its wording or its labels):
  - "bug": something that already exists behaves wrongly or fails (an error, a crash, a wrong value, a regression, data that should show and doesn't)
  - "feature": something new to build, create or add (a new user, resource, endpoint, page, field, option, setting, job, integration or capability), including setup work that never existed before. A ticket that asks to add a setting, option, field, page or capability is a feature even when it is phrased as a complaint ("editors can't choose X", "users have no way to Y")
  - "chore": upkeep with no new behaviour (a dependency bump, a config value, a cleanup, a rename)
  - "question": asks for information or an investigation, not a change

Rules:
- If the issue is vague, ambiguous, or missing acceptance criteria, set clarity to "needs_clarification".
- If attached images clearly show what to build (e.g., a UI mockup, a design, an error to fix), that counts as sufficient context — set clarity to "clear".
- Return ONLY the JSON object, no other text."#,
        owner = msg.repo_owner,
        repo = msg.repo_name,
        number = msg.issue_number,
        title = msg.title,
        body = body,
        image_hint = image_hint,
        tree_hint = tree_hint,
    );

    let mut content_blocks = vec![serde_json::json!({"type": "text", "text": prompt})];
    for img in &msg.image_attachments {
        if let Some(b64) =
            super::download_image_as_base64(&state.s3, &state.config.bucket_name, &img.s3_key).await
        {
            content_blocks.push(serde_json::json!({
                "type": "image",
                "source": { "type": "base64", "media_type": img.media_type, "data": b64 }
            }));
        }
    }

    let mut messages = vec![("user".to_string(), content_blocks)];

    let model_id = provider.judgment_model_id();
    let response = provider::converse(
        state,
        provider,
        common::agent_policy::Agent::Planner,
        model_id,
        system,
        &mut messages,
        &[],
        &NoOpExecutor,
        usage,
        llm::ConverseOptions {
            max_turns: 1,
            max_tokens: 16384,
            deadline: None,
            effort: None,
        },
        None,
        None,
    )
    .await?;

    // Parse JSON from response. Tolerant extraction: take the outermost
    // {...} span, so a prose preamble or trailing commentary (which used to
    // hard-fail the whole run on serde error) doesn't matter.
    let raw = response.trim();
    let end = raw.rfind('}').map(|e| e + 1).unwrap_or(raw.len());
    // Prose preambles can contain '{' ("Analyzing {ticket}…") — try each
    // candidate start until one parses.
    let mut result: Option<TriageResult> = None;
    let mut search_from = 0usize;
    for _ in 0..5 {
        let Some(start) = raw[search_from..].find('{').map(|p| p + search_from) else {
            break;
        };
        if start >= end {
            break;
        }
        if let Ok(parsed) = serde_json::from_str::<TriageResult>(&raw[start..end]) {
            result = Some(parsed);
            break;
        }
        search_from = start + 1;
    }
    let result = result.ok_or_else(|| {
        format!(
            "Triage returned unparseable JSON: {}",
            common::truncate_str(raw, 200)
        )
    })?;
    let mut result = result;
    let read = result.intent;
    result.intent = settle_intent(read, &msg.title, &msg.body, msg.ticket_type.as_deref());
    if result.intent != read {
        info!(
            model = read.as_str(),
            settled = result.intent.as_str(),
            ticket_type = msg.ticket_type.as_deref().unwrap_or(""),
            "Triage intent settled from the ticket's type and wording"
        );
    }
    info!(complexity = %result.complexity, clarity = %result.clarity, intent = result.intent.as_str(), "Triage complete");
    Ok(result)
}

/// What the tracker's own type for a ticket says, when it says something.
fn intent_of_type(ticket_type: &str) -> Option<TicketIntent> {
    let t = ticket_type.trim().to_ascii_lowercase();
    let t = t
        .trim_start_matches("type:")
        .trim_start_matches("kind/")
        .trim();
    match t {
        "story" | "user story" | "feature" | "new feature" | "feature request" | "enhancement"
        | "improvement" | "epic" => Some(TicketIntent::Feature),
        "bug" | "defect" | "regression" | "incident" | "problem" => Some(TicketIntent::Bug),
        "chore" | "maintenance" | "tech debt" | "technical debt" => Some(TicketIntent::Chore),
        "question" | "spike" | "research" => Some(TicketIntent::Question),
        _ => None,
    }
}

/// Verbs that ask for something to be built.
const NEW_WORK_VERBS: &[&str] = &[
    "add",
    "adds",
    "adding",
    "create",
    "introduce",
    "implement",
    "build",
    "support",
    "enable",
    "allow",
    "let",
    "expose",
    "new",
];

/// Things a ticket asks to have built.
const NEW_WORK_NOUNS: &[&str] = &[
    "setting",
    "settings",
    "option",
    "options",
    "field",
    "fields",
    "page",
    "pages",
    "capability",
    "ability",
    "toggle",
    "control",
    "dropdown",
    "selector",
    "picker",
    "filter",
    "column",
    "endpoint",
    "button",
    "tab",
    "section",
    "variant",
    "mode",
    "preference",
    "config",
    "configuration",
    "integration",
    "report",
    "view",
    "menu",
    "screen",
    "block",
    "component",
    "widget",
    "flag",
    "size",
    "style",
];

/// Words that describe something broken rather than missing.
const DEFECT_WORDS: &[&str] = &[
    "crash",
    "crashes",
    "crashing",
    "error",
    "errors",
    "broken",
    "breaks",
    "bug",
    "regression",
    "regressed",
    "fails",
    "failing",
    "failed",
    "failure",
    "exception",
    "incorrect",
    "wrong",
    "500",
    "404",
    "timeout",
    "hangs",
    "stopped",
    "anymore",
    "longer",
    "duplicate",
    "duplicated",
];

fn lower_words(text: &str) -> Vec<String> {
    text.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

/// Whether a line asks for something new: a new-work verb with a thing to
/// build after it, and nothing that says an existing thing is broken.
fn line_asks_for_new_work(line: &str) -> bool {
    let words = lower_words(line);
    if words.iter().any(|w| DEFECT_WORDS.contains(&w.as_str())) {
        return false;
    }
    // "Allow admins to ...", "let editors ...", "enable users to ...": a
    // request for a capability on its own.
    if words
        .first()
        .is_some_and(|w| matches!(w.as_str(), "allow" | "let" | "enable"))
        && words.len() >= 3
    {
        return true;
    }
    words.iter().enumerate().any(|(i, w)| {
        NEW_WORK_VERBS.contains(&w.as_str())
            && words
                .iter()
                .skip(i + 1)
                .take(8)
                .any(|n| NEW_WORK_NOUNS.contains(&n.as_str()))
    })
}

/// The ticket's acceptance criteria lines, when it has a section for them.
fn acceptance_lines(body: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut inside = false;
    for line in body.lines() {
        let low = line.trim().to_ascii_lowercase();
        let heading = low.starts_with('#') || low.ends_with(':') || low.starts_with("**");
        if low.contains("acceptance criteria") || low.contains("definition of done") {
            inside = true;
            continue;
        }
        if inside && heading && !low.starts_with("- ") && !low.starts_with("* ") {
            if low
                .trim_matches(|c: char| !c.is_ascii_alphanumeric())
                .is_empty()
            {
                continue;
            }
            inside = false;
        }
        if inside && !low.is_empty() {
            out.push(line.trim());
        }
    }
    out
}

/// Whether the ticket's own words ask for new work: the title (the part a
/// person reads first, often "<complaint>: <what to add>") or its acceptance
/// criteria ("editors can choose ...", "a new X setting").
pub fn asks_for_new_work(title: &str, body: &str) -> bool {
    let title_defect = lower_words(title)
        .iter()
        .any(|w| DEFECT_WORDS.contains(&w.as_str()));
    // A title that says something is broken is a bug, whatever it asks
    // to add to fix it.
    if title_defect {
        return false;
    }
    if title
        .split([':', '-', '\u{2013}', '\u{2014}', '(', ')', ';'])
        .any(line_asks_for_new_work)
    {
        return true;
    }
    let criteria = acceptance_lines(body);
    let new_work = criteria
        .iter()
        .filter(|l| {
            line_asks_for_new_work(l) || {
                let w = lower_words(l);
                let can = w.windows(2).any(|p| {
                    p[0] == "can"
                        && matches!(
                            p[1].as_str(),
                            "choose" | "select" | "set" | "pick" | "configure" | "toggle"
                        )
                });
                can && !w.iter().any(|x| DEFECT_WORDS.contains(&x.as_str()))
            }
        })
        .count();
    new_work > 0 && new_work * 2 >= criteria.len()
}

/// The ticket's intent, from the model's read and the structured inputs the
/// ticket has: the tracker's own type, then the title's verbs and the
/// acceptance criteria. A ticket that asks to add a setting, option, field,
/// page or capability is new work even when it reads as a complaint; a
/// question or a chore the model named stays what it is.
pub fn settle_intent(
    model: TicketIntent,
    title: &str,
    body: &str,
    ticket_type: Option<&str>,
) -> TicketIntent {
    let typed = ticket_type.and_then(intent_of_type);
    match (model, typed) {
        // The model read new work but the tracker says bug: the person
        // filing it called it broken, and the text has to show otherwise.
        (TicketIntent::Feature, Some(TicketIntent::Bug)) if !asks_for_new_work(title, body) => {
            TicketIntent::Bug
        }
        (TicketIntent::Bug, Some(TicketIntent::Feature)) => TicketIntent::Feature,
        (TicketIntent::Bug, Some(TicketIntent::Bug)) => TicketIntent::Bug,
        (TicketIntent::Bug, _) if asks_for_new_work(title, body) => TicketIntent::Feature,
        (m, _) => m,
    }
}

/// The triage of a run a person's machine plans: what the ticket says of
/// itself, with no model. The planner there sizes the work and reads what the
/// ticket means (`plan_here::BEFORE_PLANNING`).
pub fn by_rule(msg: &TicketMessage) -> TriageResult {
    let first = if asks_for_new_work(&msg.title, &msg.body) {
        TicketIntent::Feature
    } else {
        TicketIntent::Bug
    };
    TriageResult {
        complexity: "medium".into(),
        summary: msg.title.trim().to_string(),
        branch_slug: common::git_conventions::slug(&msg.title),
        clarity: "clear".into(),
        questions: Vec::new(),
        intent: match msg.ticket_type.as_deref().and_then(intent_of_type) {
            Some(typed) if first != TicketIntent::Feature => typed,
            _ => settle_intent(first, &msg.title, &msg.body, msg.ticket_type.as_deref()),
        },
    }
}

/// The intent a machine's plan is held to. [`by_rule`] calls a ticket a bug
/// when nothing in it says what it is; the planner read it, so its plan's
/// own basis settles that case. A tracker's type, or words that say
/// something is broken, stand.
pub fn as_planned(read: TicketIntent, msg: &TicketMessage, basis: &str) -> TicketIntent {
    let typed = msg.ticket_type.as_deref().and_then(intent_of_type);
    let says_broken = lower_words(&format!("{} {}", msg.title, msg.body))
        .iter()
        .any(|w| DEFECT_WORDS.contains(&w.as_str()));
    if read == TicketIntent::Bug && typed.is_none() && !says_broken && basis == "feature" {
        return TicketIntent::Feature;
    }
    read
}

/// No-op tool executor for passes that don't need tools.
pub(crate) struct NoOpExecutor;

#[async_trait::async_trait]
impl llm::ToolExecutor for NoOpExecutor {
    async fn execute(
        &self,
        name: &str,
        _input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        Err(format!("No tools available in triage pass (called: {name})").into())
    }
}

/// Extract distinctive, code-like identifiers from a ticket that are likely to
/// appear verbatim in the target repo's source: filenames, kebab-case tokens
/// (`tracking-tighter`), camelCase (`letterSpacing`), PascalCase (`ClassRow`),
/// and snake_case. These ground repo selection in WHERE the relevant code
/// actually lives — repo descriptions alone mis-route generic tickets (a
/// "Tailwind tracking-tighter" change has no repo hint in its prose).
///
/// Most-distinctive patterns first; capped so the caller bounds its searches.
pub(crate) fn extract_ticket_search_terms(title: &str, body: &str) -> Vec<String> {
    use regex::Regex;
    let text = format!("{title}\n{body}");
    let patterns = [
        // filenames with a code-ish extension
        r"[A-Za-z0-9_.-]+\.(?:tsx?|jsx?|mjs|cjs|css|scss|less|json|rs|py|go|rb|java|kt|ya?ml|toml|graphql|prisma|sql)\b",
        // kebab-case (tracking-tighter, letter-spacing)
        r"\b[a-z][a-z0-9]*(?:-[a-z0-9]+)+\b",
        // camelCase (letterSpacing, mapCartRow)
        r"\b[a-z][a-z0-9]*(?:[A-Z][a-z0-9]+)+\b",
        // PascalCase (CartRow, PriceCard)
        r"\b[A-Z][a-z0-9]+(?:[A-Z][a-z0-9]+)+\b",
        // snake_case (gift_card_balance)
        r"\b[a-z][a-z0-9]*(?:_[a-z0-9]+)+\b",
    ];
    // Hyphenated English that is not a code identifier — harmless to search but
    // wastes a slot, so drop the obvious ones.
    const STOP: &[&str] = &[
        "step-by-step",
        "out-of-scope",
        "opt-in",
        "opt-out",
        "day-to-day",
        "up-to-date",
        "e-g",
        "what-why",
    ];
    let mut seen = std::collections::HashSet::new();
    let mut terms = Vec::new();
    for pat in patterns {
        let Ok(re) = Regex::new(pat) else { continue };
        for m in re.find_iter(&text) {
            let t = m
                .as_str()
                .trim_matches(|c: char| c == '.' || c == '-' || c == '_');
            if t.len() < 4 {
                continue;
            }
            let key = t.to_lowercase();
            if STOP.contains(&key.as_str()) {
                continue;
            }
            if seen.insert(key) {
                terms.push(t.to_string());
            }
        }
    }
    terms.truncate(6);
    terms
}

/// What is known about a ticket's possible repositories before anything is
/// judged: read from GitHub and the team's settings, with no model.
pub(crate) struct RepoFacts {
    /// The pick code alone can make: one repository's code holds the ticket's
    /// identifiers and no other's does.
    pub picked: Option<(String, String)>,
    /// Each repository with how many of the identifiers its code holds, and
    /// in how many files. Empty when the search said nothing.
    pub scores: Vec<(String, usize, usize)>,
    list: String,
    evidence: String,
    roles: String,
    instructions: String,
    disabled: String,
}

impl RepoFacts {
    /// Everything a planner needs to say which repository the work is in.
    pub fn for_planner(&self) -> String {
        format!(
            "### Repositories turned on for runs\n{}\n{}{}{}{}",
            self.list, self.evidence, self.roles, self.instructions, self.disabled
        )
    }
}

/// Reads [`RepoFacts`]: the repositories' descriptions, where the ticket's
/// identifiers appear in their code, the roles people gave them, the team's
/// instructions and what isn't turned on.
pub(crate) async fn repo_facts(
    state: &WorkerState,
    msg: &TicketMessage,
    repos: &[String],
    disabled: &[String],
    github: &GitHubClient,
) -> RepoFacts {
    // Enrich repo list with language, description, and top-level directory from GitHub
    let mut repo_lines = Vec::new();
    for r in repos {
        if let Some((owner, name)) = r.split_once('/') {
            let (lang, desc) = github
                .get_repo_info(owner, name)
                .await
                .unwrap_or((None, None));
            let top_dirs = match github.list_directory(owner, name, "", "HEAD").await {
                Ok(entries) => entries
                    .iter()
                    .take(20)
                    .map(|e| e.name.clone())
                    .collect::<Vec<_>>()
                    .join(", "),
                Err(_) => String::new(),
            };
            let mut parts = Vec::new();
            if let Some(l) = lang {
                parts.push(format!("lang: {l}"));
            }
            if let Some(d) = desc {
                parts.push(d);
            }
            if !top_dirs.is_empty() {
                parts.push(format!("files: [{top_dirs}]"));
            }
            if parts.is_empty() {
                repo_lines.push(format!("- {r}"));
            } else {
                repo_lines.push(format!("- {r} — {}", parts.join(" · ")));
            }
        } else {
            repo_lines.push(format!("- {r}"));
        }
    }
    let repo_list = repo_lines.join("\n");

    // Ground the choice in CODE EVIDENCE: search each candidate repo for the
    // ticket's distinctive identifiers and see where they actually live. This is
    // what makes selection "smart" — descriptions mislead on generic tickets, but
    // the repo that literally contains `tracking-tighter` / `ClassRow` is almost
    // always the right one. `search_code` uses an in-memory snapshot (no rate
    // limit; large repos fall back to the Code Search API), so this is bounded.
    let search_terms = extract_ticket_search_terms(&msg.title, &msg.body);
    let probe_terms: Vec<String> = search_terms.iter().take(4).cloned().collect();
    let mut evidence_lines: Vec<String> = Vec::new();
    // (repo, distinct terms matched, total files matched)
    let mut repo_scores: Vec<(String, usize, usize)> = Vec::new();
    let mut picked: Option<(String, String)> = None;
    let mut searches_attempted = 0usize;
    let mut searches_failed = 0usize;
    // A ticket that may name a connected-but-disabled repo must reach the
    // model: code evidence in an ENABLED repo would otherwise short-circuit to
    // exactly the silent re-route this check exists to prevent.
    let ticket_text = format!("{}\n{}", msg.title, msg.body);
    let may_name_disabled = repo_pick::mentions_disabled_repo(&ticket_text, disabled);
    // Bound the fan-out: only probe when we have terms and a sane repo count.
    if !probe_terms.is_empty() && repos.len() <= 10 {
        for r in repos {
            let Some((owner, name)) = r.split_once('/') else {
                continue;
            };
            // Search the repo's DEFAULT branch. search_code snapshots by git ref,
            // and "HEAD" does NOT resolve for the snapshot's ref lookup (it 404s
            // and silently falls back to the rate-limited Code Search API), so
            // resolve the real branch first to stay on the fast, un-rate-limited
            // snapshot path.
            let branch = github
                .get_default_branch(owner, name)
                .await
                .unwrap_or_else(|_| "main".to_string());
            let mut matched: Vec<String> = Vec::new();
            let mut total_files = 0usize;
            for term in &probe_terms {
                searches_attempted += 1;
                match github.search_code(owner, name, &branch, term).await {
                    Ok(hits) => {
                        if !hits.is_empty() {
                            matched.push(format!("{term} ({})", hits.len()));
                            total_files += hits.len();
                        }
                    }
                    Err(e) => {
                        searches_failed += 1;
                        warn!(repo = %r, term = %term, error = %e, "code-evidence search failed");
                    }
                }
            }
            evidence_lines.push(if matched.is_empty() {
                format!("- {r} — no matches")
            } else {
                format!("- {r} — matched: {}", matched.join(", "))
            });
            repo_scores.push((r.clone(), matched.len(), total_files));
        }

        // If searches failed systemically (rate-limit / network), the "no
        // matches" lines are unreliable — drop the evidence rather than mislead
        // the picker or short-circuit on corrupted data.
        if searches_attempted > 0 && searches_failed * 2 >= searches_attempted {
            warn!(
                searches_attempted,
                searches_failed, "code-evidence unreliable — using descriptions only"
            );
            evidence_lines.clear();
            repo_scores.clear();
        }

        // Deterministic short-circuit ONLY on strong evidence: one repo uniquely
        // matched at least TWO distinct identifiers. A single generic token
        // matching one repo is too weak to bypass the LLM (it could be the very
        // mis-route we're preventing) — that case falls through to the LLM with
        // the evidence in hand.
        let max_terms = repo_scores.iter().map(|(_, m, _)| *m).max().unwrap_or(0);
        if max_terms >= 2 && !may_name_disabled {
            let leaders: Vec<&(String, usize, usize)> = repo_scores
                .iter()
                .filter(|(_, m, _)| *m == max_terms)
                .collect();
            if leaders.len() == 1 {
                let repo = leaders[0].0.clone();
                info!(
                    repo = %repo,
                    terms = ?probe_terms,
                    matched = max_terms,
                    files = leaders[0].2,
                    "Repo selected by code evidence (unique strong match)"
                );
                let why = format!(
                    "its code is the only one that contains the ticket's identifiers ({}).",
                    probe_terms.join(", ")
                );
                picked = Some((repo, why));
            }
        }
    }
    let evidence_section = if evidence_lines.is_empty() {
        String::new()
    } else {
        format!(
            "\n## Code evidence — where the ticket's identifiers actually appear\n{}\n\
             STRONGLY prefer the repo with concrete code matches above; fall back to \
             descriptions only when no repo matched.\n",
            evidence_lines.join("\n")
        )
    };

    // Human-assigned repo roles are the AUTHORITATIVE tiebreak for ambiguous
    // tickets (e.g. two frontends that both use Tailwind): the team designates
    // which repo owns each domain, so selection follows that instead of guessing
    // from auto-generated descriptions.
    let roles = crate::passes::plan::fetch_team_repo_roles(state, &msg.team_id).await;
    let roles_section = {
        let mut lines: Vec<String> = repos
            .iter()
            .filter_map(|r| roles.get(r).map(|role| format!("- {r} to {role}")))
            .collect();
        lines.sort();
        if lines.is_empty() {
            String::new()
        } else {
            format!(
                "\n## Repo roles (human-assigned — AUTHORITATIVE)\n{}\n\
                 Meanings: web=primary web frontend, backend=primary API/backend, \
                 mobile=mobile app, cms=content/CMS, infra=infrastructure, data=data/ETL.\n\
                 These roles OVERRIDE repo descriptions and incidental code matches — a human set \
                 them to resolve exactly the cases where several repos could match. Classify the \
                 ticket's domain and pick the repo whose role matches it, unless the ticket \
                 explicitly names a different repo.\n",
                lines.join("\n")
            )
        }
    };

    let disabled_section = if disabled.is_empty() {
        String::new()
    } else {
        let list: Vec<String> = disabled.iter().take(25).map(|r| format!("- {r}")).collect();
        format!(
            "\n## Connected repos that are NOT turned on for runs\n{}\n\
             You cannot pick these. If the ticket says its work belongs in one of them (names it \
             as the repo to change), do NOT pick a different repo: put `NOT_ENABLED: owner/name` \
             on the last line instead. A passing mention that isn't where the change goes doesn't count.\n",
            list.join("\n")
        )
    };

    // The team's own instructions often say where work goes ("order
    // changes go in the API"); the picker reads them like a person would.
    let global_instructions = super::load_content(state, &msg.team_id, "INSTRUCTIONS#GLOBAL").await;
    let mut repo_instructions: Vec<(String, String)> = Vec::new();
    for r in repos.iter().take(25) {
        let text =
            super::load_content(state, &msg.team_id, &format!("INSTRUCTIONS#REPO#{r}")).await;
        repo_instructions.push((r.clone(), text));
    }
    let instructions_section = team_instructions_section(&global_instructions, &repo_instructions);

    RepoFacts {
        picked,
        scores: repo_scores,
        list: repo_list,
        evidence: evidence_section,
        roles: roles_section,
        instructions: instructions_section,
        disabled: disabled_section,
    }
}

/// Select the best repo for a Jira ticket when no explicit project→repo mapping
/// exists. Grounds the choice in CODE EVIDENCE — searches each candidate repo for
/// the ticket's identifiers (`extract_ticket_search_terms`) and short-circuits to
/// a uniquely-matching repo; otherwise asks the LLM with that evidence in hand,
/// falling back to repo descriptions only when nothing matched.
pub async fn select_repo(
    state: &WorkerState,
    msg: &TicketMessage,
    repos: &[String],
    disabled: &[String],
    github: &GitHubClient,
    provider: &ModelProvider,
    usage: &mut TokenUsage,
) -> Result<RepoPick, Box<dyn std::error::Error + Send + Sync>> {
    let system = "You are a repo-selection agent. Given a Jira ticket and a list of repositories \
                  with descriptions, pick the single best repository for implementation. \
                  Rules: \
                  1. Read the repository descriptions and languages carefully — match the ticket to the repo that OWNS that feature area. \
                  2. Data/analytics/ETL/pipeline repos (e.g. airflow, dbt) are ONLY for data pipeline work, NOT for application features or API integrations. \
                  3. If the ticket mentions specific services, APIs, SDKs, or integrations (e.g. a payments provider, a member-management API, billing), pick the repo that implements or calls those services — typically an API/backend repo, not a data repo. \
                  4. Terraform/infrastructure repos are ONLY for infra changes (IAM, networking, deployment config). \
                  5. When unsure, prefer application/API repos over data or infrastructure repos. \
                  6. If the ticket says its work belongs in a repo listed as NOT turned on for runs, never substitute another repo — answer NOT_ENABLED: owner/name. \
                  Think step by step: (1) what is this ticket about, (2) which repo owns that area, (3) return ONLY the repo in owner/name format.";

    let facts = repo_facts(state, msg, repos, disabled, github).await;
    if let Some((repo, why)) = facts.picked {
        return Ok(RepoPick::Repo { repo, why });
    }
    let RepoFacts {
        list: repo_list,
        evidence: evidence_section,
        roles: roles_section,
        instructions: instructions_section,
        disabled: disabled_section,
        ..
    } = facts;

    let global_agents = super::load_content(state, &msg.team_id, "AGENTS#GLOBAL").await;

    let context_section = if global_agents.is_empty() {
        String::new()
    } else {
        format!("\n## Repository context\n{global_agents}\n")
    };

    let prompt = format!(
        r#"Pick the best repository for this Jira ticket.

## Ticket
Key: {ticket_id}
Title: {title}

Description:
{body}
{context_section}
## Available repositories
{repo_list}
{evidence_section}{roles_section}{instructions_section}{disabled_section}
Think step by step:
1. What is this ticket about, and what DOMAIN is it — web/frontend, backend/API, mobile, cms, infra, or data? (one sentence)
2. If the team's instructions say where this kind of work goes, follow them. Otherwise, if a repo has a ROLE matching that domain (see Repo roles), pick it — roles are authoritative and override descriptions. Otherwise weigh the CODE EVIDENCE (which repo actually contains the ticket's identifiers) ABOVE the repo descriptions.
3. Why is it NOT any of the other repos?

Then on the LAST line, return ONLY the repository in `owner/name` format (or `NOT_ENABLED: owner/name` when the ticket belongs in a repo that isn't turned on)."#,
        ticket_id = msg.ticket_id,
        title = msg.title,
        body = msg.body,
    );

    let mut content_blocks = vec![serde_json::json!({"type": "text", "text": prompt})];
    for img in &msg.image_attachments {
        if let Some(b64) =
            super::download_image_as_base64(&state.s3, &state.config.bucket_name, &img.s3_key).await
        {
            content_blocks.push(serde_json::json!({
                "type": "image",
                "source": { "type": "base64", "media_type": img.media_type, "data": b64 }
            }));
        }
    }

    let mut messages = vec![("user".to_string(), content_blocks)];

    let model_id = provider.judgment_model_id();
    let response = provider::converse(
        state,
        provider,
        common::agent_policy::Agent::Planner,
        model_id,
        system,
        &mut messages,
        &[],
        &NoOpExecutor,
        usage,
        llm::ConverseOptions {
            max_turns: 1,
            // The prompt asks for step-by-step reasoning THEN the answer on
            // the last line — 512 tokens routinely cut the completion before
            // the answer line existed, and the mid-sentence fragment fell
            // through to the repos[0] fallback.
            max_tokens: 8192,
            deadline: None,
            effort: Some(common::stop_judge::JUDGMENT_EFFORT),
        },
        None,
        None,
    )
    .await?;

    info!(response = %response.trim(), "Triage repo selection reasoning");

    if let Some(named) = repo_pick::parse_not_enabled_answer(&response, disabled) {
        info!(repo = %named, "Ticket belongs in a repo that isn't turned on for runs");
        return Ok(RepoPick::NotEnabled(named));
    }

    if let Some(repo) = extract_repo_choice(&response, repos) {
        info!(repo = %repo, "Repo selected for Jira ticket");
        let why = pick_reason(&response);
        return Ok(RepoPick::Repo { repo, why });
    }

    // Fall back to first repo — should now be rare (truncation fixed and the
    // parser scans every line); the progress notes make it visible upstream.
    info!(fallback = %repos[0], "LLM pick not in list, falling back");
    Ok(RepoPick::Repo {
        repo: repos[0].clone(),
        why: "the repo picker gave no usable answer, so the first enabled repo was used."
            .to_string(),
    })
}

/// The model's reasoning minus its final answer line, flattened and capped,
/// so a no-changes comment can say why this repo was chosen.
fn pick_reason(response: &str) -> String {
    let mut lines: Vec<&str> = response
        .trim()
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    lines.pop();
    // Cut at a word ("fits the Next.js compon…" was cut mid-word).
    common::rendered::clip(&lines.join(" "), 400)
}

/// Scan the response from the LAST line upward for a line that names one of
/// the team's repos. Tolerates markdown wrapping, punctuation, and prose
/// around the `owner/name` token.
fn extract_repo_choice(response: &str, repos: &[String]) -> Option<String> {
    for line in response.trim().lines().rev() {
        let cleaned = line.trim().trim_matches(['`', '*', '_', '"', '\'', '.']);
        if cleaned.is_empty() {
            continue;
        }
        // Exact / case-insensitive line match first
        for repo in repos {
            if repo.eq_ignore_ascii_case(cleaned) {
                return Some(repo.clone());
            }
        }
        // Then substring: "SWITCH to owner/name" / "Answer: owner/name".
        // Longest name wins (Org/app must not shadow Org/app-web) and
        // negated mentions ("not Org/mobile") don't count.
        let lower = cleaned.to_ascii_lowercase();
        if lower.contains(" not ") || lower.contains("n't ") {
            continue;
        }
        let mut candidates: Vec<&String> = repos.iter().collect();
        candidates.sort_by_key(|r| std::cmp::Reverse(r.len()));
        for repo in candidates {
            if lower.contains(&repo.to_ascii_lowercase()) {
                return Some(repo.clone());
            }
        }
    }
    None
}

/// The picker's section for the team's own instructions: the team-wide
/// ones, then each candidate repo's. Empty when there are none.
fn team_instructions_section(global: &str, per_repo: &[(String, String)]) -> String {
    let mut parts: Vec<String> = Vec::new();
    if !global.trim().is_empty() {
        parts.push(format!(
            "Team-wide:\n{}",
            common::truncate_str(global.trim(), 4000)
        ));
    }
    for (repo, text) in per_repo {
        if !text.trim().is_empty() {
            parts.push(format!(
                "For {repo}:\n{}",
                common::truncate_str(text.trim(), 2000)
            ));
        }
    }
    if parts.is_empty() {
        return String::new();
    }
    format!(
        "\n## Your team's instructions (written by people, AUTHORITATIVE on where work goes)\n{}\n\
         When these say which repo owns this kind of work, pick that repo unless the ticket \
         explicitly names a different one.\n",
        parts.join("\n\n")
    )
}

#[cfg(test)]
mod tests {
    use super::{
        extract_repo_choice, extract_ticket_search_terms, pick_reason, team_instructions_section,
    };

    #[test]
    fn the_picker_reads_the_teams_instructions() {
        assert_eq!(
            team_instructions_section(" ", &[("a/b".into(), "".into())]),
            ""
        );
        let s = team_instructions_section(
            "Order changes go in acme/api.",
            &[
                ("acme/api".into(), "Owns orders.".into()),
                ("acme/web".into(), " ".into()),
            ],
        );
        assert!(s.contains("Order changes go in acme/api."), "{s}");
        assert!(s.contains("For acme/api:\nOwns orders."), "{s}");
        assert!(!s.contains("acme/web"), "{s}");
    }

    #[test]
    fn pick_reason_drops_the_answer_line() {
        let r = "1. Billing endpoint change.\n2. Acme/api owns billing.\n\nAcme/api";
        let why = pick_reason(r);
        assert!(why.contains("owns billing"), "{why}");
        assert!(!why.ends_with("Acme/api"), "{why}");
    }

    #[test]
    fn extracts_distinctive_identifiers() {
        // The Tailwind token ticket that mis-routed. The kebab tokens
        // are the signal that would find the repo containing them.
        let terms = extract_ticket_search_terms(
            "Override Tailwind \"tighter\" letter-spacing token",
            "Override the token so tracking-tighter renders at -.0333em everywhere, \
             not the default -0.05em. Other letter-spacing tokens unchanged.",
        );
        assert!(
            terms.iter().any(|t| t == "tracking-tighter"),
            "got {terms:?}"
        );
        assert!(terms.iter().any(|t| t == "letter-spacing"), "got {terms:?}");

        // PascalCase component names are the signal.
        let terms = extract_ticket_search_terms(
            "render ClassRow tags as styled badges to match GroupCard",
            "Style the tags in ClassRow to match the badges in GroupCard.",
        );
        assert!(terms.iter().any(|t| t == "ClassRow"), "got {terms:?}");
        assert!(terms.iter().any(|t| t == "GroupCard"), "got {terms:?}");

        // A prose-only ticket yields no code identifiers (falls back to the LLM).
        let terms = extract_ticket_search_terms(
            "Improve the checkout experience",
            "Users are confused by the flow. Make it clearer and faster.",
        );
        assert!(terms.is_empty(), "expected no code terms, got {terms:?}");
    }

    #[test]
    fn repo_choice_parsing() {
        let repos = vec!["Org/web-app".to_string(), "Org/mobile".to_string()];
        // Plain last line
        assert_eq!(
            extract_repo_choice("reasoning...\nOrg/web-app", &repos).as_deref(),
            Some("Org/web-app")
        );
        // Markdown + prose wrapping
        assert_eq!(
            extract_repo_choice("1. thinking\n2. more\nAnswer: **Org/mobile**.", &repos).as_deref(),
            Some("Org/mobile")
        );
        // Truncated mid-reasoning but an earlier line names the repo
        assert_eq!(
            extract_repo_choice(
                "The ticket belongs to Org/web-app because the pages",
                &repos
            )
            .as_deref(),
            Some("Org/web-app")
        );
        // Nothing matches
        assert_eq!(extract_repo_choice("no idea", &repos), None);
        // Case-insensitive
        assert_eq!(
            extract_repo_choice("org/WEB-APP", &repos).as_deref(),
            Some("Org/web-app")
        );
    }
}

#[cfg(test)]
mod intent_tests {
    use super::{asks_for_new_work, settle_intent, TicketIntent, TriageResult};

    #[test]
    fn a_setting_asked_for_as_a_complaint_is_new_work() {
        // The live case: a complaint, then what to add, with a Story type
        // or with none at all.
        let title = "Editors can't choose a block's title size: add a Heading Size setting \
                     (Small / Large) to the author page blocks";
        let body = "Part 4 of 4.\n\nAcceptance criteria:\n- Editors can choose Small or Large \
                    for each block's heading\n- The site renders the chosen size";
        assert!(asks_for_new_work(title, body));
        for t in [None, Some("Story"), Some("Task")] {
            assert_eq!(
                settle_intent(TicketIntent::Bug, title, body, t),
                TicketIntent::Feature,
                "{t:?}"
            );
        }
    }

    #[test]
    fn varied_new_work_phrasings_are_features() {
        for (title, body) in [
            ("Allow admins to set a default timezone", ""),
            ("Support a dark mode option in settings", ""),
            ("Create a new page for author events", ""),
            ("Add an export button to the reports view", ""),
            ("Users have no way to filter orders by date: add a date filter", ""),
            (
                "Users can't export reports to CSV",
                "## Acceptance criteria\n- Users can select CSV in the export menu\n- The file downloads",
            ),
        ] {
            assert_eq!(
                settle_intent(TicketIntent::Bug, title, body, None),
                TicketIntent::Feature,
                "{title}"
            );
        }
    }

    #[test]
    fn real_bugs_stay_bugs() {
        for (title, body, t) in [
            ("Add a null check so checkout stops crashing", "", None),
            ("Login button doesn't work on Safari", "", None),
            ("Price field shows the wrong currency", "", None),
            ("Shipping rates are missing on the cart page", "", None),
            (
                "The new settings page throws an error on save",
                "## Acceptance criteria\n- Saving works without an error",
                None,
            ),
            ("Header overlaps the menu on mobile", "", Some("Bug")),
            ("Search fails: add a missing index field", "", None),
        ] {
            assert_eq!(
                settle_intent(TicketIntent::Bug, title, body, t),
                TicketIntent::Bug,
                "{title}"
            );
        }
        // A tracker that calls it a bug wins over a model that read new
        // work, unless the text plainly asks for something new.
        assert_eq!(
            settle_intent(
                TicketIntent::Feature,
                "Totals are off by one",
                "",
                Some("Bug")
            ),
            TicketIntent::Bug
        );
        assert_eq!(
            settle_intent(
                TicketIntent::Feature,
                "Add a page size option to the table",
                "",
                Some("Bug")
            ),
            TicketIntent::Feature
        );
        // Chores and questions stay what the model read.
        assert_eq!(
            settle_intent(TicketIntent::Chore, "Bump the SDK", "", Some("Story")),
            TicketIntent::Chore
        );
        assert_eq!(
            settle_intent(TicketIntent::Bug, "Totals are off", "", Some("Story")),
            TicketIntent::Feature
        );
    }

    #[test]
    fn the_models_intent_is_read_and_anything_else_is_a_bug() {
        let r: TriageResult = serde_json::from_str(
            r#"{"complexity":"simple","summary":"s","branch_slug":"b","clarity":"clear","questions":[],"intent":"Feature"}"#,
        )
        .unwrap();
        assert_eq!(r.intent, TicketIntent::Feature);
        // A triage saved before the field existed keeps the bug flow.
        let old: TriageResult = serde_json::from_str(
            r#"{"complexity":"simple","summary":"s","branch_slug":"b","clarity":"clear","questions":[]}"#,
        )
        .unwrap();
        assert_eq!(old.intent, TicketIntent::Bug);
        assert_eq!(TicketIntent::parse("chore"), TicketIntent::Chore);
        assert_eq!(TicketIntent::parse("question"), TicketIntent::Question);
        assert_eq!(TicketIntent::parse("enhancement"), TicketIntent::Feature);
        assert_eq!(TicketIntent::parse("something else"), TicketIntent::Bug);
        assert!(!TicketIntent::Feature.is_bug());
        let json = serde_json::to_string(&r).unwrap();
        assert!(json.contains("\"intent\":\"feature\""), "{json}");
    }

    /// A ticket that says nothing of its kind is what the machine's plan
    /// found it to be; a type or a defect in its words stands.
    #[test]
    fn a_machines_plan_settles_a_kind_the_ticket_doesnt_say() {
        use super::{as_planned, by_rule, TicketMessage};
        let ticket = |title: &str, kind: Option<&str>| TicketMessage {
            title: title.into(),
            ticket_type: kind.map(str::to_string),
            ..Default::default()
        };
        let quiet = ticket("Add the gift note to the cart summary", None);
        assert_eq!(by_rule(&quiet).intent, TicketIntent::Bug);
        let read = |m: &TicketMessage, basis: &str| as_planned(by_rule(m).intent, m, basis);
        assert_eq!(read(&quiet, "feature"), TicketIntent::Feature);
        assert_eq!(read(&quiet, "code"), TicketIntent::Bug);
        let typed = ticket("Add the gift note to the cart summary", Some("Bug"));
        assert_eq!(read(&typed, "feature"), TicketIntent::Bug);
        let broken = ticket("The gift note is wrong in the cart summary", None);
        assert_eq!(read(&broken, "feature"), TicketIntent::Bug);
    }
}
