//! Rules people state for CoderHelm, kept with the team's instructions.
//!
//! A team never pastes rules into a settings box: CoderHelm captures them
//! where people say them, and keeps each one as an item of the team's
//! instructions (`pk` = team, `sk` = `INSTRUCTIONS#RULE#<id>`, the same
//! table as `INSTRUCTIONS#GLOBAL` and `INSTRUCTIONS#REPO#<repo>`):
//!
//! - **Chat**: a message that states a standing rule ("CoderHelm should
//!   always ...", "from now on ...", a pasted list of rules) is split into
//!   items, each scoped to the repositories it names ([`from_chat`]), shown
//!   under the answer, and saved on one confirm. No model call beyond Chat's
//!   own.
//! - **MCP**: `add_team_rules`, `list_team_rules` and `remove_team_rule`,
//!   through the same routes and permissions as the Instructions page.
//! - **Reviews**: a person's comment on CoderHelm's pull request that states
//!   a general rule ([`from_review`]) is proposed, never kept by itself;
//!   someone keeps it with one click.
//!
//! Every agent reads them where it reads the team's instructions: the
//! team-wide ones after `INSTRUCTIONS#GLOBAL`, a repository's after its
//! `INSTRUCTIONS#REPO#` text ([`with_rules`]).

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

pub type Item = HashMap<String, AttributeValue>;

/// The sort key prefix of a rule.
pub const SK_PREFIX: &str = "INSTRUCTIONS#RULE#";
/// Longest rule kept.
pub const MAX_RULE_CHARS: usize = 600;
/// Most rules one save (or one Chat message) carries.
pub const MAX_PER_SAVE: usize = 30;
/// Most rules a team keeps.
pub const MAX_RULES: usize = 300;

/// Kept: every agent reads it.
pub const KEPT: &str = "kept";
/// Proposed from a review comment: shown to people, read by no agent.
pub const PROPOSED: &str = "proposed";
/// A proposal someone said is not a rule: never proposed again.
pub const DISMISSED: &str = "dismissed";

/// Where a rule was stated.
pub mod kind {
    pub const CHAT: &str = "chat";
    pub const MCP: &str = "mcp";
    pub const REVIEW: &str = "review";
    pub const SETTINGS: &str = "settings";
    pub const ALL: [&str; 4] = [CHAT, MCP, REVIEW, SETTINGS];
}

/// Who stated a rule, where, and the link back to it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    /// [`kind`].
    pub kind: String,
    /// The person: a name or email, or a GitHub login for a review.
    #[serde(default)]
    pub by: String,
    /// Where, in words: `Chat`, `acme/web#12`, the app's name.
    #[serde(default)]
    pub place: String,
    /// A link back to where it was said (a dashboard path or a URL).
    #[serde(default)]
    pub link: String,
    /// The run whose pull request the comment was on.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

/// One rule.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamRule {
    pub id: String,
    pub text: String,
    /// The repositories it holds in (`owner/name`); empty for every one.
    #[serde(default)]
    pub repos: Vec<String>,
    /// When it applies: what a change must do for the rule to say anything
    /// about it, set when the rule is learned ([`scope_of`]). Empty: the
    /// rule's own subject is its scope. Either way a change that does none
    /// of it gets nothing from the rule ([`SCOPE_RULE`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub applies_when: String,
    /// [`KEPT`], [`PROPOSED`] or [`DISMISSED`].
    pub status: String,
    pub source: Source,
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
    /// Who last edited or kept it.
    #[serde(default)]
    pub updated_by: String,
}

impl TeamRule {
    pub fn kept(&self) -> bool {
        self.status == KEPT
    }

    /// It holds in `repo` (or, for `None`, in every repository).
    pub fn holds_in(&self, repo: Option<&str>) -> bool {
        match repo {
            None => self.repos.is_empty(),
            Some(r) => self.repos.iter().any(|x| x.eq_ignore_ascii_case(r)),
        }
    }
}

/// A rule's sort key.
pub fn sk(id: &str) -> String {
    format!("{SK_PREFIX}{id}")
}

/// A new rule id.
pub fn new_id() -> String {
    ulid::Ulid::new().to_string().to_ascii_lowercase()
}

/// The id of the proposal one review comment makes: the same comment never
/// proposes twice.
pub fn review_id(repo: &str, pr: u64, comment: u64) -> String {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(format!("{repo}#{pr}#{comment}").as_bytes());
    let h: String = d.iter().take(10).map(|b| format!("{b:02x}")).collect();
    format!("rv-{h}")
}

/// The item a rule is kept as.
pub fn to_item(team_id: &str, r: &TeamRule) -> Item {
    let s = |v: &str| AttributeValue::S(v.to_string());
    HashMap::from([
        ("pk".to_string(), s(team_id)),
        ("sk".to_string(), s(&sk(&r.id))),
        ("status".to_string(), s(&r.status)),
        (
            "data".to_string(),
            s(&serde_json::to_string(r).unwrap_or_default()),
        ),
        ("updated_at".to_string(), s(&r.updated_at)),
    ])
}

/// The rule an item holds, if it is one.
pub fn from_item(item: &Item) -> Option<TeamRule> {
    let sk = item.get("sk")?.as_s().ok()?;
    let id = sk.strip_prefix(SK_PREFIX)?;
    let data = item.get("data")?.as_s().ok()?;
    let mut r: TeamRule = serde_json::from_str(data).ok()?;
    r.id = id.to_string();
    Some(r)
}

/// Every rule of the team (kept, proposed and dismissed), oldest first.
pub async fn load(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team_id: &str,
) -> Result<Vec<TeamRule>, String> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let r = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.to_string()))
            .expression_attribute_values(":p", AttributeValue::S(SK_PREFIX.to_string()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(&e)))?;
        out.extend(r.items().iter().filter_map(from_item));
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    out.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));
    Ok(out)
}

/// Writes one rule. `only_new`: refused when the id is already kept (a
/// review comment proposes once).
pub async fn put(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team_id: &str,
    r: &TeamRule,
    only_new: bool,
) -> Result<bool, String> {
    let mut req = dynamo
        .put_item()
        .table_name(table)
        .set_item(Some(to_item(team_id, r)));
    if only_new {
        req = req.condition_expression("attribute_not_exists(sk)");
    }
    match req.send().await {
        Ok(_) => Ok(true),
        Err(e)
            if e.as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception()) =>
        {
            Ok(false)
        }
        Err(e) => Err(format!(
            "{}",
            aws_sdk_dynamodb::error::DisplayErrorContext(&e)
        )),
    }
}

/// The text a rule is compared by: lower case, words only.
fn norm(s: &str) -> String {
    s.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// A kept or proposed rule that already says `text` for the same scope.
pub fn same_as<'a>(text: &str, repos: &[String], kept: &'a [TeamRule]) -> Option<&'a TeamRule> {
    let n = norm(text);
    let mut want: Vec<String> = repos.iter().map(|r| r.to_ascii_lowercase()).collect();
    want.sort();
    kept.iter().find(|r| {
        r.status != DISMISSED && norm(&r.text) == n && {
            let mut have: Vec<String> = r.repos.iter().map(|x| x.to_ascii_lowercase()).collect();
            have.sort();
            have == want
        }
    })
}

/// A rule's text as kept: one line, trimmed, at most [`MAX_RULE_CHARS`].
pub fn clean(text: &str) -> String {
    let one = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let one = strip_marker(&one).trim().to_string();
    crate::truncate_str(&one, MAX_RULE_CHARS).trim().to_string()
}

// ── When a rule applies ────────────────────────────────────────────────────

/// What every agent reading the team's rules is told about their scope: a
/// rule is about one kind of change, and says nothing about any other.
pub const SCOPE_RULE: &str = "Each rule applies only to a change that does what the rule is \
     about (its \"applies when\", or the rule's own subject). Decide that from the diff first: \
     when the change does none of it, the rule raises nothing, and a rule never blocks a change \
     outside its scope.";

/// Words that open the condition a rule holds under.
const WHEN_WORDS: &[&str] = &[
    "whenever",
    "when",
    "if",
    "before",
    "after",
    "for any",
    "for every",
    "for each",
];

/// The scope a rule states, set when the rule is learned: the condition it
/// names ("When a ticket names a record to hide, ..." gives "a ticket names
/// a record to hide"; "Use the shared client for calls to the billing API"
/// gives "calls to the billing API"). Empty when the rule names none: its
/// own subject is then its scope.
pub fn scope_of(text: &str) -> String {
    let t = text.trim();
    let lower = t.to_ascii_lowercase();
    let ends = |rest: &str| -> String {
        let cut = rest
            .find([',', ';', ':', '.'])
            .or_else(|| rest.to_ascii_lowercase().find(" then "))
            .unwrap_or(rest.len());
        rest[..cut].trim().to_string()
    };
    // "When X, do Y": the clause before the first comma.
    for w in WHEN_WORDS {
        if lower.starts_with(&format!("{w} ")) {
            let c = ends(&t[w.len() + 1..]);
            if c.split_whitespace().count() >= 2 {
                return c;
            }
        }
    }
    // "Do Y when X" / "Do Y for calls to X": the clause after the word.
    for w in WHEN_WORDS
        .iter()
        .chain(["for calls to", "in files", "on pages"].iter())
    {
        if let Some(at) = lower.find(&format!(" {w} ")) {
            let start = if w.starts_with("for calls")
                || w.starts_with("in files")
                || w.starts_with("on pages")
            {
                at + 1
            } else {
                at + w.len() + 2
            };
            let c = ends(&t[start..]);
            if c.split_whitespace().count() >= 2 {
                return c;
            }
        }
    }
    String::new()
}

/// A rule as an agent reads it: its text, and when it applies when it says.
fn line(r: &TeamRule) -> String {
    let scope = if r.applies_when.trim().is_empty() {
        scope_of(&r.text)
    } else {
        r.applies_when.trim().to_string()
    };
    if scope.is_empty() {
        format!("- {}", r.text.trim())
    } else {
        format!("- {} (applies when: {scope})", r.text.trim())
    }
}

// ── What agents read ───────────────────────────────────────────────────────

/// The kept rules for one scope as instructions text: `None` for the
/// team-wide ones, `Some(repo)` for one repository's. Empty when none.
pub fn section(rules: &[TeamRule], repo: Option<&str>) -> String {
    let lines: Vec<String> = rules
        .iter()
        .filter(|r| r.kept() && r.holds_in(repo))
        .map(line)
        .collect();
    if lines.is_empty() {
        return String::new();
    }
    let head = match repo {
        None => "Rules your team stated for every repository".to_string(),
        Some(r) => format!("Rules your team stated for {r}"),
    };
    format!("{head}. {SCOPE_RULE}\n{}", lines.join("\n"))
}

/// An instructions text with the kept rules of its scope after it: `sk` is
/// `INSTRUCTIONS#GLOBAL` or `INSTRUCTIONS#REPO#<repo>`; any other key is
/// returned as it is.
pub fn with_rules(sk: &str, content: &str, rules: &[TeamRule]) -> String {
    let repo = if sk == "INSTRUCTIONS#GLOBAL" {
        None
    } else if let Some(r) = sk.strip_prefix("INSTRUCTIONS#REPO#") {
        Some(r)
    } else {
        return content.to_string();
    };
    let add = section(rules, repo);
    match (content.trim().is_empty(), add.is_empty()) {
        (_, true) => content.to_string(),
        (true, false) => add,
        (false, false) => format!("{}\n\n{add}", content.trim_end()),
    }
}

/// Whether an instructions key gets rules added to it.
pub fn adds_rules(sk: &str) -> bool {
    sk == "INSTRUCTIONS#GLOBAL" || sk.starts_with("INSTRUCTIONS#REPO#")
}

// ── Reading rules out of what people write ─────────────────────────────────

/// A rule found in what someone wrote, before it is kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    pub text: String,
    /// The repositories it names (`owner/name`); empty for every one.
    pub repos: Vec<String>,
    /// When it applies ([`scope_of`]); empty: its own subject.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub applies_when: String,
}

/// Words that make a statement hold from now on.
const STANDING: &[&str] = &[
    "from now on",
    "going forward",
    "in the future",
    "as a rule",
    "always",
    "never",
    "every time",
    "each time",
    "whenever",
    "by default",
    "in every",
    "for every",
];

/// Words that make a sentence say what to do.
const MODALS: &[&str] = &[
    " should ",
    " must ",
    " shall ",
    " needs to ",
    " need to ",
    " has to ",
    " have to ",
    " is to ",
    " are to ",
    " should not ",
    " must not ",
    " shouldn't ",
    " mustn't ",
];

/// Verbs a rule starts with when it is said as an order.
const IMPERATIVE: &[&str] = &[
    "always", "never", "only", "don't", "dont", "do", "no", "use", "avoid", "prefer", "keep",
    "put", "write", "add", "run", "test", "link", "exclude", "filter", "fix", "check", "make",
    "ensure", "follow", "read", "open", "plan", "include", "name", "ask", "mention", "leave",
    "place", "respect", "treat", "split", "skip", "remove", "hide", "show", "send", "tag", "label",
    "require", "describe", "explain", "commit", "push", "merge", "rebase", "update", "change",
    "move", "call", "log", "set", "stop", "start", "wait", "match", "pin",
];

/// Words that are not the order itself at the front of a sentence.
const LEADS: &[&str] = &[
    "please",
    "and",
    "also",
    "then",
    "so",
    "but",
    "coderhelm",
    "you",
    "we",
    "it",
    "just",
];

/// Removes a list marker (`- `, `* `, `• `, `1. `, `2) `) from a line.
fn strip_marker(line: &str) -> &str {
    let t = line.trim_start();
    for m in ["- ", "* ", "• ", "– ", "+ "] {
        if let Some(r) = t.strip_prefix(m) {
            return r.trim_start();
        }
    }
    let digits = t.chars().take_while(|c| c.is_ascii_digit()).count();
    if digits > 0 && digits <= 3 {
        let rest = &t[digits..];
        for m in [". ", ") ", ": "] {
            if let Some(r) = rest.strip_prefix(m) {
                return r.trim_start();
            }
        }
    }
    t
}

fn is_list_line(line: &str) -> bool {
    let t = line.trim_start();
    strip_marker(t).len() < t.len()
}

/// The items of a message: its list items when it has a list, else its
/// sentences. A line under a list item that is not one itself continues it.
pub fn split_items(text: &str) -> Vec<String> {
    let lines: Vec<&str> = text.lines().collect();
    let listed = lines.iter().filter(|l| is_list_line(l)).count();
    let mut out: Vec<String> = Vec::new();
    if listed >= 1 {
        let mut in_list = false;
        for l in &lines {
            if l.trim().is_empty() {
                continue;
            }
            if is_list_line(l) {
                out.push(strip_marker(l).trim().to_string());
                in_list = true;
            } else if in_list && (l.starts_with(' ') || l.starts_with('\t')) {
                if let Some(last) = out.last_mut() {
                    last.push(' ');
                    last.push_str(l.trim());
                }
            } else {
                // Text around the list: its own sentences.
                in_list = false;
                out.extend(sentences(l));
            }
        }
    } else {
        for l in &lines {
            out.extend(sentences(l));
        }
    }
    out.into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// A paragraph's sentences (split after `.`, `!` or `?` and a space before a
/// capital letter or a backtick, so `e.g. foo` and `v1.2` stay whole).
fn sentences(p: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = p.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        cur.push(c);
        if matches!(c, '.' | '!' | '?')
            && chars.get(i + 1) == Some(&' ')
            && chars
                .get(i + 2)
                .is_some_and(|n| n.is_uppercase() || *n == '`' || *n == '"')
        {
            out.push(cur.trim().to_string());
            cur.clear();
        }
        i += 1;
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    out
}

fn lower_padded(s: &str) -> String {
    format!(" {} ", s.to_ascii_lowercase().replace(['\u{2019}'], "'"))
}

/// The sentence says what to do (an order, or something that should or
/// must be done), not what happened.
pub fn is_directive(s: &str) -> bool {
    let l = lower_padded(s);
    if MODALS.iter().any(|m| l.contains(m)) {
        return true;
    }
    let mut words = s
        .split(|c: char| c.is_whitespace() || c == ',' || c == ':')
        .filter(|w| !w.is_empty())
        .map(|w| {
            w.trim_matches(|c: char| !c.is_alphanumeric() && c != '\'')
                .to_ascii_lowercase()
                .replace('\u{2019}', "'")
        })
        .filter(|w| !w.is_empty())
        .peekable();
    // "From now on, ...", "Going forward ...": the order comes after.
    let lead = l.trim_start();
    for p in ["from now on", "going forward", "in the future", "as a rule"] {
        if lead.starts_with(p) {
            return true;
        }
    }
    while words.peek().is_some_and(|w| LEADS.contains(&w.as_str())) {
        words.next();
    }
    words
        .next()
        .is_some_and(|w| IMPERATIVE.contains(&w.as_str()))
}

fn standing(s: &str) -> bool {
    let l = lower_padded(s);
    STANDING
        .iter()
        .any(|w| l.contains(&format!(" {w} ")) || l.contains(&format!(" {w},")))
}

fn strong(s: &str) -> bool {
    let l = lower_padded(s);
    standing(s)
        || [
            " must ",
            " should ",
            " only ",
            " don't ",
            " do not ",
            " shouldn't ",
            " no ",
        ]
        .iter()
        .any(|w| l.contains(w))
}

/// The message introduces rules ("Here are our rules:", "Rules for
/// CoderHelm:", "Some rules going forward").
fn introduces_rules(text: &str) -> bool {
    text.lines().any(|line| {
        let l = line.trim().to_ascii_lowercase();
        (l.contains("rules") || l.contains("conventions") || l.contains("guidelines"))
            && (l.ends_with(':')
                || l.starts_with("here are")
                || l.starts_with("these are")
                || l.contains("rules for coderhelm")
                || l.contains("our rules")
                || l.contains("my rules")
                || l.contains("team rules")
                || l.contains("the rules"))
            && !l.ends_with('?')
    })
}

/// Repositories a rule names: the full `owner/name`, or the name alone as a
/// word (`data-sync`, or `data sync`).
pub fn named_repos(text: &str, repos: &[String]) -> Vec<String> {
    let l = text.to_ascii_lowercase();
    let word_at = |hay: &str, needle: &str| -> bool {
        if needle.is_empty() {
            return false;
        }
        let bytes = hay.as_bytes();
        let mut from = 0;
        while let Some(i) = hay[from..].find(needle) {
            let a = from + i;
            let b = a + needle.len();
            let edge = |c: Option<&u8>| {
                c.is_none_or(|c| !(c.is_ascii_alphanumeric() || *c == b'-' || *c == b'_'))
            };
            if edge(if a == 0 { None } else { bytes.get(a - 1) }) && edge(bytes.get(b)) {
                return true;
            }
            from = a + 1;
        }
        false
    };
    let mut out: Vec<String> = Vec::new();
    for r in repos {
        let full = r.to_ascii_lowercase();
        let name = full.rsplit('/').next().unwrap_or(&full).to_string();
        let spaced = name.replace(['-', '_'], " ");
        let hit = word_at(&l, &full)
            || word_at(&l, &name)
            || (spaced != name && spaced.contains(' ') && word_at(&l, &spaced));
        if hit && !out.iter().any(|x| x.eq_ignore_ascii_case(r)) {
            out.push(r.clone());
        }
    }
    out
}

/// The rules a Chat message states, each scoped to the repositories it
/// names; empty when the message states none (a question, a request for
/// work, a report of what happened).
pub fn from_chat(message: &str, repos: &[String]) -> Vec<Proposal> {
    let items: Vec<String> = split_items(message)
        .into_iter()
        .filter(|s| !s.trim_end().ends_with('?'))
        .collect();
    if items.is_empty() {
        return Vec::new();
    }
    let all_rules = introduces_rules(message);
    let listed = message.lines().filter(|l| is_list_line(l)).count();
    let directive: Vec<&String> = items
        .iter()
        .filter(|s| !is_header(s) && is_directive(s))
        .collect();
    let picked: Vec<&String> = if all_rules {
        items.iter().filter(|s| !is_header(s)).collect()
    } else if listed >= 2
        && directive.len() >= 2
        && directive.iter().filter(|s| strong(s)).count() >= 1
    {
        directive
    } else {
        directive.into_iter().filter(|s| standing(s)).collect()
    };
    let mut out: Vec<Proposal> = Vec::new();
    for s in picked {
        let text = clean(&without_address(s));
        if text.chars().count() < 8 || out.iter().any(|p| norm(&p.text) == norm(&text)) {
            continue;
        }
        out.push(Proposal {
            repos: named_repos(&text, repos),
            applies_when: scope_of(&text),
            text,
        });
        if out.len() >= MAX_PER_SAVE {
            break;
        }
    }
    out
}

/// A line that only introduces what follows ("Rules:", "Here are our
/// rules:").
fn is_header(s: &str) -> bool {
    let t = s.trim();
    t.ends_with(':') && t.split_whitespace().count() <= 12
}

/// The text without a leading `@coderhelm` or `CoderHelm,`.
fn without_address(s: &str) -> String {
    let t = s.trim();
    for p in ["@coderhelm", "coderhelm,", "coderhelm:"] {
        if t.len() >= p.len() && t[..p.len()].eq_ignore_ascii_case(p) {
            return t[p.len()..].trim_start_matches([',', ':', ' ']).to_string();
        }
    }
    t.to_string()
}

/// Words that make a review comment about everything, not this change.
const GENERAL: &[&str] = &[
    "from now on",
    "going forward",
    "in the future",
    "as a rule",
    "in general",
    "generally",
    "always",
    "never",
    "every time",
    "whenever",
    "in this repo",
    "in this codebase",
    "across the codebase",
    "in all repos",
    "across repos",
    "everywhere",
    "we don't",
    "we do not",
    "we never",
    "we always",
    "our convention",
    "the convention",
];

/// Words that say a comment is about every repository, not the pull
/// request's own.
const EVERY_REPO: &[&str] = &[
    "in all repos",
    "in every repo",
    "across repos",
    "across all repos",
    "every repository",
    "all repositories",
    "in all our repos",
];

/// The general rule a person's review comment states, if any: a sentence
/// that says what to do from now on, not a fix for this change (a
/// suggestion block, a nit, or a comment with no general word is none).
pub fn from_review(body: &str) -> Option<String> {
    let b = body.trim();
    if b.is_empty() || b.contains("```suggestion") {
        return None;
    }
    let lower = b.to_ascii_lowercase();
    if lower.starts_with("nit") || lower.starts_with("typo") {
        return None;
    }
    // Quoted earlier text is not what this person says.
    let own: String = b
        .lines()
        .filter(|l| !l.trim_start().starts_with('>'))
        .collect::<Vec<_>>()
        .join("\n");
    let picked: Vec<String> = split_items(&own)
        .into_iter()
        .map(|s| without_address(&s))
        .filter(|s| !s.trim_end().ends_with('?'))
        .filter(|s| {
            let l = lower_padded(s);
            GENERAL
                .iter()
                .any(|g| l.contains(&format!(" {g} ")) || l.contains(&format!(" {g},")))
                && (is_directive(s) || l.contains(" we "))
        })
        .collect();
    if picked.is_empty() {
        return None;
    }
    let text = clean(&picked.join(" "));
    (text.chars().count() >= 12).then_some(text)
}

/// The repositories a review comment's rule holds in: every repository when
/// it says so, else the ones it names, else the pull request's own.
pub fn review_scope(text: &str, pr_repo: &str, repos: &[String]) -> Vec<String> {
    let l = text.to_ascii_lowercase();
    if EVERY_REPO.iter().any(|w| l.contains(w)) {
        return Vec::new();
    }
    let named = named_repos(text, repos);
    if named.is_empty() {
        vec![pr_repo.to_string()]
    } else {
        named
    }
}

/// What the Chat model is told when the message states rules: they are
/// shown under its answer to keep with one confirm.
pub fn chat_note(found: &[Proposal]) -> String {
    if found.is_empty() {
        return String::new();
    }
    format!(
        "\nThe person stated {} standing rule{} for CoderHelm. Under your answer, CoderHelm shows \
         them to keep as team rules with one confirm (each scoped to the repositories it names); \
         every agent follows kept rules. Acknowledge them briefly and do not tell the person to \
         paste them into Settings.\n",
        found.len(),
        if found.len() == 1 { "" } else { "s" }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repos() -> Vec<String> {
        vec![
            "acme/web".to_string(),
            "acme/data-sync".to_string(),
            "acme/api".to_string(),
        ]
    }

    #[test]
    fn a_pasted_list_becomes_items_scoped_to_the_repos_they_name() {
        let msg = "Here are our rules for CoderHelm:\n\
            - Vendor records that should not show anywhere are excluded in the data-sync repo by program ID.\n\
            - The web repo only filters records when the ticket is about how the website shows something.\n\
            - Keep pull request descriptions short.\n\
            1. Never add a dependency without saying why.";
        let got = from_chat(msg, &repos());
        assert_eq!(got.len(), 4, "{got:?}");
        assert_eq!(got[0].repos, vec!["acme/data-sync".to_string()]);
        assert!(got[0].text.starts_with("Vendor records"));
        assert_eq!(got[1].repos, vec!["acme/web".to_string()]);
        assert!(got[2].repos.is_empty());
        assert_eq!(got[3].text, "Never add a dependency without saying why.");
    }

    #[test]
    fn a_list_without_a_header_needs_orders_in_it() {
        let msg = "- Always link the ticket in the pull request\n- Use the logger in `src/log.ts`\n- Run make test before finishing";
        assert_eq!(from_chat(msg, &repos()).len(), 3);
        // A list of what happened is no rule.
        let msg = "- The build failed twice\n- The api deploy was slow";
        assert!(from_chat(msg, &repos()).is_empty());
    }

    #[test]
    fn standing_sentences_are_rules_and_questions_and_reports_are_not() {
        let got = from_chat(
            "Thanks. From now on, CoderHelm should always open data fixes in data-sync. Also the build broke yesterday.",
            &repos(),
        );
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(
            got[0].text,
            "From now on, CoderHelm should always open data fixes in data-sync."
        );
        assert_eq!(got[0].repos, vec!["acme/data-sync".to_string()]);
        assert_eq!(
            from_chat("CoderHelm should never edit migrations by hand.", &repos())[0].text,
            "CoderHelm should never edit migrations by hand."
        );
        assert!(from_chat("Why does CoderHelm always fail on the api repo?", &repos()).is_empty());
        assert!(from_chat("The deploy always fails on Fridays.", &repos()).is_empty());
        assert!(from_chat("Fix the login bug in web.", &repos()).is_empty());
        assert!(from_chat("What are the open pull requests?", &repos()).is_empty());
    }

    #[test]
    fn repo_names_match_as_words_only() {
        let r = repos();
        assert_eq!(
            named_repos("Use acme/api here", &r),
            vec!["acme/api".to_string()]
        );
        assert!(named_repos("Read the rapid notes", &r).is_empty());
        assert_eq!(
            named_repos("fix it in the data sync repo", &r),
            vec!["acme/data-sync".to_string()]
        );
        assert!(named_repos("the website", &r).is_empty());
    }

    #[test]
    fn a_general_review_comment_is_a_rule_and_a_one_off_fix_is_not() {
        assert_eq!(
            from_review("Going forward, never filter vendor records in the frontend; exclude them in the sync job."),
            Some("Going forward, never filter vendor records in the frontend; exclude them in the sync job.".to_string())
        );
        assert_eq!(
            from_review(
                "@coderhelm we always use the shared `Money` type for prices, please change this."
            ),
            Some(
                "we always use the shared `Money` type for prices, please change this.".to_string()
            )
        );
        assert_eq!(from_review("Rename this variable to `total`."), None);
        assert_eq!(from_review("nit: always is misspelled"), None);
        assert_eq!(from_review("```suggestion\nalways()\n```"), None);
        assert_eq!(from_review("Should we always do this?"), None);
        assert_eq!(from_review("> never do this\nOk, fixed here."), None);
    }

    #[test]
    fn review_rules_hold_in_the_pull_requests_repo_unless_they_say_otherwise() {
        let r = repos();
        assert_eq!(
            review_scope("Always use tabs", "acme/web", &r),
            vec!["acme/web".to_string()]
        );
        assert!(review_scope("In all repos, always use tabs", "acme/web", &r).is_empty());
        assert_eq!(
            review_scope("Never filter here, fix it in data-sync", "acme/web", &r),
            vec!["acme/data-sync".to_string()]
        );
    }

    fn rule(text: &str, repos: &[&str], status: &str) -> TeamRule {
        TeamRule {
            id: new_id(),
            text: text.into(),
            repos: repos.iter().map(|s| s.to_string()).collect(),
            status: status.into(),
            created_at: "2026-01-02T00:00:00Z".into(),
            ..Default::default()
        }
    }

    #[test]
    fn agents_read_kept_rules_with_the_instructions_of_their_scope() {
        let rules = vec![
            rule("Keep descriptions short.", &[], KEPT),
            rule(
                "Exclude vendor records by program ID.",
                &["acme/data-sync"],
                KEPT,
            ),
            rule("Proposed only.", &[], PROPOSED),
            rule("Dismissed.", &["acme/web"], DISMISSED),
        ];
        let g = with_rules("INSTRUCTIONS#GLOBAL", "Use tabs.", &rules);
        assert!(g.starts_with(&format!(
            "Use tabs.\n\nRules your team stated for every repository. {SCOPE_RULE}\n- Keep descriptions short."
        )));
        assert!(!g.contains("Proposed only") && !g.contains("vendor"));
        let d = with_rules("INSTRUCTIONS#REPO#acme/data-sync", "", &rules);
        assert_eq!(
            d,
            format!("Rules your team stated for acme/data-sync. {SCOPE_RULE}\n- Exclude vendor records by program ID.")
        );
        assert_eq!(with_rules("INSTRUCTIONS#REPO#acme/web", "x", &rules), "x");
        assert_eq!(with_rules("VOICE#GLOBAL", "v", &rules), "v");
        assert!(adds_rules("INSTRUCTIONS#GLOBAL") && !adds_rules("AGENTS#GLOBAL"));
    }

    #[test]
    fn a_rule_round_trips_through_its_item_and_dedupes_by_words_and_scope() {
        let r = rule("Keep descriptions short.", &["acme/web"], KEPT);
        let back = from_item(&to_item("T", &r)).unwrap();
        assert_eq!(back, r);
        let kept = vec![r];
        assert!(same_as("keep descriptions SHORT", &["acme/web".into()], &kept).is_some());
        assert!(same_as("keep descriptions short", &[], &kept).is_none());
        assert_eq!(review_id("a/b", 1, 2), review_id("a/b", 1, 2));
        assert_ne!(review_id("a/b", 1, 2), review_id("a/b", 1, 3));
    }

    #[test]
    fn clean_strips_markers_and_caps_length() {
        assert_eq!(clean("  - Use   tabs  "), "Use tabs");
        assert_eq!(clean(&"a".repeat(2000)).len(), MAX_RULE_CHARS);
    }

    #[test]
    fn a_rule_learned_with_a_condition_keeps_it_as_its_scope() {
        assert_eq!(
            scope_of("When a ticket names a record to hide, hide it by its stable ID, never by a name pattern."),
            "a ticket names a record to hide"
        );
        assert_eq!(
            scope_of("Hide a record by its ID when the ticket names the record to hide."),
            "the ticket names the record to hide"
        );
        assert_eq!(
            scope_of("Use the shared client for calls to the billing API."),
            "for calls to the billing API"
        );
        assert_eq!(scope_of("Keep descriptions short."), "");
        // Chat keeps the scope with the rule.
        let found = from_chat(
            "From now on, when a ticket names a record to hide, hide it by its ID.",
            &repos(),
        );
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].applies_when, "a ticket names a record to hide");
    }

    #[test]
    fn agents_read_each_rule_with_when_it_applies_and_that_it_says_nothing_outside() {
        let mut r = rule(
            "A record the ticket names is hidden by its stable ID, never by a name pattern.",
            &[],
            KEPT,
        );
        r.applies_when =
            "the ticket asks to hide a record it names, and the change hides it".into();
        let s = section(&[r], None);
        assert!(s.contains(SCOPE_RULE), "{s}");
        assert!(
            s.contains("(applies when: the ticket asks to hide a record it names, and the change hides it)"),
            "{s}"
        );
        // A rule kept before scopes existed reads its scope from its words.
        let old = rule("When a list is paginated, filter in the query.", &[], KEPT);
        assert!(section(&[old], None).contains("(applies when: a list is paginated)"));
    }
}
