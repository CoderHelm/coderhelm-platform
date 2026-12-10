//! The owner's review standards that are not about one rule: a verdict that
//! agrees with its own words, and one thread per issue across runs.
//!
//! What blocks is decided in [`super::review_rules::block_reason`] and
//! [`super::review_rules::mandatory`]: a correctness bug with a concrete
//! failing input, a security issue, a failing check, a risk of data loss,
//! and, only where the team turned "Require tests" on, a missing test for a
//! behavior change in the diff. Everything else is a note, and a review with
//! nothing blocking left approves. This module holds the two checks around
//! that:
//!
//! - **The consistency gate** ([`gate`], [`reconcile_summary`]) runs last,
//!   on what the review is about to post. The verdict, the "Holding the
//!   merge" list and the review's own words have to agree. A review that
//!   holds on a missing end-to-end spec while its text says no end-to-end
//!   spec is needed is corrected before posting: the hold goes, and when
//!   nothing blocking is left the review approves. Sentences that say the
//!   opposite of the verdict are removed.
//! - **Finding identity** ([`Identity`], [`route`]): a finding is its file,
//!   its kind and its normalized claim, never its line or its wording. A
//!   finding whose identity matches a resolved thread is not raised again; a
//!   match with an open thread updates that thread (a reply when its weight
//!   changed) and posts nothing new; a finding the description already
//!   answers is not raised either. One issue is one thread across runs.
//!
//! The miss behind it: the same finding was posted on every run of a review
//! with its wording changed a little, a review blocked on a missing
//! end-to-end spec while saying "No e2e needed", and notes were posted
//! beside an approval that read as a block.

use super::review_agent::Finding;
use super::review_verdict::{HoldKind, Holding};

// ── The consistency gate ──

/// Phrases that say no end-to-end spec is needed.
const NO_E2E_PHRASES: &[&str] = &[
    "no e2e needed",
    "no e2e is needed",
    "no e2e required",
    "no e2e is required",
    "no e2e spec needed",
    "no e2e spec is needed",
    "no e2e test needed",
    "no e2e test is needed",
    "e2e isn't needed",
    "e2e is not needed",
    "e2e isn't required",
    "e2e is not required",
    "no end-to-end spec is needed",
    "no end-to-end spec needed",
    "no end-to-end test is needed",
    "no end-to-end test needed",
    "no end-to-end spec is required",
    "no end-to-end test is required",
    "end-to-end spec isn't needed",
    "end-to-end spec is not needed",
];

/// The text says no end-to-end spec is needed.
pub fn says_no_e2e_needed(text: &str) -> bool {
    let t = text.to_lowercase().replace('\u{2019}', "'");
    NO_E2E_PHRASES.iter().any(|p| t.contains(p))
}

/// The line names a missing end-to-end spec (not a failing end-to-end
/// check or a defect that happens to mention one).
pub fn names_e2e(line: &str) -> bool {
    let t = line.to_lowercase();
    t.contains("end-to-end spec") || t.contains("e2e spec")
}

/// What the gate did to a review.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Gated {
    /// What still holds the merge.
    pub holding: Vec<Holding>,
    /// The holds the review's own words contradicted, taken out.
    pub dropped: Vec<String>,
}

/// The last word on what holds the merge: no hold the review's own text
/// denies stands. Today that is a hold on an end-to-end spec in a review
/// that says none is needed; with nothing else holding, the review approves.
pub fn gate(prose: &str, holding: Vec<Holding>) -> Gated {
    let denies = says_no_e2e_needed(prose);
    let mut out = Gated::default();
    for h in holding {
        if denies && h.kind == HoldKind::Required && names_e2e(&h.name) {
            out.dropped.push(h.name);
        } else {
            out.holding.push(h);
        }
    }
    out
}

/// Words that say a review blocks.
const SAYS_BLOCKS: &[&str] = &[
    "requesting changes",
    "request changes",
    "requests changes",
    "changes requested",
    "blocks the merge",
    "blocks this merge",
    "holds the merge",
    "holding the merge",
    "must be fixed before",
    "cannot merge",
    "can't merge",
];

/// Words that say a review approves.
const SAYS_APPROVES: &[&str] = &[
    "i approve",
    "approving",
    "approved",
    "nothing blocks",
    "nothing here blocks",
    "safe to merge",
    "ready to merge",
    "no blocking",
    "nothing holds",
];

/// Words that turn a sentence around ("nothing here blocks the merge").
const NEGATES: &[&str] = &[
    "no ", "not ", "n't", "nothing", "never", "without", "none", "unless", "once ", "until", "if ",
];

fn sentences(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = text.chars().collect();
    for (i, c) in chars.iter().enumerate() {
        cur.push(*c);
        let end =
            matches!(c, '.' | '!' | '?') && chars.get(i + 1).is_none_or(|n| n.is_whitespace());
        if end || *c == '\n' {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// The review's summary with no sentence that says the opposite of its
/// verdict: a review that approves doesn't say it requests changes, and one
/// that requests changes doesn't say nothing blocks. The sentences removed
/// are returned for the log.
pub fn reconcile_summary(event: &str, summary: &str) -> (String, Vec<String>) {
    let approving = event == "APPROVE";
    let mut dropped = Vec::new();
    let mut kept = String::new();
    for s in sentences(summary) {
        let lower = s.to_lowercase().replace('\u{2019}', "'");
        let says = |list: &[&str]| list.iter().any(|p| lower.contains(p));
        let negated = NEGATES.iter().any(|n| lower.contains(n));
        let contradicts = if approving {
            says(SAYS_BLOCKS) && !negated
        } else {
            says(SAYS_APPROVES) && !lower.contains("approve once") && !negated_approval(&lower)
        };
        if contradicts {
            dropped.push(s.trim().to_string());
        } else {
            kept.push_str(&s);
        }
    }
    (kept.trim().to_string(), dropped)
}

/// "Nothing blocks" is itself the negation; what turns an approval around
/// is "can't approve", "won't approve", "not approved".
fn negated_approval(lower: &str) -> bool {
    [
        "can't approve",
        "cannot approve",
        "won't approve",
        "not approved",
        "not approve",
        "unable to approve",
        "once ",
        "until",
        "if ",
    ]
    .iter()
    .any(|n| lower.contains(n))
}

/// A contradiction the final check found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Disagreement {
    /// Changes requested with nothing named that holds.
    VerdictWithoutHold,
    /// Approved while a hold is listed.
    ApprovalWithHold,
    /// A hold on an end-to-end spec in a review that says none is needed.
    BlocksOnE2eAndSaysNone,
}

/// The final check on a review as it will be posted: its verdict event, the
/// holds it lists and the words of its summary.
pub fn disagreements(event: &str, holding: &[Holding], summary: &str) -> Vec<Disagreement> {
    let mut out = Vec::new();
    if event == "REQUEST_CHANGES" && holding.is_empty() {
        out.push(Disagreement::VerdictWithoutHold);
    }
    if event == "APPROVE" && !holding.is_empty() {
        out.push(Disagreement::ApprovalWithHold);
    }
    if says_no_e2e_needed(summary)
        && holding
            .iter()
            .any(|h| h.kind == HoldKind::Required && names_e2e(&h.name))
    {
        out.push(Disagreement::BlocksOnE2eAndSaysNone);
    }
    out
}

// ── Finding identity ──

const STOP: &[&str] = &[
    "this", "that", "with", "from", "when", "then", "than", "into", "still", "does", "doesn",
    "have", "been", "were", "will", "only", "also", "they", "them", "their", "there", "which",
    "what", "should", "would", "could", "missing", "without", "change", "changes", "code",
];

/// A word reduced to its stem, so "lists", "listed" and "listing" agree.
fn stem(w: &str) -> String {
    let mut w = w.to_string();
    for suffix in ["ing", "ed", "es", "s"] {
        if w.len() > suffix.len() + 3 && w.ends_with(suffix) {
            w.truncate(w.len() - suffix.len());
            break;
        }
    }
    // "divide", "divides" and "dividing" agree.
    if w.len() > 4 && w.ends_with('e') {
        w.pop();
    }
    w
}

/// The words of a claim, normalized: lower case, stemmed, no filler, sorted.
fn claim_words(text: &str) -> Vec<String> {
    let mut out: Vec<String> = text
        .to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 4 && !STOP.contains(w))
        .map(stem)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The kind of a finding: its category reduced to the family it belongs to,
/// so "test", "tests" and "coverage" are one kind.
fn kind_of(category: &str) -> String {
    let c = category
        .trim()
        .to_lowercase()
        .replace(['_', ' '], "-")
        .split(',')
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    match c.as_str() {
        "test" | "tests" | "test-coverage" | "coverage" => "tests",
        "bug" | "correctness" | "logic" | "defect" => "bug",
        "data" | "data-loss" | "dataloss" | "data-integrity" | "integrity" | "migration" => "data",
        "style" | "nit" | "naming" | "formatting" | "convention" => "style",
        "hardening" | "follow-up" | "followup" | "refactor" | "maintainability" | "suggestion" => {
            "follow-up"
        }
        other => other,
    }
    .to_string()
}

/// What a finding is, however it is worded and wherever its line moved:
/// the file, the kind, the normalized claim.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Identity {
    pub file: String,
    pub kind: String,
    pub claim: Vec<String>,
}

impl Identity {
    pub fn of_finding(f: &Finding) -> Self {
        Self {
            file: f.file.trim().to_string(),
            kind: kind_of(&f.category),
            claim: claim_words(&f.title),
        }
    }

    /// The identity of a thread CoderHelm posted: its path and its first
    /// comment, `{emoji} **{label}: {title}** ({kind})`.
    pub fn of_thread(path: &str, body: &str) -> Self {
        let first = body.lines().next().unwrap_or("");
        let inner = first
            .split_once("**")
            .and_then(|(_, rest)| rest.split_once("**"));
        let (title, rest) = inner.unwrap_or((first, ""));
        // "Blocking (main path): The title" or "Suggestion: The title".
        let title = match title.split_once(": ") {
            Some((label, t))
                if label.len() <= 48
                    && (label.starts_with("Blocking")
                        || ["Nit", "Suggestion", "FYI", "Should fix", "Note"]
                            .iter()
                            .any(|l| label.starts_with(l))) =>
            {
                t
            }
            _ => title,
        };
        let kind = rest
            .trim()
            .strip_prefix('(')
            .and_then(|k| k.split(')').next())
            .unwrap_or("");
        Self {
            file: path.trim().to_string(),
            kind: kind_of(kind),
            claim: claim_words(title),
        }
    }

    /// The same issue: the same file, the same kind and most of the same
    /// claim, all of it when the claim is short.
    pub fn same(&self, other: &Identity) -> bool {
        if self.file != other.file || self.claim.is_empty() || other.claim.is_empty() {
            return false;
        }
        if self.kind != other.kind && !(self.kind.is_empty() || other.kind.is_empty()) {
            return false;
        }
        let (small, big) = if self.claim.len() <= other.claim.len() {
            (&self.claim, &other.claim)
        } else {
            (&other.claim, &self.claim)
        };
        let shared = small.iter().filter(|w| big.contains(w)).count();
        if small.len() <= 2 {
            shared == small.len()
        } else {
            shared * 4 >= small.len() * 3
        }
    }
}

/// One earlier thread of CoderHelm's, as the review sees it.
#[derive(Debug, Clone)]
pub struct ThreadView {
    pub path: String,
    pub body: String,
    pub resolved: bool,
    /// What CoderHelm already said under it (its own lines, oldest first).
    pub said: Vec<String>,
}

/// What to do with a finding this run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// New: a thread of its own.
    Post,
    /// An open thread is already about it: no new thread (`index` into the
    /// threads given), a reply only when its weight changed.
    Update { index: usize, reply: Option<String> },
    /// Not raised again.
    Skip(Skipped),
}

/// Why a finding is not raised.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Skipped {
    /// Its thread is resolved.
    Resolved,
    /// The pull request's description already answers it.
    Described,
}

impl Skipped {
    pub fn words(self) -> &'static str {
        match self {
            Skipped::Resolved => "an earlier thread about it is resolved",
            Skipped::Described => "the pull request's description already answers it",
        }
    }
}

/// The description answers the finding: a line of it carries most of the
/// finding's claim (and at least three of its words).
pub fn description_answers(f: &Finding, description: &str) -> bool {
    let claim = claim_words(&f.title);
    if claim.len() < 4 {
        return false;
    }
    description
        .lines()
        .flat_map(sentences)
        .map(|s| claim_words(&s))
        .any(|words| {
            let shared = claim.iter().filter(|w| words.contains(w)).count();
            shared >= 4 && shared * 5 >= claim.len() * 4
        })
}

/// Where a finding goes this run. A resolved thread about the same issue
/// wins over everything (never raised again); an open one is updated;
/// the description's answer is last.
pub fn route(f: &Finding, threads: &[ThreadView], description: &str) -> Route {
    let me = Identity::of_finding(f);
    let weighs = |t: &ThreadView| !t.body.contains(super::review_agent::NON_BLOCKING_MARK);
    let matching = |resolved: bool| {
        threads.iter().enumerate().find(|(_, t)| {
            t.resolved == resolved && Identity::of_thread(&t.path, &t.body).same(&me)
        })
    };
    if let Some((index, t)) = matching(false) {
        let now = f.holds_merge();
        let reply = match (weighs(t), now) {
            (false, true) => Some(format!(
                "Update: this now holds the merge ({}).",
                f.title.trim()
            )),
            (true, false) => Some(format!(
                "Update: this no longer holds the merge, it is a note now ({}).",
                f.title.trim()
            )),
            _ => None,
        };
        // A line already said under the thread is never said again.
        let reply = reply.filter(|r| !t.said.iter().any(|s| s == r));
        return Route::Update { index, reply };
    }
    // What holds the merge for one of the four reasons is never dropped on
    // a name match: the code at this head shows it.
    let harm = super::review_rules::block_reason(f).is_some();
    if matching(true).is_some() && !harm {
        return Route::Skip(Skipped::Resolved);
    }
    if !harm && description_answers(f, description) {
        return Route::Skip(Skipped::Described);
    }
    Route::Post
}

#[cfg(test)]
mod tests {
    use super::super::review_verdict::{HoldKind, Verdict};
    use super::*;
    use serde_json::json;

    fn finding(file: &str, title: &str, category: &str) -> Finding {
        serde_json::from_value(json!({
            "file": file, "line": 3, "title": title, "body": "b", "category": category,
            "severity": "blocking", "evidence": "verified-defect", "failing_input": "an empty list"
        }))
        .unwrap()
    }

    #[test]
    fn a_hold_on_e2e_in_a_review_that_says_none_is_needed_goes() {
        let g = gate(
            "No e2e needed for this change.",
            vec![
                Holding::new(
                    HoldKind::Required,
                    "No end-to-end spec for a change a person sees",
                ),
                Holding::new(HoldKind::Defect, "`a.ts:3` Division by zero"),
            ],
        );
        assert_eq!(g.dropped.len(), 1);
        assert_eq!(g.holding.len(), 1);
        let only = gate(
            "No e2e is needed.",
            vec![Holding::new(
                HoldKind::Required,
                "A visible change with no e2e spec",
            )],
        );
        assert!(only.holding.is_empty());
        assert_eq!(Verdict::from_holding(only.holding).event(), "APPROVE");
    }

    #[test]
    fn the_summary_never_says_the_opposite_of_the_verdict() {
        let (s, dropped) = reconcile_summary(
            "APPROVE",
            "The change is sound. I'm requesting changes on the helper. Nothing blocks the merge.",
        );
        assert_eq!(dropped.len(), 1);
        assert!(s.contains("Nothing blocks the merge"));
        let (s, dropped) = reconcile_summary(
            "REQUEST_CHANGES",
            "Nothing blocks the merge. One division fails on an empty list.",
        );
        assert_eq!(dropped.len(), 1);
        assert!(s.contains("empty list"));
        let (_, dropped) =
            reconcile_summary("REQUEST_CHANGES", "I can't approve this until it is fixed.");
        assert!(dropped.is_empty());
    }

    #[test]
    fn disagreements_are_named() {
        let h = vec![Holding::new(HoldKind::Required, "No end-to-end spec")];
        assert_eq!(
            disagreements("REQUEST_CHANGES", &h, "No e2e needed."),
            vec![Disagreement::BlocksOnE2eAndSaysNone]
        );
        assert_eq!(
            disagreements("REQUEST_CHANGES", &[], ""),
            vec![Disagreement::VerdictWithoutHold]
        );
        assert!(disagreements("APPROVE", &[], "fine").is_empty());
    }

    #[test]
    fn one_issue_is_one_identity_however_it_is_worded() {
        let a = Identity::of_finding(&finding(
            "src/a.ts",
            "Division by zero when the list is empty",
            "bug",
        ));
        let b = Identity::of_finding(&finding(
            "src/a.ts",
            "The division fails by zero on an empty list",
            "correctness",
        ));
        let c = Identity::of_finding(&finding(
            "src/b.ts",
            "Division by zero when the list is empty",
            "bug",
        ));
        assert!(a.same(&b));
        assert!(!a.same(&c));
        let t = Identity::of_thread(
            "src/a.ts",
            "🛑 **Blocking (correctness problem shown by evidence): Division by zero when the list is empty** (bug)\n\nbody",
        );
        assert!(t.same(&a), "{t:?} vs {a:?}");
    }

    #[test]
    fn a_resolved_thread_is_never_raised_again_and_an_open_one_is_updated() {
        let f = finding("src/a.ts", "Division by zero when the list is empty", "bug");
        let body = "🛑 **Blocking: Division by zero when the list is empty** (bug)\n\nb";
        let open = ThreadView {
            path: "src/a.ts".into(),
            body: body.into(),
            resolved: false,
            said: vec![],
        };
        assert!(matches!(
            route(&f, std::slice::from_ref(&open), ""),
            Route::Update {
                index: 0,
                reply: None
            }
        ));
        let resolved = ThreadView {
            resolved: true,
            ..open
        };
        // A defect with a failing input is raised again: the head shows it.
        assert_eq!(route(&f, std::slice::from_ref(&resolved), ""), Route::Post);
        // The same issue as a note is not.
        let mut note = f.clone();
        note.failing_input = None;
        note.severity = "low".into();
        note.evidence = Some("unverified-concern".into());
        assert_eq!(
            route(&note, &[resolved], ""),
            Route::Skip(Skipped::Resolved)
        );
        assert_eq!(route(&f, &[], ""), Route::Post);
        let said = "Handled: division by zero when the list is empty returns 0.";
        assert_eq!(route(&f, &[], said), Route::Post);
        assert_eq!(route(&note, &[], said), Route::Skip(Skipped::Described));
    }
}
