//! What a Chat question names, read without a model: a ticket key, a pull
//! request number, a CVE or advisory id, a quoted title, a status question
//! ("what's the latest", "where are we") or "what's running". The hints put
//! the tool that holds the answer first and tell the model where to look
//! ("what needs me", in any words, goes to the tool that gathers it);
//! they never route on their own (the model still picks its tools).
//!
//! The same reading tells the answer check (`chat_agent`) when an answer
//! that says it found nothing never looked where the answer would be.

use std::sync::LazyLock;

use regex::Regex;

static TICKET_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b([A-Z][A-Z0-9]{1,9}-[0-9]{1,7})\b").unwrap());
static CVE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(CVE-[0-9]{4}-[0-9]{4,7})\b").unwrap());
static GHSA: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(GHSA-[0-9a-z]{4}-[0-9a-z]{4}-[0-9a-z]{4})\b").unwrap());
static PR_NUMBER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:\bpull request|\bPR|\bpull|\bmerge request|\bMR)\s*(?:number\s*)?#?\s*([0-9]{1,7})\b|(?:^|[\s(])#([0-9]{1,7})\b").unwrap()
});
/// A link to a pull request on GitHub, and to a comment on it.
static PR_LINK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)https?://github\.com/([a-z0-9_.-]+)/([a-z0-9_.-]+)/pull/([0-9]{1,7})(?:/[a-z]+)?(#(?:issuecomment|discussion_r|pullrequestreview)-?[0-9]+)?").unwrap()
});
static QUOTED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new("\"([^\"]{4,200})\"|\u{201c}([^\u{201d}]{4,200})\u{201d}|\u{2018}([^\u{2019}]{4,200})\u{2019}|`([^`]{4,200})`")
        .unwrap()
});

/// Words that ask where something stands.
const STATUS_WORDS: &[&str] = &[
    "latest",
    "status",
    "where are we",
    "progress",
    "update on",
    "updates on",
    "what happened",
    "what's happening",
    "going on with",
    "stuck",
    "why did",
    "why was",
    "done yet",
    "is it done",
    "finished",
    "shipped",
    "merged",
    "is it fixed",
    "fixed in",
    "been fixed",
    "blocked",
    "who is working",
    "who's working",
    "eta",
    "state of",
];

/// Words that ask what is running right now.
const RUNNING_WORDS: &[&str] = &[
    "running now",
    "running right now",
    "what's running",
    "whats running",
    "what is running",
    "in flight",
    "in progress",
    "working on right now",
    "working on now",
    "currently running",
    "active runs",
    "runs right now",
];

/// Words that ask about security or infrastructure findings.
const FINDING_WORDS: &[&str] = &[
    "cve",
    "vulnerab",
    "advisory",
    "advisories",
    "security finding",
    "dependency finding",
    "dependabot",
    "infra finding",
    "infrastructure finding",
    "misconfig",
    "quarantined",
    "flaky test",
    "security issue",
];

/// Words that ask what is waiting on the asker ("what needs my answer").
const NEEDS_ME_WORDS: &[&str] = &[
    "needs my",
    "need my",
    "needs me",
    "need me",
    "waiting on me",
    "waiting for me",
    "waiting on my",
    "blocked on me",
    "blocking anyone",
    "am i blocking",
    "on my plate",
    "should i work on",
    "should i look at",
    "for me to do",
    "anything for me",
    "my todo",
    "my to-do",
    "my to do",
    "my queue",
    "my inbox",
    "my action items",
    "my reviews",
    "review requests",
    "reviews pending",
    "pending reviews",
    "my tickets",
    "my prs",
    "my pull requests",
    "assigned to me",
    "mentioned me",
];

/// Prefixes of ids that look like ticket keys but are not.
const NOT_TICKETS: &[&str] = &[
    "CVE", "GHSA", "UTF", "SHA", "ISO", "RFC", "HTTP", "TLS", "SSL", "AES", "MD", "ES", "IPV",
    "COVID", "OWASP", "CWE", "PEP",
];

/// What a question names.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Hints {
    pub tickets: Vec<String>,
    pub prs: Vec<u64>,
    /// CVE and GHSA ids, upper case.
    pub advisories: Vec<String>,
    pub quoted: Vec<String>,
    /// Repositories a linked pull request is in (`owner/name`).
    pub repos: Vec<String>,
    /// It links to a comment or review on a pull request.
    pub comment_link: bool,
    /// It asks where something stands.
    pub status: bool,
    /// It asks what is running now.
    pub running: bool,
    /// It asks about security or infrastructure findings.
    pub findings: bool,
    /// It asks what is waiting on the asker.
    pub needs_me: bool,
    /// It asks about a journey or a flow through the app (which journeys go
    /// through something, how a user gets from here to there).
    pub journey: bool,
}

/// The most of each kind a question carries into the note.
const MAX_EACH: usize = 5;

fn push_unique<T: PartialEq>(v: &mut Vec<T>, x: T) {
    if v.len() < MAX_EACH && !v.contains(&x) {
        v.push(x);
    }
}

pub fn read(question: &str) -> Hints {
    let q = question.trim();
    let lower = q.to_lowercase();
    let mut h = Hints::default();
    for c in CVE.captures_iter(q) {
        push_unique(&mut h.advisories, c[1].to_ascii_uppercase());
    }
    for c in GHSA.captures_iter(q) {
        push_unique(&mut h.advisories, c[1].to_ascii_uppercase());
    }
    for c in TICKET_KEY.captures_iter(q) {
        let key = c[1].to_string();
        // A CVE or advisory id is not a ticket, nor is a standard's name.
        let prefix = key.split('-').next().unwrap_or("");
        if NOT_TICKETS.contains(&prefix) {
            continue;
        }
        push_unique(&mut h.tickets, key);
    }
    for c in PR_LINK.captures_iter(q) {
        if let Ok(n) = c[3].parse::<u64>() {
            push_unique(&mut h.prs, n);
        }
        push_unique(&mut h.repos, format!("{}/{}", &c[1], &c[2]));
        h.comment_link |= c.get(4).is_some();
    }
    for c in PR_NUMBER.captures_iter(q) {
        if let Some(n) = c
            .get(1)
            .or_else(|| c.get(2))
            .and_then(|m| m.as_str().parse::<u64>().ok())
        {
            push_unique(&mut h.prs, n);
        }
    }
    for c in QUOTED.captures_iter(q) {
        if let Some(m) = (1..=4).find_map(|i| c.get(i)) {
            let t = m.as_str().trim();
            // A quoted word or path is not a title.
            if t.split_whitespace().count() >= 2 && !t.contains('/') {
                push_unique(&mut h.quoted, t.to_string());
            }
        }
    }
    h.running = RUNNING_WORDS.iter().any(|w| lower.contains(w));
    h.findings = !h.advisories.is_empty() || FINDING_WORDS.iter().any(|w| lower.contains(w));
    h.status = h.running || STATUS_WORDS.iter().any(|w| has_word(&lower, w));
    let plain = lower.replace('\u{2019}', "'");
    h.needs_me = NEEDS_ME_WORDS.iter().any(|w| has_word(&plain, w));
    h.journey = ["journey", "journeys", "user flow", "user flows"]
        .iter()
        .any(|w| has_word(&plain, w));
    h
}

/// `w` in `text` at word boundaries ("eta" not in "metadata").
fn has_word(text: &str, w: &str) -> bool {
    text.match_indices(w).any(|(i, _)| {
        let before = text[..i].chars().next_back();
        let after = text[i + w.len()..].chars().next();
        !before.is_some_and(|c| c.is_alphanumeric()) && !after.is_some_and(|c| c.is_alphanumeric())
    })
}

impl Hints {
    /// The question is about the team's own work: a ticket, a pull request,
    /// a run, a finding, a quoted title, or where something stands.
    pub fn about_work(&self) -> bool {
        self.status
            || self.needs_me
            || self.running
            || self.findings
            || !self.tickets.is_empty()
            || !self.prs.is_empty()
            || !self.quoted.is_empty()
    }
}

/// An answer that says it found nothing ("I couldn't find anything on
/// that", "there's no record of", "I can't give you a status").
pub fn says_nothing_found(answer: &str) -> bool {
    const PHRASES: &[&str] = &[
        "couldn't find",
        "could not find",
        "can't find",
        "cannot find",
        "didn't find",
        "did not find",
        "found nothing",
        "nothing on that",
        "nothing about",
        "no record",
        "no mention",
        "no information",
        "don't have any information",
        "don't see any",
        "not able to find",
        "unable to find",
        "can't give you a status",
        "cannot give you a status",
        "no results",
        "isn't in the",
        "aren't in the",
        "not in the team's",
    ];
    let a = answer.to_lowercase().replace('\u{2019}', "'");
    PHRASES.iter().any(|p| a.contains(p))
}

/// An answer that says the thing asked about does not exist (as opposed to
/// a lookup that failed): "the map shows no such journey", "none exists".
pub fn says_none_exists(answer: &str) -> bool {
    const PHRASES: &[&str] = &[
        "no such",
        "none exist",
        "doesn't exist",
        "does not exist",
        "isn't one",
        "is not one",
        "not on the map",
        "isn't on the map",
        "doesn't show",
        "does not show",
        "no journey",
        "no flow",
        "no trace",
        "isn't traced",
        "not traced",
        "nothing on the map",
    ];
    let a = answer.to_lowercase().replace('\u{2019}', "'");
    says_nothing_found(&a) || PHRASES.iter().any(|p| a.contains(p))
}

/// An answer that says it guessed a field, column or type name instead of
/// reading the schema.
pub fn says_it_guessed(answer: &str) -> bool {
    let a = answer.to_lowercase();
    a.split(['.', '\n', ';']).any(|s| {
        (s.contains("guess") || s.contains("assumed")) && {
            s.contains("field")
                || s.contains("column")
                || s.contains("schema")
                || s.contains("property")
                || s.contains("attribute")
                || s.contains("type name")
        }
    })
}

pub use common::chat_evidence::says_unfinished;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quoted_title_and_the_word_latest_make_a_status_question() {
        let h = read("What's the latest on \u{201c}Add gift cards to the checkout page\u{201d}?");
        assert_eq!(h.quoted, ["Add gift cards to the checkout page"]);
        assert!(h.status && h.about_work());
        assert!(h.tickets.is_empty() && h.prs.is_empty());
        let h = read("what's the latest on \"Fix the login redirect\"");
        assert_eq!(h.quoted, ["Fix the login redirect"]);
    }

    #[test]
    fn keys_numbers_and_ids_are_read() {
        let h = read("Where are we on ABC-123 and PR #45? Also see pull request 7 and #9.");
        assert_eq!(h.tickets, ["ABC-123"]);
        assert_eq!(h.prs, [45, 7, 9]);
        let h = read("Is CVE-2024-12345 fixed in shop-web? And ghsa-abcd-1234-wxyz?");
        assert_eq!(h.advisories, ["CVE-2024-12345", "GHSA-ABCD-1234-WXYZ"]);
        assert!(h.tickets.is_empty(), "{h:?}");
        assert!(h.findings && h.status);
        assert!(read("Do we decode UTF-8 and hash with SHA-256?")
            .tickets
            .is_empty());
    }

    #[test]
    fn a_pull_request_link_names_its_number_repository_and_comment() {
        let h =
            read("is this comment accurate https://github.com/acme/web/pull/14#issuecomment-1001");
        assert_eq!(h.prs, [14]);
        assert_eq!(h.repos, ["acme/web"]);
        assert!(h.comment_link && h.about_work());
        let h = read("look at https://github.com/acme/web/pull/7/files please");
        assert_eq!(h.prs, [7]);
        assert!(!h.comment_link);
    }

    #[test]
    fn what_is_running_is_its_own_question() {
        let h = read("What's running now?");
        assert!(h.running && h.status && h.about_work());
    }

    #[test]
    fn what_is_waiting_on_me_is_its_own_question() {
        for q in [
            "What needs my answer?",
            "what needs me?",
            "Is anything waiting on me?",
            "What\u{2019}s on my plate today?",
            "what should I work on next",
            "show my pull requests",
            "Am I blocking anyone?",
        ] {
            let h = read(q);
            assert!(h.needs_me && h.about_work(), "{q}: {h:?}");
        }
        for q in [
            "What does the runner need?",
            "Where are refunds handled?",
            "Does the tool need memory?",
            "What should I do to fix the login redirect?",
            "Do I need to restart the worker after a config change?",
        ] {
            assert!(!read(q).needs_me, "{q}");
        }
    }

    #[test]
    fn a_code_question_is_not_about_work() {
        for q in [
            "How is fernway-api put together?",
            "Where are refunds handled?",
            "What does src/jobs/expireHolds.ts do?",
            "Explain the metadata loader in `src/meta.ts`",
        ] {
            let h = read(q);
            assert!(!h.about_work(), "{q}: {h:?}");
        }
    }

    #[test]
    fn nothing_found_and_guessing_are_read_from_the_answer() {
        assert!(says_nothing_found(
            "I couldn\u{2019}t find anything on that in the team\u{2019}s docs, so I can\u{2019}t give you a status."
        ));
        assert!(!says_nothing_found("The ticket is in review [S1]."));
        assert!(says_it_guessed("I looked under a field name I guessed."));
        assert!(!says_it_guessed("The page field is `slug` [S2]."));
    }

    /// A journey question is read as one, and "none exists" is told apart
    /// from a failed lookup.
    #[test]
    fn a_journey_question_is_read_and_none_exists_is_told_apart() {
        assert!(read("which journeys go through the payment calls, and which repo?").journey);
        assert!(read("what user flows touch reservation").journey);
        assert!(!read("what is the journeyman wage").journey);
        assert!(says_none_exists("The app map shows no such journey."));
        assert!(says_none_exists("None exists on the map."));
        assert!(!says_none_exists("Three journeys reach the payment calls."));
    }
}
