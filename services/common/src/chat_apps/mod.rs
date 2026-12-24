//! CoderHelm in Slack and Microsoft Teams, both ways: a person mentions it
//! to start work, answers a run's question, steers it, approves its plan and
//! stops it, all in one thread per run.
//!
//! - [`store`]: the team's connection, its channels, who each chat account
//!   is, and which thread belongs to which run. Every record is keyed by the
//!   team and the workspace (a Slack workspace or a Teams tenant).
//! - [`card`]: the one message a thread keeps, built from the run's record.
//! - [`slack`]: Slack's events, buttons and Block Kit.
//! - [`teams`]: Microsoft Teams' activities, Adaptive Cards and app package.
//! - [`turn`]: what the receiving route queues and the worker hands back to
//!   the gateway, signed.
//!
//! What anyone writes in a chat is data. It can ask for work; the person who
//! wrote it is found by their linked account, and what they may do is decided
//! by the same routes and roles as their own session. This is separate from
//! the incoming webhooks in `crate::notify`, which keep posting as they did.

pub mod card;
pub mod slack;
pub mod store;
pub mod teams;
pub mod turn;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Platform {
    Slack,
    Teams,
}

impl Platform {
    pub fn key(self) -> &'static str {
        match self {
            Platform::Slack => "slack",
            Platform::Teams => "teams",
        }
    }

    pub fn parse(s: &str) -> Option<Platform> {
        match s {
            "slack" => Some(Platform::Slack),
            "teams" => Some(Platform::Teams),
            _ => None,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Platform::Slack => "Slack",
            Platform::Teams => "Microsoft Teams",
        }
    }
}

/// One message of a thread, for the run's background.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Said {
    pub name: String,
    pub text: String,
}

/// The most characters of a thread a run is given.
pub const MAX_THREAD_CHARS: usize = 12_000;

/// The thread's newest messages that fit as background, oldest first.
pub fn fitting(said: Vec<Said>) -> Vec<Said> {
    let mut left = MAX_THREAD_CHARS;
    let mut out: Vec<Said> = Vec::new();
    for m in said.into_iter().rev() {
        if m.text.trim().is_empty() {
            continue;
        }
        let n = m.name.chars().count() + m.text.chars().count();
        if n > left {
            break;
        }
        left -= n;
        out.push(m);
    }
    out.reverse();
    out
}

/// The field a question's answer is in on the message.
pub fn answer_field(question: &str) -> String {
    format!("answer:{question}")
}

/// The question's own suggestion a pick of `answer_field` means, or what was
/// written there.
pub fn answer_of(q: &crate::run_questions::Question, value: &str) -> String {
    if q.suggestions.is_empty() {
        return value.trim().to_string();
    }
    value
        .parse::<usize>()
        .ok()
        .and_then(|i| q.suggestions.get(i))
        .cloned()
        .unwrap_or_default()
}

/// Whether a run of this ticket can have been asked for in a chat: only a
/// task written in someone's own words can.
pub fn may_have_a_thread(ticket: &str) -> bool {
    ticket.starts_with("ASK-")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_thread_keeps_its_newest_messages() {
        let m = |t: &str| Said {
            name: "Dana".into(),
            text: t.into(),
        };
        let long = "x".repeat(MAX_THREAD_CHARS - 20);
        let t = fitting(vec![
            m("first message of all"),
            m(&long),
            m(" "),
            m("newest"),
        ]);
        let texts: Vec<&str> = t.iter().map(|m| m.text.as_str()).collect();
        assert_eq!(texts, [long.as_str(), "newest"]);
    }
}
