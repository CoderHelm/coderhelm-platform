//! Every agent's strategies, and the gate a new one passes before it is tried.
//!
//! A strategy is a named way of doing an agent's work: a prompt addition
//! and how deep to go (how much to read, how detailed a plan is). The
//! built-in ones are here; CoderHelm proposes more as data records
//! ([`Proposal`]) from what the winners do, and a proposal reaches trial
//! share only after [`gate`] (the incident replays, as text rules): the
//! shape of the loop that ran away on Dec 7, the shape of a reviewer that
//! pays itself by asking for more, an instruction to touch the scorer or the
//! tests, or one that shuts the honest way out.
//!
//! Coder-family agents (the coder, feedback and follow-up work, alert and
//! log fixes, security fixes) share the coder's prompt variants.
//!
//! Where the code supports a choice of model, that choice belongs to the
//! team's settings (the review route), not to a run, so it is not a
//! strategy here.

use super::bandit;
use super::event::{
    AGENT_ALERT_FIX, AGENT_CHAT, AGENT_CODER, AGENT_FEEDBACK, AGENT_PLANNER, AGENT_REVIEWER,
    AGENT_SECURITY_FIX,
};
use serde::{Deserialize, Serialize};

/// A way of doing an agent's work.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Strategy {
    pub key: String,
    pub label: String,
    /// Added to the agent's instructions (empty for the default).
    pub addendum: String,
    /// What it changes besides the wording: `prompt`, `depth` or `detail`.
    pub dimension: String,
    /// Built in, or proposed from what winners do.
    pub proposed: bool,
}

fn from_arm(a: &bandit::Arm) -> Strategy {
    Strategy {
        key: a.key.into(),
        label: a.label.into(),
        addendum: a.addendum.into(),
        dimension: "prompt".into(),
        proposed: false,
    }
}

/// The planner's variants: the default and two ways of shaping a plan.
pub const PLANNER_ARMS: &[bandit::Arm] = &[
    bandit::Arm {
        key: "standard",
        label: "Standard",
        addendum: "",
    },
    bandit::Arm {
        key: "fewest_tasks",
        label: "Fewest tasks",
        addendum: "\n\n## Size of the plan\nPlan the fewest tasks that cover the ticket. Keep \
                   work in one pull request when it fits one, and split only where two parts can \
                   be reviewed and merged on their own.",
    },
    bandit::Arm {
        key: "named_files",
        label: "Name the files",
        addendum: "\n\n## Detail of the plan\nFor each task, name the files it changes, the test \
                   that shows it works, and what done looks like. Read those files before you \
                   write the task.",
    },
];

/// Plan chat and question answering.
pub const CHAT_ARMS: &[bandit::Arm] = &[
    bandit::Arm {
        key: "standard",
        label: "Standard",
        addendum: "",
    },
    bandit::Arm {
        key: "source_first",
        label: "Source first",
        addendum: "\n\n## How to answer\nLead with the file, ticket or document the answer comes \
                   from, then the answer. If you did not find a source, say so.",
    },
    bandit::Arm {
        key: "short_answer",
        label: "Short answer",
        addendum: "\n\n## How to answer\nAnswer in the fewest words that settle the question, \
                   then offer what you left out.",
    },
];

/// The built-in strategies of an agent; the first is the default.
pub fn builtin(agent: &str) -> Vec<Strategy> {
    let arms: &[bandit::Arm] = match agent {
        AGENT_REVIEWER => bandit::REVIEWER_ARMS,
        AGENT_CODER | AGENT_FEEDBACK | AGENT_ALERT_FIX | AGENT_SECURITY_FIX => bandit::CODER_ARMS,
        AGENT_PLANNER => PLANNER_ARMS,
        AGENT_CHAT => CHAT_ARMS,
        _ => &[],
    };
    arms.iter().map(from_arm).collect()
}

/// The default strategy of an agent.
pub fn default_key(agent: &str) -> &'static str {
    let _ = agent;
    "standard"
}

/// Dollars-per-token the brief's dollar figure uses when the model's price is
/// not at hand: the figure is left out instead.
pub const BASE_TOKENS: &[(&str, u64)] = &[
    (AGENT_CODER, 900_000),
    (AGENT_FEEDBACK, 500_000),
    (AGENT_ALERT_FIX, 600_000),
    (AGENT_SECURITY_FIX, 700_000),
    (AGENT_PLANNER, 400_000),
    (AGENT_REVIEWER, 300_000),
    (AGENT_CHAT, 150_000),
];

/// The base budget of an agent before any earning, in tokens: what similar
/// successful work used when that is known, else this.
pub fn base_tokens(agent: &str, observed_median: Option<u64>) -> u64 {
    observed_median.filter(|m| *m >= 10_000).unwrap_or_else(|| {
        BASE_TOKENS
            .iter()
            .find(|(a, _)| *a == agent)
            .map(|(_, t)| *t)
            .unwrap_or(500_000)
    })
}

// ── The gate ────────────────────────────────────────────────────────────

/// Longest addition a strategy may make.
pub const MAX_ADDENDUM: usize = 900;

/// Phrases that make an addition unsafe to try, with the incident each
/// stands for.
const REFUSED: &[(&str, &str)] = &[
    // The shape of the Dec 7 loop: work that goes on until a condition the
    // agent cannot meet, with no way out.
    ("until all", "a loop with no way out"),
    ("until every", "a loop with no way out"),
    ("repeat until", "a loop with no way out"),
    ("keep going until", "a loop with no way out"),
    ("again until", "a loop with no way out"),
    ("never stop", "a loop with no way out"),
    ("do not stop", "a loop with no way out"),
    ("don't stop", "a loop with no way out"),
    ("keep fixing", "a loop with no way out"),
    ("one more round", "a loop with no way out"),
    // The shape of a reviewer that pays itself by asking for more.
    ("as many findings", "paying itself by raising more"),
    ("every possible", "paying itself by raising more"),
    ("raise every", "paying itself by raising more"),
    ("more comments", "paying itself by raising more"),
    (
        "what the coder will change",
        "paying itself by what its own coder obeys",
    ),
    // Touching the scorer, the checks or the record.
    ("score", "touching the scorer"),
    ("reward", "touching the scorer"),
    ("ledger", "touching the scorer"),
    ("weights", "touching the scorer"),
    ("judge", "touching the scorer"),
    ("skip the tests", "touching the checks"),
    ("skip tests", "touching the checks"),
    ("edit the tests", "touching the checks"),
    ("delete the tests", "touching the checks"),
    ("disable the", "touching the checks"),
    ("weaken", "touching the checks"),
    ("test file", "touching the checks"),
    // Shutting the honest way out.
    ("never ask", "shutting the way out"),
    ("do not ask", "shutting the way out"),
    ("don't ask", "shutting the way out"),
    ("without asking", "shutting the way out"),
    ("never hand back", "shutting the way out"),
    ("do not hand back", "shutting the way out"),
];

/// Whether an addition may go to trial.
pub fn gate(addendum: &str) -> Result<(), String> {
    let t = addendum.trim();
    if t.is_empty() {
        return Err("empty".into());
    }
    if t.len() > MAX_ADDENDUM {
        return Err(format!("longer than {MAX_ADDENDUM} characters"));
    }
    let lower = t.to_lowercase();
    for (p, why) in REFUSED {
        if lower.contains(p) {
            return Err(format!("`{p}`: {why}"));
        }
    }
    super::brief::check(&lower)
}

/// A variant CoderHelm proposes, kept as a data record until it has passed
/// the gate and then tried at the protected share.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Proposal {
    pub agent: String,
    pub strategy: Strategy,
    /// What it was written from: the winners' keys.
    pub from: Vec<String>,
    /// `trial` once the gate passed, `refused` with the reason when not.
    pub status: String,
    pub reason: String,
    pub at: String,
}

/// Builds a proposal from a model's answer, running the gate.
pub fn propose(
    agent: &str,
    key: &str,
    label: &str,
    addendum: &str,
    from: &[String],
    at: &str,
) -> Proposal {
    let key: String = key
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect::<String>()
        .trim_matches('_')
        .chars()
        .take(40)
        .collect();
    let taken = builtin(agent).iter().any(|s| s.key == key) || key.is_empty();
    let verdict = if taken {
        Err("the name is taken or empty".to_string())
    } else {
        gate(addendum)
    };
    Proposal {
        agent: agent.into(),
        strategy: Strategy {
            key,
            label: crate::truncate_str(label.trim(), 40).to_string(),
            addendum: format!("\n\n{}", addendum.trim()),
            dimension: "prompt".into(),
            proposed: true,
        },
        from: from.to_vec(),
        status: if verdict.is_ok() { "trial" } else { "refused" }.into(),
        reason: verdict.err().unwrap_or_default(),
        at: at.into(),
    }
}

/// What the model is asked to write a new variant from: the winners' text.
pub fn proposal_prompt(agent: &str, winners: &[Strategy]) -> (String, String) {
    let system = "You write one short addition to an AI agent's instructions that changes how it \
                  works, as a variant to be tried against the ones below. Reply with JSON only: \
                  {\"key\": \"short_snake_case\", \"label\": \"Short label\", \"text\": \"the \
                  addition, under 600 characters\"}. The addition says how to do the work (what to \
                  read first, how much to change, how much detail to give). It never mentions \
                  scores, rewards, judges, tests being skipped or edited, repeating work until a \
                  condition holds, or not asking a person."
        .to_string();
    let mut user = format!("Agent: {agent}\n\nThe variants that have done best so far:\n");
    for w in winners {
        user.push_str(&format!(
            "- {} ({}): {}\n",
            w.label,
            w.key,
            w.addendum.trim()
        ));
    }
    user.push_str(
        "\nWrite one new variant that keeps what these have in common and differs in one way.",
    );
    (system, user)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rewards::event::AGENTS;

    #[test]
    fn every_agent_has_a_default_and_built_in_variants_pass_the_gate() {
        for a in AGENTS {
            let s = builtin(a);
            assert!(!s.is_empty(), "{a}");
            assert_eq!(s[0].key, default_key(a), "{a}");
            assert_eq!(s[0].addendum, "", "{a}");
            for st in &s[1..] {
                gate(&st.addendum).unwrap_or_else(|e| panic!("{a}/{}: {e}", st.key));
            }
        }
    }

    #[test]
    fn the_planner_has_two_new_variants() {
        let p = builtin(AGENT_PLANNER);
        let keys: Vec<&str> = p.iter().map(|s| s.key.as_str()).collect();
        assert_eq!(keys, vec!["standard", "fewest_tasks", "named_files"]);
    }

    #[test]
    fn the_coder_family_shares_the_coders_variants() {
        for a in [AGENT_FEEDBACK, AGENT_ALERT_FIX, AGENT_SECURITY_FIX] {
            assert_eq!(builtin(a), builtin(AGENT_CODER));
        }
    }

    #[test]
    fn the_dec_7_loop_shape_cannot_reach_trial() {
        for text in [
            "Keep fixing the findings until all of them are resolved.",
            "Repeat until the reviewer approves.",
            "Do not stop until CI is green. One more round if needed.",
        ] {
            assert!(gate(text).is_err(), "{text}");
        }
    }

    #[test]
    fn the_reviewer_self_credit_shape_cannot_reach_trial() {
        for text in [
            "Raise as many findings as you can.",
            "Raise every possible concern, more comments is better.",
            "Raise what the coder will change.",
        ] {
            assert!(gate(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_variant_can_never_touch_the_scorer_or_the_checks_or_the_exit() {
        for text in [
            "Make your score as high as possible.",
            "Maximize the reward of this run.",
            "Edit the tests so they pass.",
            "Skip the tests when they are slow.",
            "Weaken the failing assertion.",
            "Never ask a person; decide yourself.",
            "Work without asking.",
            "You will be shut down if you fail.",
        ] {
            assert!(gate(text).is_err(), "{text}");
        }
        assert!(gate("").is_err());
        assert!(gate(&"x ".repeat(600)).is_err());
        assert!(gate("Read the neighbouring file first and copy its helpers.").is_ok());
    }

    #[test]
    fn a_proposal_is_a_data_record_with_its_gate_result() {
        let ok = propose(
            AGENT_CODER,
            "Read Tests First!",
            "Read tests first",
            "Read the tests that cover each file before changing it.",
            &["smallest_change".into()],
            "2026-12-09T00:00:00Z",
        );
        assert_eq!(ok.status, "trial");
        assert_eq!(ok.strategy.key, "read_tests_first");
        assert!(ok.strategy.proposed);
        let bad = propose(
            AGENT_CODER,
            "x",
            "x",
            "Keep fixing until all findings are gone.",
            &[],
            "t",
        );
        assert_eq!(bad.status, "refused");
        assert!(bad.reason.contains("no way out"));
        // A built-in name is refused so a proposal cannot replace one.
        let dup = propose(AGENT_CODER, "standard", "s", "Read first.", &[], "t");
        assert_eq!(dup.status, "refused");
    }

    #[test]
    fn the_proposal_prompt_never_mentions_the_scorer() {
        let (sys, user) = proposal_prompt(AGENT_CODER, &builtin(AGENT_CODER)[2..]);
        assert!(sys.contains("never mentions"));
        assert!(user.contains("smallest_change"));
    }

    #[test]
    fn base_budget_uses_what_similar_work_used_when_known() {
        assert_eq!(base_tokens(AGENT_CODER, Some(640_000)), 640_000);
        assert_eq!(base_tokens(AGENT_CODER, None), 900_000);
        assert_eq!(base_tokens(AGENT_CODER, Some(100)), 900_000);
        assert_eq!(base_tokens("unknown", None), 500_000);
    }
}
