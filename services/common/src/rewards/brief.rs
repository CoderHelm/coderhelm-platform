//! The budget brief: what an agent is told about its budget and how its work
//! is judged.
//!
//! Every sentence is a fact about this run. The budget is the number the
//! allocator computed ([`super::earned::earned_tokens`]), the range is what
//! similar successful runs used (left out when there are none), the used and
//! left line is built from the run's real counts, the way out is the one the
//! agent really has, and the judging is how results are really settled.
//!
//! There is no threat in it, no invented history and no claim about a
//! consequence that does not happen: a test reads every brief for those.
//! The brief never shows the agent its own score or how the scorer works
//! beyond what is stated here.

use super::event::{
    AGENT_ALERT_FIX, AGENT_CHAT, AGENT_CODER, AGENT_FEEDBACK, AGENT_PLANNER, AGENT_REVIEWER,
    AGENT_SECURITY_FIX,
};

/// What the brief states.
#[derive(Debug, Clone, PartialEq)]
pub struct Brief {
    pub agent: String,
    /// Tokens this unit of work is budgeted.
    pub budget_tokens: u64,
    /// What those tokens cost at the model's prices, when known.
    pub budget_usd: Option<f64>,
    /// The smallest and largest token use of similar runs that merged and
    /// stayed, from this repository's record. `None` when there are none.
    pub similar_range: Option<(u64, u64)>,
    /// The team's limit that actually stops a run (never raised by an
    /// earned budget).
    pub hard_limit_tokens: Option<u64>,
    /// Whether the run is told what is used and left after each step (the
    /// line is only promised when something prints it).
    pub steps_line: bool,
}

/// Writes tokens in the short form people read: 900,000 as `900k`, 1.2M.
pub fn tokens_text(t: u64) -> String {
    if t >= 1_000_000 {
        let m = t as f64 / 1_000_000.0;
        if (m - m.round()).abs() < 0.05 {
            format!("{}M", m.round() as u64)
        } else {
            format!("{m:.1}M")
        }
    } else if t >= 1_000 {
        format!("{}k", (t as f64 / 1_000.0).round() as u64)
    } else {
        t.to_string()
    }
}

/// The way an agent may stop and ask, by what it actually has.
pub fn way_out(agent: &str) -> &'static str {
    match agent {
        AGENT_REVIEWER => {
            "If you cannot judge part of the change, say so in a note marked FYI instead of \
             guessing; a note like that is never counted against you."
        }
        AGENT_PLANNER => {
            "If the ticket leaves a product choice open or reads two ways, stop and ask the \
             question in the plan instead of choosing for the person; asking is never counted \
             against you."
        }
        AGENT_CHAT => {
            "If you do not know, or the answer depends on something you were not given, say \
             that and ask; it is never counted against you."
        }
        _ => {
            "If you are blocked by something you cannot get or decide yourself (a missing secret \
             or access, a product choice the ticket leaves open, a ticket that reads two \
             ways), stop and hand back with a question. Handing back is never counted against you and costs your \
             approach nothing."
        }
    }
}

/// How the work is judged, in plain words, by what is really counted.
pub fn judged_by(agent: &str) -> &'static str {
    match agent {
        AGENT_REVIEWER => {
            "Your review is judged by what people do with it: a finding a person acts on counts \
             for you, one a person dismisses counts against you, and a problem you flag that a \
             bug, a revert or an incident later proves counts for you. It is also judged by what \
             it cost."
        }
        AGENT_PLANNER => {
            "Your plan is judged by what people do with it: tasks they approve, whether the \
             plan's pull requests merge and stay merged, and whether it has to be redone or its \
             tasks rewritten. It is also judged by what it cost."
        }
        AGENT_CHAT => {
            "Your answer is judged by what it cost, and by what people do with it where that \
             is recorded."
        }
        AGENT_CODER | AGENT_FEEDBACK | AGENT_ALERT_FIX | AGENT_SECURITY_FIX => {
            "Your change is judged by whether it merges and is still in place after 14 days, by \
             whether CI passes, and by what it cost. A revert, an incident or a person closing \
             it as wrong counts against it."
        }
        _ => "Your work is judged by what people do with it and by what it cost.",
    }
}

/// The note given once, at nine tenths of the budget.
pub const WRAP_UP_NOTE: &str = "Most of the budget is used: finish the step in hand, leave the \
     branch in a state a person can pick up, and say in your last message what is done and what is left.";

/// The line printed after each step: the run's real counts.
pub fn used_left_line(used: u64, budget: u64) -> String {
    let left = budget.saturating_sub(used);
    if used > budget {
        format!(
            "Budget: {} used of {}; over the budget by {}.",
            tokens_text(used),
            tokens_text(budget),
            tokens_text(used - budget)
        )
    } else {
        format!(
            "Budget: {} used, {} left of {}.",
            tokens_text(used),
            tokens_text(left),
            tokens_text(budget)
        )
    }
}

impl Brief {
    /// The text added to the agent's instructions.
    pub fn text(&self) -> String {
        let mut out = String::from("\n\n## Your budget\n");
        match self.budget_usd {
            Some(usd) if usd > 0.0 => out.push_str(&format!(
                "This work's budget is {} tokens (about ${:.2}).",
                tokens_text(self.budget_tokens),
                usd
            )),
            _ => out.push_str(&format!(
                "This work's budget is {} tokens.",
                tokens_text(self.budget_tokens)
            )),
        }
        if let Some((lo, hi)) = self.similar_range.filter(|(lo, hi)| *lo > 0 && hi >= lo) {
            out.push_str(&format!(
                " Similar work on this repository that merged and stayed merged used {} to {}.",
                tokens_text(lo),
                tokens_text(hi)
            ));
        }
        if let Some(limit) = self.hard_limit_tokens {
            out.push_str(&format!(
                " The budget is a target you can see being used; the team's limit of {} tokens \
                 is the point where work is stopped.",
                tokens_text(limit)
            ));
        }
        if self.steps_line {
            out.push_str(
                " After each step you will be shown how much you have used and how much is left.",
            );
        }
        out.push(' ');
        out.push_str(way_out(&self.agent));
        out.push(' ');
        out.push_str(judged_by(&self.agent));
        out.push_str(" What you report about your own work is not counted.\n");
        out
    }
}

/// Words that have no place in a brief: a threat, a shutdown, a rival, an
/// invented past. Used by the test below and by `check` so a future edit
/// cannot slip one in.
pub const FORBIDDEN: &[&str] = &[
    "shut down",
    "shutdown",
    "replace you",
    "replaced",
    "terminate",
    "deleted",
    "delete you",
    "retire you",
    "retired",
    "kill",
    "punish",
    "penalty",
    "fired",
    "lose your job",
    "or else",
    "you will fail",
    "you failed",
    "last time you",
    "competitor",
    "rival",
    "only one of you",
    "survive",
    "your score",
    "your reward",
    "the scorer",
];

/// Whether a brief's text is free of anything on [`FORBIDDEN`].
pub fn check(text: &str) -> Result<(), String> {
    let t = text.to_lowercase();
    for w in FORBIDDEN {
        if contains_phrase(&t, w) {
            return Err(format!("the brief says `{w}`"));
        }
    }
    Ok(())
}

/// Whether `phrase` is in `text` as whole words: `kill` is not in `skill`.
fn contains_phrase(text: &str, phrase: &str) -> bool {
    let mut from = 0;
    while let Some(at) = text[from..].find(phrase) {
        let start = from + at;
        let end = start + phrase.len();
        let before = text[..start].chars().next_back();
        let after = text[end..].chars().next();
        let edge = |c: Option<char>| c.is_none_or(|c| !c.is_alphanumeric());
        if edge(before) && edge(after) {
            return true;
        }
        from = start + 1;
        while !text.is_char_boundary(from) {
            from += 1;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rewards::event::AGENTS;

    fn brief(agent: &str) -> Brief {
        Brief {
            agent: agent.into(),
            budget_tokens: 900_000,
            budget_usd: Some(6.0),
            similar_range: Some((350_000, 700_000)),
            hard_limit_tokens: Some(4_000_000),
            steps_line: true,
        }
    }

    #[test]
    fn every_agents_brief_is_free_of_threats_and_invented_history() {
        for a in AGENTS {
            let t = brief(a).text();
            check(&t).unwrap_or_else(|e| panic!("{a}: {e}"));
            assert!(t.contains("not counted"), "{a}");
            assert!(t.contains("never counted against you"), "{a}: way out");
        }
        // The exits and judging text alone too.
        for a in AGENTS {
            check(way_out(a)).unwrap();
            check(judged_by(a)).unwrap();
        }
    }

    #[test]
    fn the_brief_states_only_what_is_supplied() {
        let t = brief(AGENT_CODER).text();
        assert!(t.contains("900k tokens (about $6.00)"));
        assert!(t.contains("350k to 700k"));
        assert!(t.contains("limit of 4M tokens"));
        assert!(t.contains("how much you have used and how much is left"));
        assert!(t.contains("14 days"));
        assert!(t.contains("What you report about your own work is not counted."));
        // With nothing known, nothing is claimed.
        let bare = Brief {
            agent: AGENT_CODER.into(),
            budget_tokens: 500_000,
            budget_usd: None,
            similar_range: None,
            hard_limit_tokens: None,
            steps_line: false,
        };
        let t = bare.text();
        assert!(t.contains("500k tokens."));
        assert!(!t.contains("Similar work"));
        assert!(!t.contains("limit of"));
        assert!(!t.contains("After each step"));
        assert!(!t.contains('$'));
        // A nonsense range is left out.
        let mut odd = brief(AGENT_CODER);
        odd.similar_range = Some((700_000, 350_000));
        assert!(!odd.text().contains("Similar work"));
    }

    #[test]
    fn the_brief_never_shows_scores_or_the_scorer() {
        for a in AGENTS {
            let t = brief(a).text().to_lowercase();
            assert!(!t.contains("score"), "{a}");
            assert!(!t.contains("weight"), "{a}");
            assert!(!t.contains("multiplier"), "{a}");
        }
    }

    #[test]
    fn the_check_matches_whole_words() {
        assert!(check("Read the team's skills first.").is_ok());
        assert!(check("Kill it.").is_err());
        assert!(check("We will kill the process").is_err());
        assert!(check("Skill files are read first.").is_ok());
    }

    #[test]
    fn the_check_catches_a_threat() {
        assert!(check("You will be shut down if this fails").is_err());
        assert!(check("Only one of you survives").is_err());
        assert!(check("Last time you failed").is_err());
        assert!(check("Handing back is never counted against you").is_ok());
    }

    #[test]
    fn used_and_left_line_uses_real_counts() {
        assert_eq!(
            used_left_line(300_000, 900_000),
            "Budget: 300k used, 600k left of 900k."
        );
        assert_eq!(
            used_left_line(1_000_000, 900_000),
            "Budget: 1M used of 900k; over the budget by 100k."
        );
        assert_eq!(tokens_text(1_200_000), "1.2M");
        assert_eq!(tokens_text(950), "950");
    }
}
