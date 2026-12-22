//! Tokens Claude used on a person's machine, on their own Claude plan.
//!
//! They are kept beside a run, never in it: a run's own token and cost
//! fields count what CoderHelm's cloud used, and every limit, budget and
//! bill reads only those. A machine's tokens have no price here.
//!
//! The machine reports each Claude session's tokens as a progress summary
//! ([`crate::progress::Summary::Usage`]). A summary is taken once: its `seq`
//! moves in the same write as these numbers, so a report sent twice adds
//! nothing.

use serde::{Deserialize, Serialize};

use crate::run::RoundKind;

/// Tokens by what they were.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Tokens {
    /// Input read for the first time. From a runner that doesn't split its
    /// input this holds all of it, and `split` is false.
    pub input_tokens: u64,
    /// Input read again from the cache.
    pub cache_read_tokens: u64,
    pub output_tokens: u64,
    /// All of them.
    pub total_tokens: u64,
}

impl Tokens {
    pub fn new(input: u64, cache_read: u64, output: u64) -> Self {
        Tokens {
            input_tokens: input,
            cache_read_tokens: cache_read,
            output_tokens: output,
            total_tokens: input.saturating_add(cache_read).saturating_add(output),
        }
    }

    pub fn add(&mut self, o: &Tokens) {
        *self = Tokens::new(
            self.input_tokens.saturating_add(o.input_tokens),
            self.cache_read_tokens.saturating_add(o.cache_read_tokens),
            self.output_tokens.saturating_add(o.output_tokens),
        );
    }
}

/// One round's tokens on the machine.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct StepTokens {
    pub round: u32,
    /// What the round did: `plan`, `initial` (the code), `ci_fix`...
    pub kind: RoundKind,
    /// The model Claude Code ran, when the machine said it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(flatten)]
    pub tokens: Tokens,
    /// Whether the machine told new input and cache reads apart. A runner
    /// from before it did reports them together, as `input_tokens`.
    pub split: bool,
    /// Claude sessions counted in it.
    pub sessions: u32,
}

/// A run's tokens on the person's Claude plan: every round, and their sum.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MachineUsage {
    #[serde(flatten)]
    pub total: Tokens,
    /// Every round told new input and cache reads apart.
    pub split: bool,
    #[serde(default)]
    pub steps: Vec<StepTokens>,
}

/// What one Claude session reported.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// All input, cache reads included.
    pub input_tokens: u64,
    /// The part of it read from the cache, when the runner says it.
    pub cache_read_tokens: Option<u64>,
    pub output_tokens: u64,
    pub model: String,
}

impl MachineUsage {
    pub fn is_empty(&self) -> bool {
        self.steps.iter().all(|s| s.tokens.total_tokens == 0)
    }

    fn step(&mut self, round: u32, kind: RoundKind) -> &mut StepTokens {
        let at = match self
            .steps
            .iter()
            .position(|s| s.round == round && s.kind == kind)
        {
            Some(i) => i,
            None => {
                self.steps.push(StepTokens {
                    round,
                    kind,
                    split: true,
                    ..Default::default()
                });
                self.steps.len() - 1
            }
        };
        &mut self.steps[at]
    }

    /// The round started on `model`.
    pub fn started(&mut self, round: u32, kind: RoundKind, model: &str) {
        if !model.trim().is_empty() {
            self.step(round, kind).model = model.trim().to_string();
        }
    }

    /// Adds one session's report to its round. The caller takes each report
    /// once (its `seq`).
    pub fn take(&mut self, round: u32, kind: RoundKind, r: &Report) {
        let read = r.cache_read_tokens.unwrap_or(0).min(r.input_tokens);
        let s = self.step(round, kind);
        s.tokens
            .add(&Tokens::new(r.input_tokens - read, read, r.output_tokens));
        s.split = s.split && r.cache_read_tokens.is_some();
        s.sessions = s.sessions.saturating_add(1);
        if !r.model.trim().is_empty() {
            s.model = r.model.trim().to_string();
        }
        self.sum();
    }

    fn sum(&mut self) {
        let mut t = Tokens::default();
        for s in &self.steps {
            t.add(&s.tokens);
        }
        self.total = t;
        self.split = self
            .steps
            .iter()
            .filter(|s| s.sessions > 0)
            .all(|s| s.split);
    }
}

/// `GET /api/runs/{run_id}/local`'s `usage`: the run's tokens in the two
/// places, never added together.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunUsage {
    /// On the person's Claude plan. They count toward none of the team's
    /// limits.
    pub claude_plan: MachineUsage,
    /// In CoderHelm's cloud, on the team's model key.
    pub cloud: CloudTokens,
}

/// A run's own tokens, in CoderHelm's cloud.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CloudTokens {
    pub input_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(input: u64, read: Option<u64>, out: u64) -> Report {
        Report {
            input_tokens: input,
            cache_read_tokens: read,
            output_tokens: out,
            model: String::new(),
        }
    }

    #[test]
    fn rounds_add_up_and_keep_their_parts() {
        let mut u = MachineUsage::default();
        u.started(0, RoundKind::Plan, "claude-opus-5-5");
        u.take(0, RoundKind::Plan, &report(1000, Some(900), 50));
        u.take(1, RoundKind::Initial, &report(5000, Some(4000), 700));
        // A round's second session adds to it.
        u.take(1, RoundKind::Initial, &report(100, Some(0), 10));
        assert_eq!(u.total, Tokens::new(1200, 4900, 760));
        assert_eq!(u.total.total_tokens, 6860);
        assert!(u.split);
        assert_eq!(u.steps.len(), 2);
        assert_eq!(u.steps[0].model, "claude-opus-5-5");
        assert_eq!(u.steps[1].sessions, 2);
    }

    #[test]
    fn an_older_runner_counts_all_input_together_and_says_so() {
        let mut u = MachineUsage::default();
        u.take(1, RoundKind::Initial, &report(5000, None, 700));
        assert_eq!(u.total, Tokens::new(5000, 0, 700));
        assert!(!u.split);
    }

    #[test]
    fn it_reads_back_as_written() {
        let mut u = MachineUsage::default();
        u.take(2, RoundKind::CiFix, &report(10, Some(4), 3));
        let j = serde_json::to_string(&u).unwrap();
        assert_eq!(serde_json::from_str::<MachineUsage>(&j).unwrap(), u);
        assert!(!j.contains("cost") && !j.contains("usd"));
    }
}
