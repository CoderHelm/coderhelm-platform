//! The limits that stop a run from spending without end, and the pure
//! decisions behind them.
//!
//! A run's rounds, resumes, feedback passes and self-heal all draw on the
//! same allowance ([`RunLimits`]), and nothing a webhook, the pull request
//! watch or a delayed resume does gives a round a fresh one:
//!
//! - `run_tokens`: new input plus output tokens in one run's whole life.
//! - `day_tokens`: the same tokens in one run in one UTC day, so a run
//!   that loops stops within the day even when its life total is far off.
//! - `stale_pr_days`: a run whose pull request has had no word from a
//!   person for this many days starts no new model work by itself; a
//!   person's comment or Retry is what starts it again.
//!
//! The team sets all three in its token limit settings item
//! ([`crate::token_limits::SETTINGS_SK`]); a missing field or 0 is the
//! default. The defaults come from what real runs use: a whole team's day
//! is usually well under `run_tokens`, and a run that loops has used many
//! times that.
//!
//! [`RoundGuard`] is the ping-pong stop: a round started again on the same
//! commit for the same findings is not "progress", so after
//! [`MAX_SAME_ROUNDS`] of them the run goes to a person.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

/// Settings item field: new input plus output tokens in one run's life.
pub const FIELD_RUN_TOKENS: &str = "max_run_tokens";
/// Settings item field: the same tokens in one run in one UTC day.
pub const FIELD_DAY_TOKENS: &str = "max_run_day_tokens";
/// Settings item field: days without a person's word before a run's pull
/// request is left alone.
pub const FIELD_STALE_DAYS: &str = "stale_pr_days";

/// A run's whole life, in new input plus output tokens.
pub const DEFAULT_RUN_TOKENS: u64 = 4_000_000;
/// One run in one UTC day.
pub const DEFAULT_DAY_TOKENS: u64 = 2_000_000;
/// Days of silence from people before a pull request is left alone.
pub const DEFAULT_STALE_DAYS: u32 = 14;

/// Rounds on the same commit for the same findings before the run stops.
pub const MAX_SAME_ROUNDS: u32 = 2;

/// A team's limits for its runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLimits {
    pub run_tokens: u64,
    pub day_tokens: u64,
    pub stale_days: u32,
}

impl Default for RunLimits {
    fn default() -> Self {
        Self {
            run_tokens: DEFAULT_RUN_TOKENS,
            day_tokens: DEFAULT_DAY_TOKENS,
            stale_days: DEFAULT_STALE_DAYS,
        }
    }
}

fn num(item: &HashMap<String, AttributeValue>, k: &str) -> Option<u64> {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .filter(|f| *f >= 1.0)
        .map(|f| f as u64)
}

impl RunLimits {
    /// The team's limits from its settings item; a field that is missing
    /// or 0 keeps the default.
    pub fn from_item(item: Option<&HashMap<String, AttributeValue>>) -> Self {
        let d = Self::default();
        let Some(item) = item else { return d };
        Self {
            run_tokens: num(item, FIELD_RUN_TOKENS).unwrap_or(d.run_tokens),
            day_tokens: num(item, FIELD_DAY_TOKENS).unwrap_or(d.day_tokens),
            stale_days: num(item, FIELD_STALE_DAYS)
                .map(|n| n.min(3650) as u32)
                .unwrap_or(d.stale_days),
        }
    }

    /// Whether `body` (a settings request) sets any of the three.
    pub fn in_body(body: &serde_json::Value) -> bool {
        [FIELD_RUN_TOKENS, FIELD_DAY_TOKENS, FIELD_STALE_DAYS]
            .iter()
            .any(|k| body.get(k).is_some())
    }
}

/// Why a round does not start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoundStop {
    /// The same commit and the same findings, `rounds` rounds in a row.
    SameFindings { rounds: u32 },
    /// No person has touched the pull request for `days` days.
    OldPr { days: i64 },
}

impl RoundStop {
    /// The stop's code on the run (`loop_stop_reason`).
    pub fn code(&self) -> &'static str {
        match self {
            RoundStop::SameFindings { .. } => "ping_pong",
            RoundStop::OldPr { .. } => "old_pr",
        }
    }

    /// The plain words on the run page.
    pub fn reason(&self) -> String {
        match self {
            RoundStop::SameFindings { rounds } => format!(
                "CoderHelm stopped this run: it took {rounds} rounds on the same commit for the \
                 same findings and nothing it changed resolved them, so another round would only \
                 repeat the last. The work is on the pull request. Press Retry on the run to start \
                 it again from there, or fix the findings by hand."
            ),
            RoundStop::OldPr { days } => format!(
                "CoderHelm left this pull request alone: nobody has touched it for {days} days, so \
                 it starts no new work on its own. The work is on the pull request. Comment on it \
                 or press Retry on the run to start it again."
            ),
        }
    }
}

/// What the ping-pong stop remembers on the run (`round_guard`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoundGuard {
    /// The last round's fingerprint: its kind, the commit and the findings.
    #[serde(default)]
    pub key: String,
    /// Rounds in a row with that fingerprint.
    #[serde(default)]
    pub rounds: u32,
    /// The round number last counted: a round parked and resumed keeps its
    /// number and is counted once.
    #[serde(default)]
    pub number: u32,
}

/// A fingerprint of a round: its kind, the commit it starts from and the
/// findings it was asked to fix, without the digits and spacing that change
/// between two readings of the same finding (line numbers, times, ids).
pub fn fingerprint(kind: &str, head: &str, findings: &str) -> String {
    use std::hash::{Hash, Hasher};
    let words: String = findings
        .chars()
        .filter(|c| !c.is_ascii_digit())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    let mut h = std::collections::hash_map::DefaultHasher::new();
    words.hash(&mut h);
    format!("{kind}:{head}:{:x}", h.finish())
}

impl RoundGuard {
    /// Round `number` is about to start with `key`. `Some(stop)` when it is
    /// the round after [`MAX_SAME_ROUNDS`] on the same fingerprint; the
    /// state is updated either way.
    pub fn admit(&mut self, key: &str, number: u32) -> Option<RoundStop> {
        if self.key == key {
            if number != self.number {
                if self.rounds >= MAX_SAME_ROUNDS {
                    return Some(RoundStop::SameFindings {
                        rounds: self.rounds,
                    });
                }
                self.rounds += 1;
                self.number = number;
            }
            return None;
        }
        self.key = key.to_string();
        self.rounds = 1;
        self.number = number;
        None
    }
}

/// Whether a round the run starts by itself is held off because no person
/// has touched the pull request for `stale_days` days. `last_person` and
/// `now` are RFC 3339; a time that can't be read holds nothing off. A
/// round a person asked for (their comment) is never held.
pub fn old_pr(
    person_started: bool,
    last_person: &str,
    now: &str,
    stale_days: u32,
) -> Option<RoundStop> {
    if person_started || stale_days == 0 {
        return None;
    }
    let last = chrono::DateTime::parse_from_rfc3339(last_person).ok()?;
    let now = chrono::DateTime::parse_from_rfc3339(now).ok()?;
    let days = now.signed_duration_since(last).num_days();
    (days >= i64::from(stale_days)).then_some(RoundStop::OldPr { days })
}

/// A team's day usage that is several times its normal one.
pub const ALARM_FACTOR: u64 = 3;
/// Days of history the normal is read from.
pub const ALARM_DAYS: usize = 14;
/// The fewest prior days with usage before the normal means anything.
pub const ALARM_MIN_DAYS: usize = 3;
/// Below this a day is too small to alarm on, whatever the ratio.
pub const ALARM_FLOOR_TOKENS: u64 = 500_000;

/// The median of `days` (earlier days' new tokens), `None` below
/// [`ALARM_MIN_DAYS`] days with usage.
pub fn trailing_median(days: &[u64]) -> Option<u64> {
    let mut used: Vec<u64> = days.iter().copied().filter(|d| *d > 0).collect();
    if used.len() < ALARM_MIN_DAYS {
        return None;
    }
    used.sort_unstable();
    let mid = used.len() / 2;
    Some(if used.len() % 2 == 1 {
        used[mid]
    } else {
        (used[mid - 1] + used[mid]) / 2
    })
}

/// `Some(median)` when `today` is over [`ALARM_FACTOR`] times the team's
/// trailing median (and over the floor): the day to tell the admins about.
pub fn usage_alarm(today: u64, earlier_days: &[u64]) -> Option<u64> {
    let median = trailing_median(earlier_days)?;
    (today >= ALARM_FLOOR_TOKENS && today > median.saturating_mul(ALARM_FACTOR)).then_some(median)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(k: &str, v: &str) -> HashMap<String, AttributeValue> {
        HashMap::from([(k.to_string(), AttributeValue::N(v.to_string()))])
    }

    #[test]
    fn a_team_setting_replaces_the_default_and_zero_keeps_it() {
        assert_eq!(RunLimits::from_item(None), RunLimits::default());
        let l = RunLimits::from_item(Some(&item(FIELD_RUN_TOKENS, "1000000")));
        assert_eq!(l.run_tokens, 1_000_000);
        assert_eq!(l.day_tokens, DEFAULT_DAY_TOKENS);
        let l = RunLimits::from_item(Some(&item(FIELD_STALE_DAYS, "0")));
        assert_eq!(l.stale_days, DEFAULT_STALE_DAYS);
        assert!(RunLimits::in_body(
            &serde_json::json!({ "stale_pr_days": 7 })
        ));
        assert!(!RunLimits::in_body(&serde_json::json!({ "max_tokens": 7 })));
    }

    #[test]
    fn the_same_findings_on_the_same_commit_stop_after_two_rounds() {
        let key = fingerprint("review_fix", "abc123", "Missing check (`a.rs:10`)");
        // The same finding read again, its line moved: the same fingerprint.
        let again = fingerprint("review_fix", "abc123", "Missing  check (`a.rs:12`)");
        assert_eq!(key, again);
        let mut g = RoundGuard::default();
        assert_eq!(g.admit(&key, 1), None);
        // The same round parked and resumed counts once.
        assert_eq!(g.admit(&key, 1), None);
        assert_eq!(g.admit(&again, 2), None);
        assert_eq!(
            g.admit(&key, 3),
            Some(RoundStop::SameFindings { rounds: 2 })
        );
        // Still stopped on the next ask: it never counts back down.
        assert!(g.admit(&key, 4).is_some());
    }

    #[test]
    fn a_push_or_a_new_finding_is_progress() {
        let mut g = RoundGuard::default();
        let a = fingerprint("review_fix", "abc", "Missing check");
        let b = fingerprint("review_fix", "def", "Missing check");
        let c = fingerprint("review_fix", "def", "Unused import");
        assert_eq!(g.admit(&a, 1), None);
        assert_eq!(g.admit(&a, 2), None);
        // The head moved: a new count.
        assert_eq!(g.admit(&b, 3), None);
        assert_eq!(g.admit(&b, 4), None);
        assert_eq!(g.admit(&c, 5), None);
        assert_eq!(g.rounds, 1);
    }

    #[test]
    fn an_old_pull_request_waits_for_a_person() {
        let now = "2026-12-07T12:00:00Z";
        assert_eq!(old_pr(false, "2026-11-24T12:00:00Z", now, 14), None);
        assert_eq!(
            old_pr(false, "2026-11-20T12:00:00Z", now, 14),
            Some(RoundStop::OldPr { days: 17 })
        );
        // A person's own ask is never held, nor an unreadable time.
        assert_eq!(old_pr(true, "2026-01-01T00:00:00Z", now, 14), None);
        assert_eq!(old_pr(false, "", now, 14), None);
        assert!(RoundStop::OldPr { days: 17 }.reason().contains("17 days"));
    }

    #[test]
    fn a_day_several_times_the_normal_alarms_once_there_is_a_normal() {
        let normal = [900_000, 1_100_000, 1_000_000, 0, 1_200_000];
        assert_eq!(trailing_median(&normal), Some(1_050_000));
        assert_eq!(usage_alarm(3_000_000, &normal), None);
        assert_eq!(usage_alarm(3_300_000, &normal), Some(1_050_000));
        // Too little history, or a day under the floor, never alarms.
        assert_eq!(usage_alarm(9_000_000, &[1_000_000, 1_000_000]), None);
        assert_eq!(usage_alarm(400_000, &[10_000, 20_000, 30_000]), None);
    }
}
