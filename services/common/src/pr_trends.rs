//! The overview's two trends, read from pull request history alone (the
//! backfill reads 14 months of every author's merged and closed pull
//! requests), so they show on the first day after the backfill, with no
//! nightly snapshots:
//!
//! - every merged pull request's cycle time over 90 days, one point each;
//! - open pull requests per stage per day over 12 weeks, rebuilt from each
//!   one's opened and closed times and its stage change log (`spans`). A
//!   pull request whose change log doesn't reach back to a day still counts
//!   in that day's total, as `unknown`; `split_from` says from which day the
//!   stage split is complete.

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::pr_history::History;
use crate::pr_overview::day_of;
use crate::pr_record::{PrRecord, Span};

const DAY: i64 = 86_400;
/// Days in the open-by-stage trend.
pub const FLOW_DAYS: i64 = 84;
/// Days of merged pull requests in the cycle-time trend.
pub const CYCLE_DAYS: i64 = 90;
/// Most points the cycle-time trend sends (the newest).
pub const MAX_POINTS: usize = 800;

/// One pull request's life, as the trends read it.
pub struct Life<'a> {
    pub created_at: i64,
    /// When it closed or merged; 0 while open.
    pub closed_at: i64,
    pub spans: &'a [Span],
}

impl<'a> Life<'a> {
    pub fn of_history(h: &'a History) -> Life<'a> {
        Life {
            created_at: h.created_at,
            closed_at: if h.merged { h.merged_at } else { h.closed_at },
            spans: &h.spans,
        }
    }
    pub fn of_record(r: &'a PrRecord) -> Life<'a> {
        Life {
            created_at: r.created_at,
            closed_at: 0,
            spans: &r.spans,
        }
    }

    fn open_at(&self, t: i64) -> bool {
        self.created_at > 0 && self.created_at <= t && (self.closed_at == 0 || self.closed_at > t)
    }

    /// The stage at `t`, from the change log; None when the log doesn't
    /// reach back that far or names no stage.
    fn stage_at(&self, t: i64) -> Option<&str> {
        self.spans
            .iter()
            .filter(|s| s.from <= t)
            .max_by_key(|s| s.from)
            .map(|s| s.stage.as_str())
            .filter(|s| !s.is_empty())
    }
}

/// One day of the open-by-stage trend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowDay {
    pub day: String,
    pub stages: BTreeMap<String, u32>,
    pub total: u32,
    /// Open that day, with no stage known.
    pub unknown: u32,
}

/// Pure: open pull requests per stage at the end of each of the last
/// `FLOW_DAYS` days (today at `now`).
pub fn flow(lives: &[Life], now: i64) -> Vec<FlowDay> {
    let today_start = now - now.rem_euclid(DAY);
    (0..FLOW_DAYS)
        .rev()
        .map(|back| {
            let start = today_start - back * DAY;
            let t = if back == 0 { now } else { start + DAY - 1 };
            let mut stages: BTreeMap<String, u32> = BTreeMap::new();
            let (mut total, mut unknown) = (0, 0);
            for l in lives.iter().filter(|l| l.open_at(t)) {
                total += 1;
                match l.stage_at(t) {
                    Some(s) => *stages.entry(s.to_string()).or_default() += 1,
                    None => unknown += 1,
                }
            }
            FlowDay {
                day: day_of(start),
                stages,
                total,
                unknown,
            }
        })
        .collect()
}

/// The first day from which every later day's stage split is complete.
pub fn split_from(days: &[FlowDay]) -> Option<String> {
    let first_complete = days
        .iter()
        .rposition(|d| d.unknown > 0)
        .map(|i| i + 1)
        .unwrap_or(0);
    days.get(first_complete).map(|d| d.day.clone())
}

/// Pure: one point per pull request merged in the last `CYCLE_DAYS`, its
/// cycle time from ready for review (or opened) to merge.
pub fn cycle_points(hist: &[&History], now: i64) -> Vec<Value> {
    let mut merged: Vec<&&History> = hist
        .iter()
        .filter(|h| h.merged && h.merged_at > now - CYCLE_DAYS * DAY && h.merged_at <= now)
        .collect();
    merged.sort_by_key(|h| std::cmp::Reverse(h.merged_at));
    merged
        .into_iter()
        .take(MAX_POINTS)
        .filter_map(|h| {
            let from = if h.ready_at > 0 {
                h.ready_at
            } else {
                h.created_at
            };
            (from > 0 && h.merged_at >= from).then(|| {
                json!({
                    "key": format!("{}#{}", h.repo, h.number),
                    "repo": h.repo,
                    "number": h.number,
                    "title": h.title,
                    "merged_at": crate::pr_view::rfc3339(h.merged_at),
                    "cycle_secs": h.merged_at - from,
                    "coderhelm": h.author_type == "coderhelm",
                    // Only the kind of author, so the chart tells people's,
                    // CoderHelm's and other bots' merges apart. Never a login:
                    // a name beside a duration would time a person.
                    "author_type": match h.author_type.as_str() {
                        "coderhelm" => "coderhelm",
                        "bot" | "other_bot" => "other_bot",
                        _ => "person",
                    },
                })
            })
        })
        .collect()
}

/// The `trends` part of the overview answer.
pub fn trends(hist: &[&History], open: &[&PrRecord], now: i64) -> (Value, Vec<FlowDay>) {
    // A pull request closed, then reopened, is open now: its open record
    // stands for it, not its earlier history row.
    let open_keys: std::collections::BTreeSet<(String, u64)> = open
        .iter()
        .map(|r| (r.repo.to_ascii_lowercase(), r.number))
        .collect();
    let lives: Vec<Life> = hist
        .iter()
        .filter(|h| !open_keys.contains(&(h.repo.to_ascii_lowercase(), h.number)))
        .map(|h| Life::of_history(h))
        .chain(open.iter().map(|r| Life::of_record(r)))
        .collect();
    let days = flow(&lives, now);
    let split = split_from(&days);
    let flow_json: Vec<Value> = days
        .iter()
        .map(|d| json!({"day": d.day, "stages": d.stages, "total": d.total, "unknown": d.unknown}))
        .collect();
    let has_flow = days.iter().any(|d| d.total > 0);
    (
        json!({
            "flow": if has_flow { json!(flow_json) } else { Value::Null },
            "split_from": split,
            "merged": cycle_points(hist, now),
            "cycle_days": CYCLE_DAYS,
            "flow_days": FLOW_DAYS,
        }),
        days,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // Monday 2026-01-05 12:00 UTC.
    const NOW: i64 = 1_767_571_200 + 12 * 3_600;

    fn span(stage: &str, from: i64) -> Span {
        Span {
            who: String::new(),
            state: String::new(),
            from,
            turn: String::new(),
            stage: stage.into(),
        }
    }

    #[test]
    fn open_per_stage_comes_from_the_change_log_and_the_rest_is_counted_unknown() {
        let logged = vec![
            span("first_review", NOW - 10 * DAY),
            span("approved", NOW - 2 * DAY),
        ];
        let a = Life {
            created_at: NOW - 10 * DAY,
            closed_at: 0,
            spans: &logged,
        };
        // Backfilled: opened and merged dates, no change log.
        let b = Life {
            created_at: NOW - 30 * DAY,
            closed_at: NOW - 5 * DAY,
            spans: &[],
        };
        let days = flow(&[a, b], NOW);
        assert_eq!(days.len() as i64, FLOW_DAYS);
        let today = days.last().unwrap();
        assert_eq!(
            (today.total, today.unknown, today.stages.get("approved")),
            (1, 0, Some(&1))
        );
        let six_ago = &days[days.len() - 7];
        assert_eq!(
            (
                six_ago.total,
                six_ago.unknown,
                six_ago.stages.get("first_review")
            ),
            (2, 1, Some(&1))
        );
        // The split is complete from the day after the last day with an unknown.
        assert_eq!(
            split_from(&days),
            Some(day_of(NOW - 5 * DAY - (NOW - 5 * DAY).rem_euclid(DAY)))
        );
    }

    #[test]
    fn one_cycle_point_per_merge_in_90_days_from_ready() {
        let mut h = History {
            repo: "acme/web".into(),
            number: 7,
            author: "dependabot[bot]".into(),
            author_type: "bot".into(),
            merged: true,
            created_at: NOW - 3 * DAY,
            ready_at: NOW - 2 * DAY,
            merged_at: NOW - DAY,
            ..Default::default()
        };
        let old = History {
            merged_at: NOW - 120 * DAY,
            created_at: NOW - 121 * DAY,
            ..h.clone()
        };
        let pts = cycle_points(&[&h, &old], NOW);
        assert_eq!(pts.len(), 1);
        assert_eq!(pts[0]["cycle_secs"], DAY);
        assert!(pts[0].get("author").is_none());
        assert_eq!(pts[0]["author_type"], "other_bot");
        assert_eq!(pts[0]["coderhelm"], false);
        h.ready_at = 0;
        assert_eq!(
            cycle_points(&[&h], NOW)[0]["cycle_secs"],
            2 * DAY,
            "no ready time: from opened"
        );
    }
}
