//! Navigator's sprint forecast from the team's real pace.
//!
//! The pace is how many tickets the team finished per working day in its last
//! closed sprints (Jira's own record, people's tickets and CoderHelm's alike).
//! It is applied to the open tickets of this sprint by where they are: tickets
//! in review and being built count as likely, and the ones not started count
//! only as far as the pace says there is room. Too little history says so
//! and forecasts nothing, never a zero.
//!
//! What is at risk is what the forecast leaves out, so the two always agree:
//! the number at risk is exactly the shortfall, and it is named from the
//! stuck tickets first, then the not-started tickets lowest in the order.

use chrono::{Datelike, TimeZone, Utc, Weekday};
use serde_json::{json, Value};

use crate::course_model::Stage;

/// Past sprints needed before a pace means anything, and the finished tickets
/// they must hold between them.
pub const MIN_SPRINTS: usize = 2;
pub const MIN_FINISHED: u32 = 8;

/// One closed sprint: when it ran (unix seconds) and how many tickets were
/// finished in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PastSprint {
    pub start: i64,
    pub end: i64,
    pub done: u32,
}

/// The past sprints out of the Jira app's answer (`team_sprint.pace.sprints`).
pub fn past_sprints_of(v: &Value) -> Vec<PastSprint> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| {
            Some(PastSprint {
                start: s["start"].as_i64()?,
                end: s["end"].as_i64()?,
                done: s["done"].as_u64().unwrap_or(0).min(u32::MAX as u64) as u32,
            })
        })
        .collect()
}

/// Whole working days (Monday to Friday) in `[from, to)`, by calendar day.
pub fn working_days(from: i64, to: i64) -> u32 {
    if to <= from {
        return 0;
    }
    let (Some(a), Some(b)) = (
        Utc.timestamp_opt(from, 0).single(),
        Utc.timestamp_opt(to, 0).single(),
    ) else {
        return 0;
    };
    let mut d = a.date_naive();
    let last = b.date_naive();
    let mut n = 0;
    // The end day counts when the sprint runs into it (its time is after midnight).
    while d <= last {
        if !matches!(d.weekday(), Weekday::Sat | Weekday::Sun) {
            n += 1;
        }
        d = match d.succ_opt() {
            Some(x) => x,
            None => break,
        };
    }
    n
}

/// The team's pace: tickets finished per working day.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rate {
    pub per_day: f64,
    pub sprints: usize,
    pub finished: u32,
}

/// The pace of the past sprints, or `None` when there is too little history.
pub fn rate_of(past: &[PastSprint]) -> Option<Rate> {
    let usable: Vec<&PastSprint> = past
        .iter()
        .filter(|s| working_days(s.start, s.end) > 0)
        .collect();
    let finished: u32 = usable.iter().map(|s| s.done).sum();
    let days: u32 = usable.iter().map(|s| working_days(s.start, s.end)).sum();
    if usable.len() < MIN_SPRINTS || finished < MIN_FINISHED || days == 0 {
        return None;
    }
    Some(Rate {
        per_day: finished as f64 / days as f64,
        sprints: usable.len(),
        finished,
    })
}

/// One ticket of the sprint as the forecast reads it, in the order the board
/// shows them. `stuck` is why it is stuck, when it is.
#[derive(Debug, Clone)]
pub struct Item {
    pub key: String,
    pub stage: Stage,
    pub stuck: Option<String>,
}

fn finished(s: Stage) -> bool {
    matches!(s, Stage::Merged | Stage::Deployed | Stage::DoneNoCode)
}

/// The forecast, as the page's JSON fields (merged into `forecast`).
///
/// `share` is the part of the sprint the items are (1.0 for everyone's
/// tickets): the pace belongs to the whole team, so a person's own view gets
/// that part of it.
pub fn forecast(
    items: &[Item],
    past: Option<&[PastSprint]>,
    share: f64,
    now: i64,
    end: i64,
) -> Value {
    let total = items.len();
    let done = items.iter().filter(|i| finished(i.stage)).count();
    let days_left = if end > now {
        ((end - now) as f64 / 86_400.0).ceil() as i64
    } else {
        0
    };
    let work_left = working_days(now, end);
    let rate = past.and_then(rate_of);
    let (Some(rate), true) = (rate, end > 0) else {
        let basis = match (past, end > 0) {
            (_, false) => "Not enough history to forecast yet: this sprint has no end date.",
            (None, _) => "Not enough history to forecast yet: the past sprints could not be read.",
            _ => "Not enough history to forecast yet: it needs at least two finished sprints.",
        };
        return json!({
            "total": total, "done": done, "likely_done": Value::Null, "at_risk": [],
            "unknown": 0, "unknown_items": [], "days_left": days_left, "workdays_left": work_left,
            "pace": {"state": "thin"}, "basis": basis,
        });
    };
    let share = share.clamp(0.0, 1.0);
    let open: Vec<&Item> = items.iter().filter(|i| !finished(i.stage)).collect();
    let in_flight = open
        .iter()
        .filter(|i| matches!(i.stage, Stage::Building | Stage::InReview))
        .count();
    let capacity = (rate.per_day * work_left as f64 * share).round() as usize;
    // Everything in review or being built counts; the rest only as far as the
    // pace says there is room.
    let likely_open = in_flight.max(capacity.min(open.len()));
    let shortfall = open.len() - likely_open;
    let mut at_risk: Vec<Value> = Vec::new();
    if shortfall > 0 {
        let not_started = |i: &&Item| matches!(i.stage, Stage::ToPlan | Stage::Ready);
        let stuck_first = open
            .iter()
            .copied()
            .filter(|i| i.stuck.is_some() && i.stage != Stage::InReview);
        let mut picked: Vec<&Item> = Vec::new();
        for i in stuck_first.chain(open.iter().rev().copied().filter(not_started)) {
            if picked.len() == shortfall {
                break;
            }
            if !picked.iter().any(|p| p.key == i.key) {
                picked.push(i);
            }
        }
        for i in picked {
            let reason = match &i.stuck {
                Some(why) => {
                    format!("Stuck, and the sprint does not have room for everything: {why}")
                }
                None => "Not started, and low in the order.".to_string(),
            };
            at_risk.push(json!({"key": i.key, "reason": reason}));
        }
    }
    let likely_done = total - at_risk.len();
    json!({
        "total": total,
        "done": done,
        "likely_done": likely_done,
        "at_risk": at_risk,
        "unknown": 0,
        "unknown_items": [],
        "days_left": days_left,
        "workdays_left": work_left,
        "pace": {
            "state": "ok",
            "per_day": (rate.per_day * 10.0).round() / 10.0,
            "sprints": rate.sprints,
            "finished": rate.finished,
        },
        "basis": format!(
            "From the last {} {}: about {:.1} tickets closed a working day.",
            rate.sprints,
            if rate.sprints == 1 { "sprint" } else { "sprints" },
            rate.per_day
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // 2026-10-05 is a Monday: a two-week sprint of ten working days.
    const MON: i64 = 1_791_158_400;
    const DAY: i64 = 86_400;

    fn sprint(n: i64, done: u32) -> PastSprint {
        PastSprint {
            start: MON + n * 14 * DAY,
            end: MON + (n * 14 + 13) * DAY,
            done,
        }
    }

    fn item(key: &str, stage: Stage, stuck: Option<&str>) -> Item {
        Item {
            key: key.into(),
            stage,
            stuck: stuck.map(str::to_string),
        }
    }

    /// 7 in review, 11 building, 36 not started (the owner's sprint).
    fn big_sprint() -> Vec<Item> {
        let mut v = Vec::new();
        for n in 0..7 {
            v.push(item(&format!("A-{n}"), Stage::InReview, None));
        }
        for n in 7..18 {
            v.push(item(&format!("A-{n}"), Stage::Building, None));
        }
        for n in 18..54 {
            v.push(item(&format!("A-{n}"), Stage::Ready, None));
        }
        v
    }

    #[test]
    fn working_days_skip_weekends() {
        assert_eq!(working_days(MON, MON + 14 * DAY - 1), 10);
        assert_eq!(working_days(MON + 5 * DAY, MON + 6 * DAY), 0);
        assert_eq!(working_days(MON, MON), 0);
    }

    #[test]
    fn enough_history_gives_a_pace_of_tickets_per_working_day() {
        let r = rate_of(&[sprint(0, 26), sprint(1, 26), sprint(2, 26)]).unwrap();
        assert_eq!(r.sprints, 3);
        assert!((r.per_day - 2.6).abs() < 0.01, "{}", r.per_day);
    }

    #[test]
    fn too_little_history_forecasts_nothing_never_zero() {
        // One sprint, then two sprints with almost nothing finished.
        for past in [
            vec![sprint(0, 30)],
            vec![sprint(0, 2), sprint(1, 3)],
            vec![],
        ] {
            let v = forecast(
                &big_sprint(),
                Some(&past),
                1.0,
                MON + 100 * DAY,
                MON + 111 * DAY,
            );
            assert!(v["likely_done"].is_null());
            assert_eq!(v["at_risk"], json!([]));
            assert!(v["basis"]
                .as_str()
                .unwrap()
                .starts_with("Not enough history to forecast yet"));
            assert_eq!(v["pace"]["state"], "thin");
        }
        let unread = forecast(&big_sprint(), None, 1.0, MON, MON + 11 * DAY);
        assert!(unread["likely_done"].is_null());
    }

    #[test]
    fn a_sprint_mostly_done_by_people_does_not_forecast_zero() {
        // Nothing is a CoderHelm run: every ticket is a person's, yet the
        // pace of the team's finished tickets still gives a forecast.
        let past = [sprint(0, 26), sprint(1, 26), sprint(2, 26)];
        // Thursday 2026-12-10 12:00 UTC to Monday 2026-12-21: 8 working days.
        let now = 1_796_904_000;
        let v = forecast(
            &big_sprint(),
            Some(&past),
            1.0,
            now,
            now + 11 * DAY - 12 * 3600,
        );
        assert_eq!(v["workdays_left"], 8);
        assert_eq!(v["days_left"], 11);
        let likely = v["likely_done"].as_u64().unwrap();
        // 2.6 a day over 8 days is about 21 tickets: more than the 18 in
        // flight, far less than all 54.
        assert_eq!(likely, 21);
        assert!(v["basis"]
            .as_str()
            .unwrap()
            .contains("last 3 sprints: about 2.6 tickets"));
    }

    #[test]
    fn at_risk_is_exactly_what_the_forecast_leaves_out() {
        let past = [sprint(0, 26), sprint(1, 26), sprint(2, 26)];
        let now = 1_796_904_000;
        let items = big_sprint();
        let v = forecast(&items, Some(&past), 1.0, now, now + 11 * DAY);
        let at_risk = v["at_risk"].as_array().unwrap();
        assert_eq!(
            at_risk.len() as u64 + v["likely_done"].as_u64().unwrap(),
            v["total"].as_u64().unwrap()
        );
        // The not-started tickets lowest in the order, the last one first.
        assert_eq!(at_risk[0]["key"], "A-53");
        assert!(at_risk
            .iter()
            .all(|r| r["reason"].as_str().unwrap().contains("Not started")));
    }

    #[test]
    fn stuck_tickets_are_named_before_the_ones_low_in_the_order() {
        let past = [sprint(0, 26), sprint(1, 26), sprint(2, 26)];
        let now = 1_796_904_000;
        let mut items = big_sprint();
        items[20].stuck = Some("waiting on a decision".into());
        let v = forecast(&items, Some(&past), 1.0, now, now + 11 * DAY);
        let at_risk = v["at_risk"].as_array().unwrap();
        assert_eq!(at_risk[0]["key"], "A-20");
        assert!(at_risk[0]["reason"]
            .as_str()
            .unwrap()
            .contains("waiting on a decision"));
    }

    #[test]
    fn nothing_is_at_risk_only_when_the_forecast_covers_the_sprint() {
        let past = [sprint(0, 26), sprint(1, 26), sprint(2, 26)];
        let now = 1_796_904_000;
        let small: Vec<Item> = (0..12)
            .map(|n| item(&format!("B-{n}"), Stage::Ready, None))
            .collect();
        let v = forecast(&small, Some(&past), 1.0, now, now + 11 * DAY);
        assert_eq!(v["at_risk"], json!([]));
        assert_eq!(v["likely_done"], 12);
        // The same pace on a sprint four times as big falls short, and says so.
        let big = forecast(&big_sprint(), Some(&past), 1.0, now, now + 11 * DAY);
        assert!(!big["at_risk"].as_array().unwrap().is_empty());
        assert!(big["likely_done"].as_u64().unwrap() < 54);
    }

    #[test]
    fn a_persons_own_view_gets_its_part_of_the_pace() {
        let past = [sprint(0, 26), sprint(1, 26), sprint(2, 26)];
        let now = 1_796_904_000;
        let mine: Vec<Item> = (0..9)
            .map(|n| item(&format!("C-{n}"), Stage::Ready, None))
            .collect();
        // Nine of 54 is a sixth of the sprint: about 3.5 of the 21.
        let v = forecast(&mine, Some(&past), 9.0 / 54.0, now, now + 11 * DAY);
        assert_eq!(v["likely_done"].as_u64().unwrap(), 3);
    }
}
