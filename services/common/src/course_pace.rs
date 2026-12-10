//! Navigator's sprint forecast from the team's real pace.
//!
//! The pace is how many tickets the team finished per working day in its own
//! last closed sprints (Jira's record, people's tickets and CoderHelm's alike).
//! The whole forecast is one sum a reader can do from what the page shows:
//!
//!   likely done = done + pace shown x working days left (today counts)
//!
//! never more than the open tickets. The pace is rounded before the sum, not
//! after, so the sum always comes out to the count on the page. The range is
//! the same sum with the slowest and the fastest of those sprints. What is at
//! risk is exactly what the sum leaves out: the stuck tickets first, then the
//! ones not started lowest in the order, then what is being built, then what
//! is in review. Too little history says so and forecasts nothing, never a
//! zero.

use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc, Weekday};
use serde_json::{json, Value};

use crate::course_model::Stage;

/// Past sprints needed before a pace means anything, and the finished tickets
/// they must hold between them.
pub const MIN_SPRINTS: usize = 2;
pub const MIN_FINISHED: u32 = 8;
/// The most past sprints the pace is read from.
pub const MAX_SPRINTS: usize = 3;

/// One closed sprint: its name, when it ran (unix seconds) and how many
/// tickets were finished in it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PastSprint {
    pub name: String,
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
                name: s["name"].as_str().unwrap_or("").to_string(),
                start: s["start"].as_i64()?,
                end: s["end"].as_i64()?,
                done: s["done"].as_u64().unwrap_or(0).min(u32::MAX as u64) as u32,
            })
        })
        .collect()
}

/// A sprint's name without its number: "Web sprint 12" and "Web sprint 11" are
/// the same team's, "Mobile sprint 12" is another's.
fn series(name: &str) -> String {
    name.to_lowercase()
        .split(|c: char| !c.is_alphabetic())
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// The last closed sprints of the same team as the sprint `name`, newest first:
/// one project often runs several teams' sprints side by side, and their pace
/// is not this team's. Sprints are told apart by their name without its
/// number; when none shares it (a team that names its sprints freely), the
/// newest of all are used.
pub fn same_team(past: &[PastSprint], name: &str) -> Vec<PastSprint> {
    let mut sorted: Vec<&PastSprint> = past.iter().collect();
    sorted.sort_by_key(|s| std::cmp::Reverse(s.end));
    let own = series(name);
    let same: Vec<&PastSprint> = sorted
        .iter()
        .copied()
        .filter(|s| !own.is_empty() && series(&s.name) == own)
        .collect();
    let pick = if same.is_empty() { sorted } else { same };
    pick.into_iter().take(MAX_SPRINTS).cloned().collect()
}

fn utc(t: i64) -> Option<DateTime<Utc>> {
    Utc.timestamp_opt(t, 0).single()
}

/// Whole working days (Monday to Friday) of `[from, to)`, by calendar day. The
/// first day counts. The last counts only when the time runs to its noon: a
/// sprint that ends at midnight in the team's own zone is written a few hours
/// into the next day in UTC, and that day is not one of its days.
pub fn working_days(from: i64, to: i64) -> u32 {
    if to <= from {
        return 0;
    }
    let (Some(a), Some(b)) = (utc(from), utc(to)) else {
        return 0;
    };
    let mut d = a.date_naive();
    let last = b.date_naive();
    let mut n = 0;
    while d <= last {
        let counts = d < last || b.hour() >= 12 || a.date_naive() == last;
        if counts && !matches!(d.weekday(), Weekday::Sat | Weekday::Sun) {
            n += 1;
        }
        d = match d.succ_opt() {
            Some(x) => x,
            None => break,
        };
    }
    n
}

/// The team's pace: tickets finished per working day, over its past sprints
/// and in the slowest and the fastest of them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rate {
    pub per_day: f64,
    pub slowest: f64,
    pub fastest: f64,
    pub sprints: usize,
    pub finished: u32,
}

/// The pace of the past sprints, or `None` when there is too little history.
pub fn rate_of(past: &[PastSprint]) -> Option<Rate> {
    let usable: Vec<(u32, u32)> = past
        .iter()
        .map(|s| (s.done, working_days(s.start, s.end)))
        .filter(|(_, days)| *days > 0)
        .collect();
    let finished: u32 = usable.iter().map(|s| s.0).sum();
    let days: u32 = usable.iter().map(|s| s.1).sum();
    if usable.len() < MIN_SPRINTS || finished < MIN_FINISHED || days == 0 {
        return None;
    }
    let each = || {
        usable
            .iter()
            .map(|(done, days)| *done as f64 / *days as f64)
    };
    Some(Rate {
        per_day: finished as f64 / days as f64,
        slowest: each().fold(f64::INFINITY, f64::min),
        fastest: each().fold(0.0, f64::max),
        sprints: usable.len(),
        finished,
    })
}

/// A pace as the page shows it: one decimal, two under one a day.
fn shown(per_day: f64) -> f64 {
    let by = if per_day < 1.0 { 100.0 } else { 10.0 };
    (per_day * by).round() / by
}

/// "3 working days left, today included". At a weekend, and before the sprint
/// starts, today is not one of them.
fn days_words(n: u32, now: i64, start: i64) -> String {
    let today = now >= start
        && utc(now).is_some_and(|d| !matches!(d.weekday(), Weekday::Sat | Weekday::Sun));
    format!(
        "{n} working {} left{}",
        if n == 1 { "day" } else { "days" },
        if today { ", today included" } else { "" }
    )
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

/// The order tickets are left out in when the pace doesn't cover them all.
fn left_out(open: &[&Item], n: usize) -> Vec<Value> {
    let place = |i: &Item| match i.stage {
        Stage::InReview => 3,
        _ if i.stuck.is_some() => 0,
        Stage::Building => 2,
        _ => 1,
    };
    let mut ranked: Vec<(usize, &Item)> = open.iter().copied().enumerate().collect();
    // Within a group the last in the order goes first; the stuck keep theirs.
    ranked.sort_by_key(|(at, i)| {
        let p = place(i);
        (p, if p == 0 { *at as i64 } else { -(*at as i64) })
    });
    ranked
        .into_iter()
        .take(n)
        .map(|(_, i)| {
            let reason = match (&i.stuck, i.stage) {
                (Some(why), _) => {
                    format!("Stuck, and the sprint does not have room for everything: {why}")
                }
                (None, Stage::InReview) => {
                    "In review, but more is open than the team's pace covers.".to_string()
                }
                (None, Stage::Building) => {
                    "In progress, but more is open than the team's pace covers.".to_string()
                }
                _ => "Not started, and low in the order.".to_string(),
            };
            json!({"key": i.key, "reason": reason})
        })
        .collect()
}

/// The forecast, as the page's JSON fields (merged into `forecast`).
///
/// `share` is the part of the sprint's open tickets the items are (1.0 for
/// everyone's): the pace belongs to the whole team, so a person's own view
/// gets that part of it. `sprint` is when the sprint starts and ends.
pub fn forecast(
    items: &[Item],
    past: Option<&[PastSprint]>,
    share: f64,
    now: i64,
    sprint: (i64, i64),
) -> Value {
    let (start, end) = sprint;
    let total = items.len();
    let done = items.iter().filter(|i| finished(i.stage)).count();
    let days_left = if end > now {
        ((end - now) as f64 / 86_400.0).ceil() as i64
    } else {
        0
    };
    let work_left = working_days(now.max(start), end);
    let mut out = json!({
        "total": total, "done": done, "likely_done": Value::Null, "range": Value::Null,
        "at_risk": [], "unknown": 0, "unknown_items": [], "days_left": days_left,
        // Today is one of the days left, here and in the sum.
        "workdays_left": work_left,
        "workdays_total": if start > 0 { json!(working_days(start, end)) } else { Value::Null },
    });
    let rate = past.and_then(rate_of);
    let (Some(rate), true) = (rate, end > 0) else {
        out["pace"] = json!({"state": "thin"});
        out["basis"] = json!(match (past, end > 0) {
            (_, false) => "Not enough history to forecast yet: this sprint has no end date.",
            (None, _) => "Not enough history to forecast yet: the past sprints haven't been read from Jira yet.",
            _ => "Not enough history to forecast yet: it needs at least two finished sprints.",
        });
        return out;
    };
    let share = share.clamp(0.0, 1.0);
    let open: Vec<&Item> = items.iter().filter(|i| !finished(i.stage)).collect();
    // The one sum. Every number the page shows comes from it.
    let room = |per_day: f64| (per_day * work_left as f64).round() as usize;
    let likely_of = |per_day: f64| done + room(per_day).min(open.len());
    let pace = shown(rate.per_day * share);
    let likely = likely_of(pace);
    let low = likely_of(shown(rate.slowest * share)).min(likely);
    let high = likely_of(shown(rate.fastest * share)).max(likely);
    let whose = if share < 1.0 {
        format!(
            "your part of the team's pace over its last {} sprints",
            rate.sprints
        )
    } else {
        format!("the team's pace over its last {} sprints", rate.sprints)
    };
    let days = days_words(work_left, now, start);
    out["basis"] = json!(if open.is_empty() {
        "Every ticket is done.".to_string()
    } else if work_left == 0 {
        format!("{done} done, and no working days left.")
    } else if likely == total {
        format!(
            "{done} done. The other {} fit in the {days}, at about {pace} a day ({whose}).",
            open.len()
        )
    } else {
        format!("{done} done, plus about {pace} a day for the {days} ({whose}).")
    });
    out["likely_done"] = json!(likely);
    out["range"] = json!({"low": low, "high": high});
    out["at_risk"] = json!(left_out(&open, total - likely));
    out["pace"] = json!({
        "state": "ok",
        "per_day": pace,
        "sprints": rate.sprints,
        "finished": rate.finished,
        "yours": share < 1.0,
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // 2026-10-05 is a Monday: a two-week sprint of ten working days.
    const MON: i64 = 1_791_158_400;
    const DAY: i64 = 86_400;

    fn sprint(n: i64, done: u32) -> PastSprint {
        PastSprint {
            name: format!("Web sprint {}", n + 1),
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
                (MON + 98 * DAY, MON + 111 * DAY),
            );
            assert!(v["likely_done"].is_null());
            assert_eq!(v["at_risk"], json!([]));
            assert!(v["basis"]
                .as_str()
                .unwrap()
                .starts_with("Not enough history to forecast yet"));
            assert_eq!(v["pace"]["state"], "thin");
        }
        let unread = forecast(&big_sprint(), None, 1.0, MON, (MON, MON + 11 * DAY));
        assert!(unread["likely_done"].is_null());
    }

    #[test]
    fn a_sprint_mostly_done_by_people_does_not_forecast_zero() {
        // Nothing is a CoderHelm run: every ticket is a person's, yet the
        // pace of the team's finished tickets still gives a forecast.
        let past = [sprint(0, 26), sprint(1, 26), sprint(2, 26)];
        // Thursday 2026-12-10 12:00 UTC until Monday 2026-12-21 begins: 7
        // working days, and Monday is not one of them.
        let now = 1_796_904_000;
        let v = forecast(
            &big_sprint(),
            Some(&past),
            1.0,
            now,
            (now - 3 * DAY, now + 11 * DAY - 12 * 3600),
        );
        assert_eq!(v["workdays_left"], 7);
        assert_eq!(v["days_left"], 11);
        let likely = v["likely_done"].as_u64().unwrap();
        // 2.6 a day over 7 days is about 18 tickets, far less than all 54.
        assert_eq!(likely, 18);
        assert!(v["basis"]
            .as_str()
            .unwrap()
            .contains("about 2.6 a day for the 7 working days left, today included"));
    }

    #[test]
    fn at_risk_is_exactly_what_the_forecast_leaves_out() {
        let past = [sprint(0, 26), sprint(1, 26), sprint(2, 26)];
        let now = 1_796_904_000;
        let items = big_sprint();
        let v = forecast(
            &items,
            Some(&past),
            1.0,
            now,
            (now - 3 * DAY, now + 11 * DAY),
        );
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
        let v = forecast(
            &items,
            Some(&past),
            1.0,
            now,
            (now - 3 * DAY, now + 11 * DAY),
        );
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
        let v = forecast(
            &small,
            Some(&past),
            1.0,
            now,
            (now - 3 * DAY, now + 11 * DAY),
        );
        assert_eq!(v["at_risk"], json!([]));
        assert_eq!(v["likely_done"], 12);
        // The same pace on a sprint four times as big falls short, and says so.
        let big = forecast(
            &big_sprint(),
            Some(&past),
            1.0,
            now,
            (now - 3 * DAY, now + 11 * DAY),
        );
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
        let v = forecast(
            &mine,
            Some(&past),
            9.0 / 54.0,
            now,
            (now - 3 * DAY, now + 11 * DAY),
        );
        assert_eq!(v["pace"]["per_day"], 0.43);
        assert_eq!(v["pace"]["yours"], true);
        assert_eq!(v["likely_done"], 3);
        assert!(v["basis"].as_str().unwrap().contains("your part"));
        assert_the_sum_works(&v);
    }

    /// Does what a reader does with the page: the pace shown times the working
    /// days shown, on top of what is done, is the count shown, and what is at
    /// risk is the rest.
    fn assert_the_sum_works(v: &Value) {
        let n = |k: &str| v[k].as_u64().unwrap() as i64;
        let pace = v["pace"]["per_day"].as_f64().unwrap();
        let room = (pace * n("workdays_left") as f64).round() as i64;
        assert_eq!(
            n("likely_done"),
            (n("done") + room).min(n("total")),
            "the count can't be reached from the pace and the days: {v}"
        );
        assert_eq!(
            v["at_risk"].as_array().unwrap().len() as i64,
            n("total") - n("likely_done")
        );
        let (low, high) = (
            v["range"]["low"].as_i64().unwrap(),
            v["range"]["high"].as_i64().unwrap(),
        );
        assert!(n("done") <= low && low <= n("likely_done"));
        assert!(n("likely_done") <= high && high <= n("total"));
        // The line under the headline says the same numbers.
        let basis = v["basis"].as_str().unwrap();
        if n("likely_done") > n("done") {
            assert!(basis.contains(&format!("about {pace} a day")), "{basis}");
            assert!(basis.starts_with(&format!("{} done", n("done"))), "{basis}");
            assert!(
                basis.contains(&format!("{} working day", n("workdays_left"))),
                "{basis}"
            );
        }
    }

    #[test]
    fn the_shown_count_is_always_reached_from_the_shown_pace_and_days() {
        let now = 1_796_904_000;
        for done in [0, 1, 12, 40, 54] {
            for closed in [[4, 5, 3], [26, 26, 26], [31, 44, 49], [90, 80, 100]] {
                for days in [0, 1, 4, 11] {
                    for share in [1.0, 0.5, 7.0 / 54.0] {
                        let mut items = big_sprint();
                        for i in items.iter_mut().take(done) {
                            i.stage = Stage::DoneNoCode;
                        }
                        let past = [
                            sprint(0, closed[0]),
                            sprint(1, closed[1]),
                            sprint(2, closed[2]),
                        ];
                        let v = forecast(
                            &items,
                            Some(&past),
                            share,
                            now,
                            (now - 3 * DAY, now + days * DAY),
                        );
                        assert_the_sum_works(&v);
                    }
                }
            }
        }
    }

    #[test]
    fn work_in_flight_is_not_counted_past_what_the_pace_covers() {
        // 10 done, 30 in flight, 10 not started, three working days left at
        // 4.1 a day: 12 more finish, not 30.
        let mut items = Vec::new();
        for n in 0..50 {
            let stage = match n {
                0..=9 => Stage::DoneNoCode,
                10..=22 => Stage::InReview,
                23..=39 => Stage::Building,
                _ => Stage::Ready,
            };
            items.push(item(&format!("A-{n}"), stage, None));
        }
        let past = [sprint(0, 41), sprint(1, 33), sprint(2, 49)];
        // Wednesday noon to Friday evening.
        let now = MON + 98 * DAY + 2 * DAY + 12 * 3600;
        let v = forecast(
            &items,
            Some(&past),
            1.0,
            now,
            (now - 9 * DAY, now + 2 * DAY),
        );
        assert_eq!(v["workdays_left"], 3);
        assert_eq!(v["pace"]["per_day"], 4.1);
        assert_eq!(v["likely_done"], 22);
        assert_eq!(v["range"], json!({"low": 20, "high": 25}));
        assert_the_sum_works(&v);
    }

    #[test]
    fn a_sprint_that_ends_at_local_midnight_does_not_gain_a_day() {
        // Ends at midnight in New York as Monday starts: 05:00 UTC on Monday.
        assert_eq!(working_days(MON, MON + 7 * DAY + 5 * 3600), 5);
        // One that ends on Monday evening has Monday.
        assert_eq!(working_days(MON, MON + 7 * DAY + 22 * 3600), 6);
        // A weekend day is not "today included".
        let saturday = MON + 5 * DAY;
        assert_eq!(days_words(5, saturday, MON), "5 working days left");
        assert_eq!(
            days_words(1, MON, MON),
            "1 working day left, today included"
        );
        // The last morning is still a day.
        assert_eq!(working_days(MON + 3600, MON + 9 * 3600), 1);
    }

    #[test]
    fn the_pace_is_this_teams_sprints_not_the_ones_beside_them() {
        let named = |name: &str, n: i64, done: u32| PastSprint {
            name: name.into(),
            ..sprint(n, done)
        };
        let past = [
            named("Web sprint 11", 2, 30),
            named("Mobile sprint 11", 2, 4),
            named("Web sprint 10", 1, 28),
            named("Mobile sprint 10", 1, 5),
        ];
        let own = same_team(&past, "Web sprint 12");
        assert_eq!(own.iter().map(|s| s.done).collect::<Vec<_>>(), [30, 28]);
        // One finished sprint of its own: that one, never another team's.
        let first = same_team(&past[1..3], "Web sprint 12");
        assert_eq!(first.iter().map(|s| s.done).collect::<Vec<_>>(), [28]);
        // Free names: the newest of all, at most three.
        let free = same_team(&past, "Falcon");
        assert_eq!(free.len(), 3);
        assert_eq!(free[0].done, 30);
    }

    #[test]
    fn the_pace_is_read_from_the_older_jira_app_and_from_the_newer_one() {
        let row = |id: i64, name: &str, n: i64, done: u32| {
            let s = sprint(n, done);
            json!({"id": id, "name": name, "start": s.start, "end": s.end, "done": done})
        };
        // The older app: the project's newest three, whoever's they are.
        let old = past_sprints_of(&json!([
            row(6, "Web sprint 11", 2, 30),
            row(5, "Mobile sprint 11", 2, 4),
            row(4, "Web sprint 10", 1, 28),
        ]));
        let own = same_team(&old, "Web sprint 12");
        assert_eq!(own.iter().map(|s| s.done).collect::<Vec<_>>(), [30, 28]);
        assert!(rate_of(&own).is_some());
        // The newer one: more of them, and this team's newest three are used.
        let new = past_sprints_of(&Value::Array(
            (0..12)
                .map(|k| {
                    let team = if k % 2 == 0 { "Web" } else { "Mobile" };
                    row(40 - k, &format!("{team} sprint {}", 11 - k / 2), 12 - k, 20)
                })
                .collect(),
        ));
        let own = same_team(&new, "Web sprint 12");
        assert_eq!(own.len(), MAX_SPRINTS);
        assert!(own.iter().all(|s| s.name.starts_with("Web")));
    }
}
