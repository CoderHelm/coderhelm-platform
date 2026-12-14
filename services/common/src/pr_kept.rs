//! The overview's headline figure: pull requests merged and kept, a week.
//!
//! Kept means merged, written by a person or by CoderHelm (never a
//! dependency bot), and not reverted or fixed by a later pull request within
//! [`crate::pr_rework::WINDOW_SECS`] of its merge ([`crate::pr_rework`]). A
//! week has settled once that window has passed for everything merged in
//! it; the newer weeks are drawn, said "still settling", and never compared.
//!
//! - `avg`: the last [`AVG_WEEKS`] settled weeks, against the
//!   [`AVG_WEEKS`] before them. Better or worse only past [`threshold`],
//!   else steady;
//! - `ai`: CoderHelm's share of what was kept, and its change in points;
//! - `rework`: of what merged in the same weeks, how much was reverted or
//!   fixed, people and CoderHelm apart, each with its pull requests;
//! - `speed`: from ready for review to merged, people and CoderHelm apart,
//!   with the wait for a person's first review (CoderHelm's own review is
//!   never counted as one);
//! - `detail`: one quiet line, when there is something to say.
//!
//! Weeks start on Monday (UTC). Nothing before the oldest history row is
//! drawn: those weeks are "not measured", never zero.

use serde_json::{json, Value};

use crate::pr_history::{percentile, History};
use crate::pr_rework::{undone, WINDOW_SECS};
use crate::pr_view::rfc3339;

const DAY: i64 = 86_400;
const WEEK: i64 = 7 * DAY;
/// Weeks drawn, at most (about 14 months).
pub const MAX_WEEKS: usize = 61;
/// Settled weeks in the average, and in the ones it is compared to.
pub const AVG_WEEKS: usize = 4;
/// Pull requests named under each week (the undone first).
pub const WEEK_LISTED: usize = 12;
/// Pull requests named under each side of the rework rate.
pub const REWORK_LISTED: usize = 20;
/// No duration on fewer merges than this.
pub const MIN_MERGED: usize = 5;

/// A dependency bot, also when its row says `person`: the search gives a
/// bot's login without "[bot]".
pub fn dependency_bot(h: &History) -> bool {
    let l = h.author.to_ascii_lowercase();
    h.author_type == "bot"
        || (h.author_type != "coderhelm"
            && (l.ends_with("[bot]") || l.starts_with("dependabot") || l.starts_with("renovate")))
}

/// A revert: it undoes work, it adds none.
pub fn is_revert(h: &History) -> bool {
    crate::pr_rework::reverted_title(&h.title).is_some()
        || h.links.iter().any(|l| l.kind == "reverts")
}

/// Merged, by a person or by CoderHelm, and not a revert.
pub fn counted(h: &History) -> bool {
    h.merged
        && h.merged_at > 0
        && matches!(h.author_type.as_str(), "person" | "coderhelm")
        && !dependency_bot(h)
        && !is_revert(h)
}

/// The Monday (00:00 UTC) of the week `t` is in.
pub fn week_of(t: i64) -> i64 {
    let day = t.div_euclid(DAY);
    (day - (day + 3).rem_euclid(7)) * DAY
}

/// Whether a week's merges can no longer be reverted or fixed inside the
/// window.
pub fn settled(start: i64, now: i64) -> bool {
    start + WEEK + WINDOW_SECS <= now
}

/// How far apart two weekly averages must be to be called better or worse:
/// 15% of the earlier one, and at least one pull request a week.
pub fn threshold(before: f64) -> f64 {
    (before * 0.15).max(1.0)
}

fn day(t: i64) -> String {
    crate::pr_overview::day_of(t)
}

fn short_day(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .map(|d| d.format("%b %-d").to_string())
        .unwrap_or_default()
}

/// "4.5" under ten, "12" from ten.
pub fn num(v: f64) -> String {
    if v < 10.0 {
        let s = format!("{v:.1}");
        s.strip_suffix(".0").map(str::to_string).unwrap_or(s)
    } else {
        format!("{}", v.round() as i64)
    }
}

fn url(repo: &str, number: u64) -> String {
    format!("https://github.com/{repo}/pull/{number}")
}

fn undone_json(h: &History) -> Value {
    match undone(h) {
        Some((revert, repo, number, at, reason)) => json!({
            "revert": revert,
            "key": format!("{repo}#{number}"),
            "url": url(repo, number),
            "at": rfc3339(at),
            "reason": reason,
        }),
        None => Value::Null,
    }
}

fn pr_json(h: &History) -> Value {
    json!({
        "key": format!("{}#{}", h.repo, h.number),
        "title": h.title,
        "url": url(&h.repo, h.number),
        "coderhelm": h.author_type == "coderhelm",
        "merged_at": rfc3339(h.merged_at),
        "undone": undone_json(h),
    })
}

struct Week<'a> {
    start: i64,
    merged: Vec<&'a History>,
}

impl Week<'_> {
    fn kept(&self, coderhelm: bool) -> usize {
        self.merged
            .iter()
            .filter(|h| (h.author_type == "coderhelm") == coderhelm && undone(h).is_none())
            .count()
    }
}

fn side(merged: &[&History], coderhelm: bool) -> Value {
    let mine: Vec<&&History> = merged
        .iter()
        .filter(|h| (h.author_type == "coderhelm") == coderhelm)
        .collect();
    let mut gone: Vec<&&History> = mine
        .iter()
        .copied()
        .filter(|h| undone(h).is_some())
        .collect();
    gone.sort_by_key(|h| std::cmp::Reverse(h.merged_at));
    json!({
        "merged": mine.len(),
        "undone": gone.len(),
        "rate": (!mine.is_empty()).then(|| gone.len() as f64 / mine.len() as f64),
        "prs": gone.iter().take(REWORK_LISTED).map(|h| pr_json(h)).collect::<Vec<_>>(),
    })
}

fn speed_side(merged: &[&History], coderhelm: bool) -> Value {
    let mine: Vec<&&History> = merged
        .iter()
        .filter(|h| (h.author_type == "coderhelm") == coderhelm)
        .collect();
    let took: Vec<i64> = mine.iter().filter_map(|h| h.cycle_secs()).collect();
    if took.len() < MIN_MERGED {
        return Value::Null;
    }
    // The wait for a person's first review, as Insights measures it
    // (`History::first_review_secs`): CoderHelm's own review isn't a wait
    // for anyone, so it never counts here.
    let first: Vec<i64> = mine
        .iter()
        .filter(|h| !h.reviews_unknown())
        .filter_map(|h| h.first_review_secs())
        .collect();
    json!({
        "merged": took.len(),
        "half_secs": percentile(&took, 50),
        "p90_secs": percentile(&took, 90),
        "first_review_secs": (first.len() >= MIN_MERGED).then(|| percentile(&first, 50)).flatten(),
        "first_review_of": first.len(),
    })
}

/// Pure: the headline from the scoped history rows (with reverts and fixes
/// already worked out, [`crate::pr_rework::fill`]). Null when there is no
/// history to measure from.
pub fn build(hist: &[&History], now: i64) -> Value {
    let Some(oldest) = hist.iter().map(|h| h.closed_at).filter(|t| *t > 0).min() else {
        return Value::Null;
    };
    // The first whole week the history covers.
    let first = if week_of(oldest) == oldest {
        oldest
    } else {
        week_of(oldest) + WEEK
    };
    let this = week_of(now);
    if first > this {
        return Value::Null;
    }
    let from = first.max(this - (MAX_WEEKS as i64 - 1) * WEEK);
    let mut weeks: Vec<Week> = (0..)
        .map(|k| from + k * WEEK)
        .take_while(|s| *s <= this)
        .map(|start| Week {
            start,
            merged: Vec::new(),
        })
        .collect();
    let merged: Vec<&History> = hist.iter().copied().filter(|h| counted(h)).collect();
    for h in &merged {
        if h.merged_at >= from {
            let i = ((week_of(h.merged_at) - from) / WEEK) as usize;
            if let Some(w) = weeks.get_mut(i) {
                w.merged.push(h);
            }
        }
    }
    let week_json: Vec<Value> = weeks
        .iter()
        .map(|w| {
            let mut v = w.merged.clone();
            v.sort_by_key(|h| (undone(h).is_none(), std::cmp::Reverse(h.merged_at)));
            json!({
                "start": day(w.start),
                "people": w.kept(false),
                "coderhelm": w.kept(true),
                "undone": w.merged.len() - w.kept(false) - w.kept(true),
                "settled": settled(w.start, now),
                "prs": v.iter().take(WEEK_LISTED).map(|h| pr_json(h)).collect::<Vec<_>>(),
                "more": v.len().saturating_sub(WEEK_LISTED),
            })
        })
        .collect();

    let done: Vec<&Week> = weeks.iter().filter(|w| settled(w.start, now)).collect();
    let last: Vec<&Week> = done.iter().rev().take(AVG_WEEKS).rev().copied().collect();
    let prev: Vec<&Week> = done
        .iter()
        .rev()
        .skip(AVG_WEEKS)
        .take(AVG_WEEKS)
        .rev()
        .copied()
        .collect();
    let kept = |v: &[&Week], c: bool| v.iter().map(|w| w.kept(c)).sum::<usize>();
    let avg_of = |v: &[&Week]| {
        (v.len() == AVG_WEEKS).then(|| (kept(v, false) + kept(v, true)) as f64 / AVG_WEEKS as f64)
    };
    let (avg, before) = (avg_of(&last), avg_of(&prev));
    let tone = match (avg, before) {
        (Some(a), Some(b)) if (a - b).abs() >= threshold(b) => {
            Some(if a > b { "better" } else { "worse" })
        }
        (Some(_), Some(_)) => Some("steady"),
        _ => None,
    };
    let text = match (avg, last.last()) {
        (Some(_), Some(w)) => format!(
            "Merged and not reverted or fixed within 21 days: the average of the {AVG_WEEKS} settled weeks to {}.",
            short_day(w.start + WEEK - DAY)
        ),
        _ => format!(
            "Not enough history yet: a week counts once 21 days have passed after it, and the average needs {AVG_WEEKS} of them."
        ),
    };
    let change = match (avg, before, tone) {
        (Some(_), Some(b), Some("steady")) => {
            format!(
                "About the same as the {AVG_WEEKS} weeks before ({}).",
                num(b)
            )
        }
        (Some(a), Some(b), _) if a > b => {
            format!("Up from {} a week in the {AVG_WEEKS} weeks before.", num(b))
        }
        (Some(_), Some(b), _) => {
            format!(
                "Down from {} a week in the {AVG_WEEKS} weeks before.",
                num(b)
            )
        }
        _ => String::new(),
    };

    let share = |v: &[&Week]| {
        let (p, c) = (kept(v, false), kept(v, true));
        (v.len() == AVG_WEEKS && p + c > 0).then(|| c as f64 / (p + c) as f64)
    };
    let ai = share(&last).map(|s| {
        let p = (s * 100.0).round() as i64;
        let was = share(&prev);
        let text = match was.map(|b| p - (b * 100.0).round() as i64) {
            Some(0) => {
                format!("CoderHelm wrote {p}% of it, the same as the {AVG_WEEKS} weeks before.")
            }
            Some(d) if d > 0 => format!(
                "CoderHelm wrote {p}% of it, up {d} points from the {AVG_WEEKS} weeks before."
            ),
            Some(d) => format!(
                "CoderHelm wrote {p}% of it, down {} points from the {AVG_WEEKS} weeks before.",
                -d
            ),
            None => format!("CoderHelm wrote {p}% of it."),
        };
        json!({"share": s, "share_before": was, "text": text})
    });

    // The rework rate: everything merged in the same settled weeks.
    let in_last: Vec<&History> = last.iter().flat_map(|w| w.merged.iter().copied()).collect();
    let rework = (!last.is_empty() && !in_last.is_empty()).then(|| {
        let n = in_last.iter().filter(|h| undone(h).is_some()).count();
        json!({
            "weeks": last.len(),
            "from": day(last[0].start),
            "to": day(last[last.len() - 1].start + WEEK - DAY),
            "people": side(&in_last, false),
            "coderhelm": side(&in_last, true),
            "text": format!(
                "{n} of {} pull requests merged in the {} settled weeks {} reverted or fixed within 21 days.",
                in_last.len(),
                last.len(),
                if n == 1 { "was" } else { "were" }
            ),
        })
    });

    // Ready for review to merged: the last 28 days.
    let recent: Vec<&History> = merged
        .iter()
        .copied()
        .filter(|h| h.merged_at > now - 28 * DAY)
        .collect();
    let (sp, sc) = (speed_side(&recent, false), speed_side(&recent, true));
    let speed = (!sp.is_null() || !sc.is_null())
        .then(|| json!({"days": 28, "people": sp, "coderhelm": sc}));

    // The quiet line.
    let mut detail: Vec<String> = Vec::new();
    let people_known: Vec<&&History> = merged
        .iter()
        .filter(|h| {
            h.author_type == "person" && h.merged_at > now - 30 * DAY && !h.reviews_unknown()
        })
        .collect();
    if people_known.len() >= MIN_MERGED {
        let only = people_known
            .iter()
            .filter(|h| h.coverage == "ai_only")
            .count();
        detail.push(format!(
            "{}% of people's pull requests merged in the last 30 days had only CoderHelm's review.",
            (only as f64 * 100.0 / people_known.len() as f64).round() as i64
        ));
    }
    // Tokens, never dollars: model cost in dollars is on Settings, Budget.
    let used: Vec<u64> = last
        .iter()
        .flat_map(|w| w.merged.iter())
        .filter(|h| h.author_type == "coderhelm" && undone(h).is_none() && h.tokens > 0)
        .map(|h| h.tokens)
        .collect();
    if !used.is_empty() {
        let each = used.iter().sum::<u64>() / used.len() as u64;
        detail.push(format!(
            "CoderHelm's runs used about {} for each pull request it wrote that was kept.",
            crate::token_limits::tokens_text(each)
        ));
    }

    json!({
        "window_days": WINDOW_SECS / DAY,
        "measured_from": day(from),
        "weeks": week_json,
        "avg": avg,
        "avg_before": before,
        "tone": tone,
        "text": text,
        "change": change,
        "ai": ai,
        "rework": rework,
        "speed": speed,
        "detail": detail.join(" "),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pr_history::Suspect;

    // Monday 2026-01-05 12:00 UTC.
    const NOW: i64 = 1_767_571_200 + 12 * 3_600;

    fn pr(n: u64, who: &str, merged_days_ago: i64) -> History {
        let t = NOW - merged_days_ago * DAY;
        History {
            repo: "acme/web".into(),
            number: n,
            title: format!("Change {n}"),
            author: who.into(),
            author_type: crate::pr_history::author_type(who).into(),
            created_at: t - DAY,
            ready_at: t - DAY,
            merged: true,
            merged_at: t,
            closed_at: t,
            ..Default::default()
        }
    }

    #[test]
    fn weeks_start_on_monday_and_settle_21_days_after_they_end() {
        assert_eq!(week_of(NOW), 1_767_571_200);
        assert_eq!(week_of(NOW - DAY), 1_767_571_200 - 7 * DAY);
        let w = week_of(NOW);
        assert!(!settled(w - 3 * WEEK, NOW));
        assert!(settled(w - 4 * WEEK, NOW));
    }

    #[test]
    fn dependency_bots_are_left_out_even_when_their_row_says_person() {
        let mut d = pr(1, "dependabot", 40);
        d.author_type = "person".into();
        assert!(dependency_bot(&d));
        assert!(!counted(&d));
        assert!(!counted(&pr(2, "renovate[bot]", 40)));
        assert!(counted(&pr(3, "mara", 40)));
        assert!(counted(&pr(4, "coderhelm[bot]", 40)));
        let mut revert = pr(5, "mara", 40);
        revert.title = "Revert \"Change 3\"".into();
        assert!(!counted(&revert));
    }

    #[test]
    fn the_average_counts_settled_weeks_only_and_leaves_out_the_undone() {
        // 12 weeks: in each, 3 by people and 1 by CoderHelm; a bump every week.
        let mut v: Vec<History> = Vec::new();
        let mut n = 0;
        for wk in 1..=12i64 {
            for who in ["mara", "theo", "jun", "coderhelm[bot]", "dependabot[bot]"] {
                n += 1;
                v.push(pr(n, who, wk * 7 - 1));
            }
        }
        // One of the latest settled week's is reverted 3 days later.
        let target = v
            .iter_mut()
            .find(|h| {
                h.merged_at >= week_of(NOW) - 4 * WEEK
                    && h.merged_at < week_of(NOW) - 3 * WEEK
                    && h.author == "mara"
            })
            .unwrap();
        target.reverted_by = Some(("acme/web".into(), 999, target.merged_at + 3 * DAY));
        let hist: Vec<&History> = v.iter().collect();
        let o = build(&hist, NOW);
        let weeks = o["weeks"].as_array().unwrap();
        // The current week and the 3 before it still settle.
        let open: Vec<bool> = weeks
            .iter()
            .rev()
            .take(5)
            .map(|w| w["settled"].as_bool().unwrap())
            .collect();
        assert_eq!(open, vec![false, false, false, false, true]);
        // (4 * 4 - 1) / 4 against 4 a week.
        assert_eq!(o["avg"], 3.75);
        assert_eq!(o["avg_before"], 4.0);
        assert_eq!(o["tone"], "steady");
        assert_eq!(o["change"], "About the same as the 4 weeks before (4).");
        assert_eq!(
            o["ai"]["text"],
            "CoderHelm wrote 27% of it, up 2 points from the 4 weeks before."
        );
        assert_eq!(o["rework"]["people"]["merged"], 12);
        assert_eq!(o["rework"]["people"]["undone"], 1);
        assert_eq!(o["rework"]["people"]["prs"][0]["undone"]["revert"], true);
        assert_eq!(o["rework"]["coderhelm"]["undone"], 0);
        assert_eq!(o["rework"]["text"], "1 of 16 pull requests merged in the 4 settled weeks was reverted or fixed within 21 days.");
        // The undone are first in their week's list.
        let wk = weeks.iter().find(|w| w["undone"] == 1).unwrap();
        assert!(!wk["prs"][0]["undone"].is_null());
    }

    #[test]
    fn better_and_worse_only_past_the_threshold() {
        let mut v: Vec<History> = Vec::new();
        let mut n = 0;
        for wk in 4..=12i64 {
            let count = if wk <= 7 { 10 } else { 5 };
            for _ in 0..count {
                n += 1;
                v.push(pr(n, "mara", wk * 7 - 1));
            }
        }
        let hist: Vec<&History> = v.iter().collect();
        let o = build(&hist, NOW);
        assert_eq!(o["avg"], 10.0);
        assert_eq!(o["avg_before"], 5.0);
        assert_eq!(o["tone"], "better");
        assert_eq!(o["change"], "Up from 5 a week in the 4 weeks before.");
        assert!(threshold(20.0) > 1.0);
        assert_eq!(threshold(2.0), 1.0);
    }

    #[test]
    fn before_the_oldest_row_nothing_is_measured_or_drawn() {
        let v = [pr(1, "mara", 20), pr(2, "mara", 10)];
        let hist: Vec<&History> = v.iter().collect();
        let o = build(&hist, NOW);
        // The oldest row is a Tuesday: drawing starts the Monday after.
        let first = week_of(NOW - 20 * DAY) + WEEK;
        assert_eq!(o["measured_from"], day(first));
        assert_eq!(o["weeks"].as_array().unwrap().len(), 3);
        assert!(o["avg"].is_null());
        assert!(o["tone"].is_null());
        assert!(o["text"]
            .as_str()
            .unwrap()
            .starts_with("Not enough history yet"));
        assert!(build(&[], NOW).is_null());
    }

    #[test]
    fn a_fix_inside_the_window_undoes_it_and_one_after_does_not() {
        let mut a = pr(1, "mara", 60);
        a.follow_ups.push(Suspect {
            repo: "acme/web".into(),
            number: 5,
            at: a.merged_at + 30 * DAY,
            reason: "a fix that names it".into(),
        });
        assert!(undone(&a).is_none());
        a.follow_ups.push(Suspect {
            repo: "acme/web".into(),
            number: 6,
            at: a.merged_at + 2 * DAY,
            reason: "a fix that names it".into(),
        });
        assert_eq!(undone(&a).unwrap().2, 6);
    }

    #[test]
    fn speed_and_the_quiet_line_need_enough_known_reviews() {
        let mut v: Vec<History> = (1..=6).map(|n| pr(n, "mara", 3)).collect();
        for (i, h) in v.iter_mut().enumerate() {
            h.reviews_checked = true;
            h.source = "events".into();
            // CoderHelm reviews in a minute; a person an hour in.
            h.first_coderhelm_review_at = h.ready_at + 60;
            h.first_human_review_at = h.ready_at + 3_600;
            h.coverage = if i < 3 {
                "ai_only".into()
            } else {
                "human_approved".into()
            };
        }
        let hist: Vec<&History> = v.iter().collect();
        let o = build(&hist, NOW);
        assert_eq!(o["speed"]["people"]["half_secs"], DAY);
        // A person's first review, never CoderHelm's.
        assert_eq!(o["speed"]["people"]["first_review_secs"], 3_600);
        assert_eq!(o["speed"]["people"]["first_review_of"], 6);
        assert!(o["speed"]["coderhelm"].is_null());
        assert_eq!(
            o["detail"],
            "50% of people's pull requests merged in the last 30 days had only CoderHelm's review."
        );
        // Reviews never read: no line.
        for h in v.iter_mut() {
            h.unread = vec!["reviews".into()];
        }
        let hist: Vec<&History> = v.iter().collect();
        assert_eq!(build(&hist, NOW)["detail"], "");
    }

    #[test]
    fn what_a_kept_pull_request_used_reads_in_tokens() {
        let mut v: Vec<History> = (1..=2).map(|n| pr(n, "coderhelm[bot]", 40)).collect();
        v[0].tokens = 900_000;
        v[0].cost_micro_usd = 9_000_000;
        v[1].tokens = 1_500_000;
        // An older row, so the history covers their whole week.
        v.push(pr(9, "mara", 70));
        let hist: Vec<&History> = v.iter().collect();
        let d = build(&hist, NOW)["detail"]
            .as_str()
            .unwrap_or("")
            .to_string();
        assert!(
            d.contains("CoderHelm's runs used about 1.2M tokens for each pull request it wrote that was kept."),
            "{d}"
        );
        assert!(!d.contains('$'), "no dollars outside Settings, Budget: {d}");
    }

    #[test]
    fn numbers_read_plainly() {
        assert_eq!(num(3.75), "3.8");
        assert_eq!(num(4.0), "4");
        assert_eq!(num(12.4), "12");
    }
}
