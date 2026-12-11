//! How many pull requests were open on each of the last 12 weeks' days,
//! read from history alone (the backfill reads 14 months of every author's
//! merged and closed pull requests), so the trend shows on the first day
//! after the backfill, with no nightly snapshots.

use std::collections::BTreeSet;

use crate::pr_history::History;
use crate::pr_overview::day_of;
use crate::pr_record::PrRecord;

const DAY: i64 = 86_400;
/// Days in the open trend.
pub const OPEN_DAYS: i64 = 84;

/// Pure: open pull requests at the end of each of the last [`OPEN_DAYS`]
/// days (today at `now`), oldest first. A pull request closed, then
/// reopened, counts by its open record.
pub fn open_per_day(hist: &[&History], open: &[&PrRecord], now: i64) -> Vec<(String, u32)> {
    let open_keys: BTreeSet<(String, u64)> = open
        .iter()
        .map(|r| (r.repo.to_ascii_lowercase(), r.number))
        .collect();
    let lives: Vec<(i64, i64)> = hist
        .iter()
        .filter(|h| !open_keys.contains(&(h.repo.to_ascii_lowercase(), h.number)))
        .map(|h| {
            (
                h.created_at,
                if h.merged { h.merged_at } else { h.closed_at },
            )
        })
        .chain(open.iter().map(|r| (r.created_at, 0)))
        .filter(|(c, _)| *c > 0)
        .collect();
    let today = now - now.rem_euclid(DAY);
    (0..OPEN_DAYS)
        .rev()
        .map(|back| {
            let start = today - back * DAY;
            let t = if back == 0 { now } else { start + DAY - 1 };
            let n = lives
                .iter()
                .filter(|(c, e)| *c <= t && (*e == 0 || *e > t))
                .count() as u32;
            (day_of(start), n)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Monday 2026-01-05 12:00 UTC.
    const NOW: i64 = 1_767_571_200 + 12 * 3_600;

    #[test]
    fn open_each_day_from_opened_and_closed_times() {
        let h = History {
            repo: "acme/web".into(),
            number: 1,
            merged: true,
            created_at: NOW - 30 * DAY,
            merged_at: NOW - 5 * DAY,
            closed_at: NOW - 5 * DAY,
            ..Default::default()
        };
        let mut r = PrRecord::new("acme/web", 2);
        r.created_at = NOW - 10 * DAY;
        let days = open_per_day(&[&h], &[&r], NOW);
        assert_eq!(days.len() as i64, OPEN_DAYS);
        assert_eq!(days.last().unwrap().1, 1);
        assert_eq!(days[days.len() - 7].1, 2);
        assert_eq!(days[0].1, 0);
    }
}
