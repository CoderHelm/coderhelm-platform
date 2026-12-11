//! The team's merge rate: one definition, wherever a merge rate is said
//! (the pull requests page, the weekly summary, Analytics, Chat and the
//! API).
//!
//! "Merged out of closed" moved for reasons that say nothing about the
//! work: clearing a backlog of old pull requests read as a collapse, and a
//! change that landed through a second pull request counted as a failure. So
//! every closed pull request is exactly one [`Fate`]:
//!
//! - merged;
//! - replaced: closed without merging, and the work landed through another
//!   pull request of the same repository, merged after this one was opened
//!   (the same ticket, or the same title), or CoderHelm closed it for the
//!   one that covers it. Left out of the rate;
//! - cleaned up: closed without merging after nobody had worked on it for
//!   [`QUIET_SECS`], or closed by the stale clean-up. Left out of the rate,
//!   and always said beside it: a clean-up neither hurts the rate nor hides
//!   abandoned work;
//! - dropped: closed without merging while it was still fresh. This is what
//!   the rate reacts to.
//!
//! The rate is merged / (merged + dropped), null under [`MIN_FINISHED`].
//! Open pull requests are in none of them.

use std::collections::{BTreeSet, HashMap};

use serde_json::{json, Value};

use crate::pr_history::{History, CLOSED_WINDOW_DAYS};
use crate::pr_view::rfc3339;

const DAY: i64 = 86_400;
/// Nobody worked on it for this long: closing it is a clean-up.
pub const QUIET_SECS: i64 = 14 * DAY;
/// No share over fewer finished pull requests than this.
pub const MIN_FINISHED: usize = 10;
/// This many closed within an hour is one clean-up, said as one.
const BURST: usize = 5;
/// Most closed pull requests listed (the newest).
const MAX_LISTED: usize = 300;
/// Most merged pull requests listed (the newest).
const MAX_MERGED_LISTED: usize = 50;

/// The rule, in the one line shown under the rate.
pub const RULE: &str = "Merged out of merged and dropped. Dropped means closed without merging while people were still working on it. Cleaned up means nobody had touched it for two weeks. Replaced means the same work merged through another pull request. Open pull requests aren't counted.";

/// What became of a closed pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Fate {
    Merged,
    Dropped,
    CleanedUp,
    Replaced,
}

impl Fate {
    pub fn code(self) -> &'static str {
        match self {
            Fate::Merged => "merged",
            Fate::Dropped => "dropped",
            Fate::CleanedUp => "cleaned_up",
            Fate::Replaced => "replaced",
        }
    }
}

/// One closed pull request with its fate and, when it didn't merge, why.
#[derive(Debug, Clone)]
pub struct Closed<'a> {
    pub pr: &'a History,
    pub fate: Fate,
    pub why: String,
    /// The pull request that replaced it.
    pub by: Option<(String, u64)>,
}

/// Pull requests the stale clean-up closed (`owner/repo#n`, lower case).
pub type CleanUps = BTreeSet<String>;

pub fn key(repo: &str, number: u64) -> String {
    format!("{}#{number}", repo.to_ascii_lowercase())
}

/// A title as words, for telling a pull request opened again from a new one.
/// Short ones ("Update readme") name no particular change.
fn same_title(t: &str) -> Option<String> {
    let words: Vec<String> = t
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect();
    (words.len() >= 4).then(|| words.join(" "))
}

/// Pure: every closed pull request of `hist` and its fate. `hist` is the
/// whole history read, not a window of it: what replaced one may have
/// merged after the window closed.
pub fn fates<'a>(hist: &'a [History], cleaned: &CleanUps) -> Vec<Closed<'a>> {
    let mut by_ticket: HashMap<(String, String), Vec<&History>> = HashMap::new();
    let mut by_title: HashMap<(String, String), Vec<&History>> = HashMap::new();
    for h in hist.iter().filter(|h| h.merged) {
        let repo = h.repo.to_ascii_lowercase();
        for k in h.ticket_keys() {
            by_ticket.entry((repo.clone(), k)).or_default().push(h);
        }
        if let Some(t) = same_title(&h.title) {
            by_title.entry((repo, t)).or_default().push(h);
        }
    }
    // The first one merged after `h` was opened.
    let landed = |v: Option<&Vec<&'a History>>, h: &History| -> Option<&'a History> {
        v?.iter()
            .copied()
            .filter(|m| m.number != h.number && m.merged_at >= h.created_at)
            .min_by_key(|m| m.merged_at)
    };
    hist.iter()
        .filter(|h| h.closed_at > 0)
        .map(|h| {
            if h.merged {
                return Closed {
                    pr: h,
                    fate: Fate::Merged,
                    why: String::new(),
                    by: None,
                };
            }
            let repo = h.repo.to_ascii_lowercase();
            let other = h
                .ticket_keys()
                .into_iter()
                .find_map(|k| {
                    landed(by_ticket.get(&(repo.clone(), k.clone())), h)
                        .map(|m| (m, format!("#{} merged for the same ticket, {k}", m.number)))
                })
                .or_else(|| {
                    let t = same_title(&h.title)?;
                    landed(by_title.get(&(repo.clone(), t)), h)
                        .map(|m| (m, format!("#{} merged with the same title", m.number)))
                });
            if let Some((m, why)) = other {
                return Closed {
                    pr: h,
                    fate: Fate::Replaced,
                    why,
                    by: Some((m.repo.clone(), m.number)),
                };
            }
            if h.stop_reason == "superseded" {
                return Closed {
                    pr: h,
                    fate: Fate::Replaced,
                    why: "CoderHelm's newer pull request covers it".into(),
                    by: None,
                };
            }
            let quiet = (h.closed_at - h.touched_at()).max(0);
            let by_clean_up = cleaned.contains(&key(&h.repo, h.number));
            if by_clean_up || quiet >= QUIET_SECS {
                return Closed {
                    pr: h,
                    fate: Fate::CleanedUp,
                    why: if by_clean_up {
                        "Closed by the stale clean-up".into()
                    } else if h.last_touched_at > 0 {
                        format!("Nobody had worked on it for {} days", quiet / DAY)
                    } else {
                        format!("Opened {} days before, with no review since", quiet / DAY)
                    },
                    by: None,
                };
            }
            Closed {
                pr: h,
                fate: Fate::Dropped,
                why: dropped_why(h),
                by: None,
            }
        })
        .collect()
}

/// Why a fresh pull request was closed, when the record says.
fn dropped_why(h: &History) -> String {
    let run = match h.stop_reason.as_str() {
        "cancelled" => "Its run was cancelled",
        "closed" => "Its run was closed",
        "red_ci" => "CoderHelm stopped on failing checks",
        _ => "",
    };
    if !run.is_empty() {
        return run.into();
    }
    if h.closed_by.is_empty() {
        "The record doesn't say why".into()
    } else if h.closed_by == "coderhelm" {
        "Closed by CoderHelm".into()
    } else if h.closed_by.eq_ignore_ascii_case(&h.author) {
        "Closed by its author".into()
    } else if crate::pr_record::is_bot(&h.closed_by) {
        "Closed by a bot".into()
    } else {
        "Closed by someone else on the team".into()
    }
}

/// How a set of closed pull requests ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub merged: usize,
    pub dropped: usize,
    pub cleaned_up: usize,
    pub replaced: usize,
}

impl Tally {
    pub fn of<'a>(v: impl IntoIterator<Item = &'a Closed<'a>>) -> Tally {
        let mut t = Tally::default();
        v.into_iter().for_each(|c| t.add(c.fate));
        t
    }

    pub fn add(&mut self, f: Fate) {
        match f {
            Fate::Merged => self.merged += 1,
            Fate::Dropped => self.dropped += 1,
            Fate::CleanedUp => self.cleaned_up += 1,
            Fate::Replaced => self.replaced += 1,
        }
    }

    /// Merged and dropped: what the rate is over.
    pub fn finished(&self) -> usize {
        self.merged + self.dropped
    }

    pub fn closed(&self) -> usize {
        self.finished() + self.cleaned_up + self.replaced
    }

    /// The merge rate; `None` on fewer than [`MIN_FINISHED`].
    pub fn rate(&self) -> Option<f64> {
        (self.finished() >= MIN_FINISHED)
            .then(|| (self.merged as f64 / self.finished() as f64 * 1000.0).round() / 1000.0)
    }

    pub fn json(&self) -> Value {
        json!({
            "rate": self.rate(),
            "merged": self.merged,
            "dropped": self.dropped,
            "cleaned_up": self.cleaned_up,
            "replaced": self.replaced,
            "closed": self.closed(),
        })
    }
}

fn percent(r: f64) -> String {
    format!("{}%", (r * 100.0).round() as i64)
}

fn n_of(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// Pure: the rate of the last [`CLOSED_WINDOW_DAYS`] days beside the days
/// before, merges a week, people's and CoderHelm's apart, and every pull
/// request that closed without merging. `keep`: which repositories.
pub fn report(closed: &[Closed], keep: impl Fn(&str) -> bool, now: i64) -> Value {
    let days = CLOSED_WINDOW_DAYS;
    let within = |from: i64, to: i64| -> Vec<&Closed> {
        closed
            .iter()
            .filter(|c| c.pr.closed_at > now - from * DAY && c.pr.closed_at <= now - to * DAY)
            .filter(|c| keep(&c.pr.repo))
            .collect()
    };
    let (cur, prev) = (within(days, 0), within(2 * days, days));
    let (now_t, prev_t) = (
        Tally::of(cur.iter().copied()),
        Tally::of(prev.iter().copied()),
    );
    let of = |v: &[&Closed], kind: &str| {
        Tally::of(v.iter().copied().filter(|c| c.pr.author_type == kind))
    };
    let split = |kind: &str| {
        let (a, b) = (of(&cur, kind), of(&prev, kind));
        a.rate()
            .map(|_| json!({"now": a.json(), "before": b.json()}))
    };
    let people = split("person");
    let coderhelm = split("coderhelm");
    let week = |t: &Tally| ((t.merged * 7) as f64 / days as f64).round() as usize;

    let text = match now_t.rate() {
        None if now_t.closed() == 0 => {
            format!("No pull request was closed in the last {days} days.")
        }
        None => format!(
            "{} merged and {} dropped in the last {days} days: too few to give a share.",
            now_t.merged, now_t.dropped
        ),
        Some(r) => {
            let before = match prev_t.rate() {
                Some(p) if percent(p) == percent(r) => {
                    format!(" It was the same in the {days} days before.")
                }
                Some(p) => format!(" It was {} in the {days} days before.", percent(p)),
                None => String::new(),
            };
            format!("{} of finished work was merged.{before}", percent(r))
        }
    };
    let dropped_was = if prev_t.closed() > 0 {
        format!(" ({} in the {days} days before)", prev_t.dropped)
    } else {
        String::new()
    };
    let rest = [
        (now_t.dropped, "was dropped", "were dropped"),
        (
            now_t.cleaned_up,
            "old one was cleaned up",
            "old ones were cleaned up",
        ),
        (
            now_t.replaced,
            "was replaced by another pull request",
            "were replaced by another pull request",
        ),
    ]
    .iter()
    .filter(|(n, _, _)| *n > 0)
    .enumerate()
    .map(|(i, (n, one, many))| {
        let s = n_of(*n, one, many);
        // The dropped ones move the rate: said beside the days before.
        if i == 0 && *one == "was dropped" {
            format!("{s}{dropped_was}")
        } else {
            s
        }
    })
    .collect::<Vec<_>>()
    .join(", ");
    let weekly = match (week(&now_t), week(&prev_t)) {
        (0, 0) => String::new(),
        (a, b) if a == b => format!("{} a week, the same as before.", n_of(a, "merge", "merges")),
        (a, b) => format!(
            "{} a week. It was {b} a week before that.",
            n_of(a, "merge", "merges")
        ),
    };
    let split_text = match (&people, &coderhelm) {
        (Some(p), Some(c)) => {
            let say = |who: &str, v: &Value| {
                let rate = |x: &Value| x["rate"].as_f64().map(percent);
                match (rate(&v["now"]), rate(&v["before"])) {
                    (Some(a), Some(b)) if a != b => format!("{who} {a}, from {b}"),
                    (Some(a), _) => format!("{who} {a}"),
                    _ => String::new(),
                }
            };
            format!("{}. {}.", say("People's:", p), say("CoderHelm's:", c))
        }
        _ => String::new(),
    };

    // Many closed at once is one decision, said so it doesn't read as a trend.
    let mut at: Vec<i64> = cur
        .iter()
        .filter(|c| c.fate != Fate::Merged)
        .map(|c| c.pr.closed_at)
        .collect();
    at.sort_unstable();
    let burst = (0..at.len())
        .map(|i| {
            (
                at[i..].iter().take_while(|t| **t <= at[i] + 3_600).count(),
                at[i],
            )
        })
        .max_by_key(|(n, t)| (*n, *t))
        .filter(|(n, _)| *n >= BURST)
        .map(|(n, t)| json!({"count": n, "at": rfc3339(t)}));

    let mut listed: Vec<&&Closed> = cur.iter().filter(|c| c.fate != Fate::Merged).collect();
    listed.sort_by_key(|c| std::cmp::Reverse(c.pr.closed_at));
    let list: Vec<Value> = listed
        .iter()
        .take(MAX_LISTED)
        .map(|c| {
            json!({
                "key": format!("{}#{}", c.pr.repo, c.pr.number),
                "repo": c.pr.repo,
                "number": c.pr.number,
                "title": c.pr.title,
                "url": format!("https://github.com/{}/pull/{}", c.pr.repo, c.pr.number),
                "fate": c.fate.code(),
                "why": c.why,
                "by": c.by.as_ref().map(|(r, n)| json!({"repo": r, "number": n, "url": format!("https://github.com/{r}/pull/{n}")})),
                "author_type": c.pr.author_type,
                "closed_at": rfc3339(c.pr.closed_at),
            })
        })
        .collect();
    let mut merged: Vec<&&Closed> = cur.iter().filter(|c| c.fate == Fate::Merged).collect();
    merged.sort_by_key(|c| std::cmp::Reverse(c.pr.merged_at));
    let merged_list: Vec<Value> = merged
        .iter()
        .take(MAX_MERGED_LISTED)
        .map(|c| {
            json!({
                "key": format!("{}#{}", c.pr.repo, c.pr.number),
                "repo": c.pr.repo,
                "number": c.pr.number,
                "title": c.pr.title,
                "url": format!("https://github.com/{}/pull/{}", c.pr.repo, c.pr.number),
                "secs": c.pr.cycle_secs(),
                "author_type": c.pr.author_type,
                "merged_at": rfc3339(c.pr.merged_at),
            })
        })
        .collect();
    json!({
        "days": days,
        "now": now_t.json(),
        "before": prev_t.json(),
        "people": people,
        "coderhelm": coderhelm,
        "merged_week": week(&now_t),
        "merged_week_before": week(&prev_t),
        "text": text,
        "rest": if rest.is_empty() { String::new() } else { format!("{rest}.") },
        "weekly": weekly,
        "split": split_text,
        "burst": burst,
        "rule": RULE,
        "closed": list,
        "merged_prs": merged_list,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;

    fn pr(n: u64, title: &str, opened: i64, closed: i64, merged: bool) -> History {
        History {
            repo: "acme/web".into(),
            number: n,
            title: title.into(),
            author: "mara".into(),
            author_type: "person".into(),
            created_at: NOW - opened * DAY,
            ready_at: NOW - opened * DAY,
            closed_at: NOW - closed * DAY,
            merged,
            merged_at: if merged { NOW - closed * DAY } else { 0 },
            ..Default::default()
        }
    }

    fn fate_of(v: &[Closed], n: u64) -> Fate {
        v.iter().find(|c| c.pr.number == n).unwrap().fate
    }

    #[test]
    fn the_merged_ones_are_listed_newest_first_with_how_long_they_took() {
        let mut hist: Vec<History> = (1..=60)
            .map(|n| pr(n, "Merge me", 20, 1 + (n as i64 % 25), true))
            .collect();
        hist[0].ready_at = hist[0].merged_at - 5 * 3_600;
        let r = report(&fates(&hist, &CleanUps::new()), |_| true, NOW);
        let list = r["merged_prs"].as_array().unwrap();
        assert_eq!(list.len(), MAX_MERGED_LISTED);
        let at: Vec<&str> = list
            .iter()
            .map(|p| p["merged_at"].as_str().unwrap())
            .collect();
        assert!(at.windows(2).all(|w| w[0] >= w[1]), "newest first");
        let first = list.iter().find(|p| p["number"] == 1).unwrap();
        assert_eq!(
            first,
            &json!({
                "key": "acme/web#1",
                "repo": "acme/web",
                "number": 1,
                "title": "Merge me",
                "url": "https://github.com/acme/web/pull/1",
                "secs": 5 * 3_600,
                "author_type": "person",
                "merged_at": rfc3339(NOW - 2 * DAY),
            })
        );
    }

    #[test]
    fn every_closed_pull_request_has_exactly_one_fate() {
        let mut reviewed = pr(6, "Keep the cart after signing in", 40, 3, false);
        reviewed.last_touched_at = NOW - 5 * DAY;
        let hist = vec![
            pr(1, "BOOK-12: Show stock per warehouse", 9, 6, false),
            pr(2, "BOOK-12: Show the stock of each warehouse", 5, 4, true),
            pr(3, "Round the cart total per currency", 8, 7, false),
            pr(4, "Round the cart total per currency", 7, 6, true),
            pr(5, "Move the returns form", 30, 2, false),
            reviewed,
            pr(7, "Try another search box", 2, 1, false),
            // Merged for its ticket before this one was opened: a follow-up
            // that was dropped, not one that landed.
            pr(8, "BOOK-12: Add a warehouse filter", 2, 1, false),
        ];
        let v = fates(&hist, &CleanUps::new());
        assert_eq!(v.len(), hist.len());
        assert_eq!(fate_of(&v, 1), Fate::Replaced);
        assert_eq!(v[0].by, Some(("acme/web".into(), 2)));
        assert_eq!(fate_of(&v, 3), Fate::Replaced);
        assert_eq!(fate_of(&v, 5), Fate::CleanedUp);
        // Old, but worked on two days before it closed: dropped.
        assert_eq!(fate_of(&v, 6), Fate::Dropped);
        assert_eq!(fate_of(&v, 7), Fate::Dropped);
        assert_eq!(fate_of(&v, 8), Fate::Dropped);
        let t = Tally::of(&v);
        assert_eq!(t.closed(), hist.len());
        assert_eq!(
            (t.merged, t.dropped, t.cleaned_up, t.replaced),
            (2, 3, 1, 2)
        );
    }

    #[test]
    fn another_repositorys_merge_replaces_nothing() {
        let mut other = pr(2, "BOOK-12: Show stock", 5, 4, true);
        other.repo = "acme/api".into();
        let hist = vec![pr(1, "BOOK-12: Show stock", 9, 6, false), other];
        assert_eq!(fate_of(&fates(&hist, &CleanUps::new()), 1), Fate::Dropped);
    }

    #[test]
    fn a_clean_up_never_moves_the_rate_and_is_always_counted() {
        let mut hist: Vec<History> = (0..18)
            .map(|n| pr(n, &format!("Change {n} of the book page"), 10, 5, true))
            .collect();
        hist.push(pr(50, "A change nobody wanted after all", 6, 5, false));
        hist.push(pr(51, "Another change nobody wanted", 6, 5, false));
        let before = report(&fates(&hist, &CleanUps::new()), |_| true, NOW);
        assert_eq!(before["now"]["rate"], 0.9);
        for n in 100..130 {
            hist.push(pr(n, &format!("Old idea {n} for search"), 60, 3, false));
        }
        let after = report(&fates(&hist, &CleanUps::new()), |_| true, NOW);
        assert_eq!(after["now"]["rate"], 0.9);
        assert_eq!(after["now"]["cleaned_up"], 30);
        assert_eq!(
            after["rest"],
            "2 were dropped, 30 old ones were cleaned up."
        );
        assert_eq!(after["burst"]["count"], 30);
        assert_eq!(after["closed"].as_array().unwrap().len(), 32);
        assert_eq!(after["text"], "90% of finished work was merged.");
    }

    #[test]
    fn the_stale_clean_ups_own_record_counts_before_two_weeks() {
        let hist = vec![pr(1, "Tidy the footer links today", 7, 1, false)];
        assert_eq!(fate_of(&fates(&hist, &CleanUps::new()), 1), Fate::Dropped);
        let c = CleanUps::from([key("Acme/Web", 1)]);
        let v = fates(&hist, &c);
        assert_eq!(v[0].fate, Fate::CleanedUp);
        assert_eq!(v[0].why, "Closed by the stale clean-up");
    }

    #[test]
    fn no_share_on_fewer_than_ten_and_people_stand_apart_from_coderhelm() {
        let few = vec![pr(1, "Show stock per warehouse", 3, 2, true)];
        let r = report(&fates(&few, &CleanUps::new()), |_| true, NOW);
        assert!(r["now"]["rate"].is_null());
        assert!(r["text"].as_str().unwrap().contains("too few"));
        assert_eq!(r["split"], "");
        let mut hist: Vec<History> = Vec::new();
        for n in 0..20u64 {
            let mut h = pr(
                n,
                &format!("Part {n} of the order page"),
                4,
                2,
                n % 2 == 0 || n < 10,
            );
            if n % 2 == 1 {
                h.author_type = "coderhelm".into();
            }
            hist.push(h);
        }
        let r = report(&fates(&hist, &CleanUps::new()), |_| true, NOW);
        assert_eq!(r["people"]["now"]["rate"], 1.0);
        assert_eq!(r["coderhelm"]["now"]["rate"], 0.5);
        assert_eq!(r["split"], "People's: 100%. CoderHelm's: 50%.");
        // Never a login.
        assert!(!r.to_string().contains("mara"));
    }
}
