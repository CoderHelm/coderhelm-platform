//! Which merged pull requests were reverted or fixed afterwards, read from
//! the history rows themselves.
//!
//! The rows carry `reverted_by` and `follow_ups`, but nothing ever wrote
//! them: the marker ([`crate::pr_history::mark`]) had no caller, and rows
//! read back from GitHub's search carry no description, so a revert's
//! "Reverts owner/repo#n" was never seen for them. [`fill`] works them out
//! on every read instead, from what every row has (its title, its tickets
//! and, when the description was read, its links), so the whole history is
//! covered, back to the oldest row, with nothing to backfill first.
//!
//! The rules, conservative on purpose (a suspect, never a cause):
//!
//! - reverted: a later merged pull request in the same repository whose
//!   description says "Reverts owner/repo#n" (GitHub's revert button), or
//!   whose title is `Revert "<its title>"`. A commit message's "This reverts
//!   commit <sha>" is not read: the history keeps no commit messages;
//! - fixed afterwards: a later merged pull request, merged within
//!   [`WINDOW_SECS`] of it, whose title says it fixes something ("fix",
//!   "hotfix", "follow-up", ...) and that either names it (`#n`, when the
//!   description was read) or carries the same ticket and was opened after
//!   it merged. Touching the same files is not enough: most changes do.

use std::collections::HashMap;

use crate::pr_history::{History, Suspect};

/// How long after its merge a fix still counts against it.
pub const WINDOW_SECS: i64 = 21 * 86_400;

/// A title that says it fixes something.
pub fn fixes(title: &str) -> bool {
    let t = title.to_ascii_lowercase();
    t.contains("follow-up")
        || t.contains("follow up")
        || t.split(|c: char| !c.is_ascii_alphanumeric()).any(|w| {
            matches!(
                w,
                "fix" | "fixes" | "fixed" | "hotfix" | "bugfix" | "fixup" | "followup"
            )
        })
}

/// The title a revert's title names: `Revert "Add retries"` is "Add retries".
pub fn reverted_title(title: &str) -> Option<&str> {
    let rest = title.trim().strip_prefix("Revert ")?.trim();
    let inner = rest.strip_prefix('"')?.strip_suffix('"')?;
    (!inner.trim().is_empty()).then_some(inner.trim())
}

fn key(repo: &str, number: u64) -> (String, u64) {
    (repo.to_ascii_lowercase(), number)
}

/// Pure: set `reverted_by` and add `follow_ups` on the rows of `hist` that
/// a later row of `hist` reverts or fixes ([the rules](self)). What a row
/// already says is kept.
pub fn fill(hist: &mut [History]) {
    let merged: Vec<usize> = (0..hist.len())
        .filter(|&i| hist[i].merged && hist[i].merged_at > 0)
        .collect();
    let at: HashMap<(String, u64), usize> = merged
        .iter()
        .map(|&i| (key(&hist[i].repo, hist[i].number), i))
        .collect();
    let mut by_title: HashMap<(String, String), Vec<usize>> = HashMap::new();
    let mut by_ticket: HashMap<String, Vec<usize>> = HashMap::new();
    for &i in &merged {
        let h = &hist[i];
        by_title
            .entry((
                h.repo.to_ascii_lowercase(),
                h.title.trim().to_ascii_lowercase(),
            ))
            .or_default()
            .push(i);
        for t in &h.tickets {
            by_ticket.entry(t.to_ascii_uppercase()).or_default().push(i);
        }
    }
    // (target, later, at, revert, reason)
    let mut found: Vec<(usize, usize, i64, bool, String)> = Vec::new();
    for &l in &merged {
        let later = &hist[l];
        let before = |t: usize| t != l && hist[t].merged_at <= later.merged_at;
        // Reverts: the description's link, else the title.
        let mut revert = later
            .links
            .iter()
            .filter(|k| k.kind == "reverts")
            .find_map(|k| at.get(&key(&k.repo, k.number)).copied())
            .filter(|&t| before(t));
        if revert.is_none() {
            if let Some(name) = reverted_title(&later.title) {
                revert = by_title
                    .get(&(later.repo.to_ascii_lowercase(), name.to_ascii_lowercase()))
                    .into_iter()
                    .flatten()
                    .copied()
                    .filter(|&t| before(t))
                    .max_by_key(|&t| hist[t].merged_at);
            }
        }
        if let Some(t) = revert {
            found.push((t, l, later.merged_at, true, "reverts it".into()));
            continue;
        }
        if !fixes(&later.title) {
            continue;
        }
        let soon = |t: usize| before(t) && later.merged_at - hist[t].merged_at <= WINDOW_SECS;
        let mut named: Vec<usize> = later
            .links
            .iter()
            .filter(|k| k.kind == "references")
            .filter_map(|k| at.get(&key(&k.repo, k.number)).copied())
            .filter(|&t| soon(t))
            .collect();
        named.dedup();
        for t in named {
            found.push((t, l, later.merged_at, false, "a fix that names it".into()));
        }
        for tk in &later.tickets {
            for &t in by_ticket
                .get(&tk.to_ascii_uppercase())
                .into_iter()
                .flatten()
            {
                if soon(t) && later.created_at > hist[t].merged_at && !fixes(&hist[t].title) {
                    found.push((
                        t,
                        l,
                        later.merged_at,
                        false,
                        format!("a fix for the same ticket, {tk}"),
                    ));
                }
            }
        }
    }
    for (t, l, when, revert, reason) in found {
        let (repo, number) = (hist[l].repo.clone(), hist[l].number);
        let h = &mut hist[t];
        if revert {
            if h.reverted_by.is_none() {
                h.reverted_by = Some((repo, number, when));
            }
        } else if !h
            .follow_ups
            .iter()
            .any(|f| f.repo.eq_ignore_ascii_case(&repo) && f.number == number)
        {
            h.follow_ups.push(Suspect {
                repo,
                number,
                at: when,
                reason,
            });
        }
    }
}

/// How a merged pull request was undone or fixed within [`WINDOW_SECS`] of
/// its merge: the first, revert before fix. `None` when it was kept.
pub fn undone(h: &History) -> Option<(bool, &str, u64, i64, String)> {
    let within = |t: i64| h.merged_at > 0 && t >= h.merged_at && t - h.merged_at <= WINDOW_SECS;
    if let Some((r, n, t)) = h.reverted_by.as_ref().filter(|(_, _, t)| within(*t)) {
        return Some((true, r.as_str(), *n, *t, "reverts it".into()));
    }
    h.follow_ups
        .iter()
        .filter(|f| within(f.at))
        .min_by_key(|f| f.at)
        .map(|f| (false, f.repo.as_str(), f.number, f.at, f.reason.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pr_record::Link;

    const NOW: i64 = 1_800_000_000;
    const DAY: i64 = 86_400;

    fn pr(n: u64, title: &str, opened: i64, merged: i64) -> History {
        History {
            repo: "acme/web".into(),
            number: n,
            title: title.into(),
            author: "mara".into(),
            author_type: "person".into(),
            created_at: NOW - opened * DAY,
            ready_at: NOW - opened * DAY,
            merged: true,
            merged_at: NOW - merged * DAY,
            closed_at: NOW - merged * DAY,
            ..Default::default()
        }
    }

    fn get(v: &[History], n: u64) -> &History {
        v.iter().find(|h| h.number == n).unwrap()
    }

    #[test]
    fn a_revert_is_matched_by_its_description_or_its_title() {
        let mut by_link = pr(3, "Revert \"Round the cart total\"", 4, 4);
        by_link.links.push(Link {
            kind: "reverts".into(),
            repo: "acme/web".into(),
            number: 1,
        });
        let mut v = vec![
            pr(1, "Round the cart total", 10, 9),
            pr(2, "Cache the bestseller list", 12, 11),
            by_link,
            // Read back from the search: no description, the title only.
            pr(4, "Revert \"Cache the bestseller list\"", 2, 1),
            // Names a title that never merged here.
            pr(5, "Revert \"Something else\"", 2, 1),
        ];
        fill(&mut v);
        assert_eq!(
            get(&v, 1).reverted_by,
            Some(("acme/web".into(), 3, NOW - 4 * DAY))
        );
        assert_eq!(
            get(&v, 2).reverted_by,
            Some(("acme/web".into(), 4, NOW - DAY))
        );
        assert!(v.iter().filter(|h| h.reverted_by.is_some()).count() == 2);
        assert_eq!(undone(get(&v, 1)).unwrap().2, 3);
    }

    #[test]
    fn a_revert_of_the_same_title_takes_the_latest_merged_before_it() {
        let mut v = vec![
            pr(1, "Bump the timeout", 40, 39),
            pr(2, "Bump the timeout", 10, 9),
            pr(3, "Revert \"Bump the timeout\"", 3, 2),
        ];
        fill(&mut v);
        assert_eq!(get(&v, 1).reverted_by, None);
        assert_eq!(get(&v, 2).reverted_by.as_ref().unwrap().1, 3);
    }

    #[test]
    fn a_fix_counts_when_it_names_it_or_shares_its_ticket_and_is_inside_the_window() {
        let mut named = pr(10, "Fix the rounding on refunds", 3, 2);
        named.links.push(Link {
            kind: "references".into(),
            repo: "acme/web".into(),
            number: 1,
        });
        let mut ticket = pr(11, "SHOP-7: hotfix the empty basket", 5, 4);
        ticket.tickets = vec!["SHOP-7".into()];
        let mut target = pr(2, "SHOP-7: Show the basket count", 12, 10);
        target.tickets = vec!["SHOP-7".into()];
        // The same ticket, opened before the first merged: a second part, not a fix.
        let mut part = pr(12, "SHOP-7: fix the badge colour", 11, 3);
        part.tickets = vec!["SHOP-7".into()];
        // Names it, but its title fixes nothing.
        let mut mention = pr(13, "Add a gift note", 3, 2);
        mention.links.push(Link {
            kind: "references".into(),
            repo: "acme/web".into(),
            number: 3,
        });
        let mut late = pr(14, "Fix the search page", 3, 1);
        late.links.push(Link {
            kind: "references".into(),
            repo: "acme/web".into(),
            number: 4,
        });
        let mut v = vec![
            pr(1, "Round refunds", 6, 5),
            target,
            pr(3, "Keep the cart", 6, 5),
            pr(4, "Move the search box", 40, 30),
            named,
            ticket,
            part,
            mention,
            late,
        ];
        fill(&mut v);
        let f = |n| {
            get(&v, n)
                .follow_ups
                .iter()
                .map(|s| (s.number, s.reason.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(f(1), vec![(10, "a fix that names it".to_string())]);
        assert_eq!(
            f(2),
            vec![(11, "a fix for the same ticket, SHOP-7".to_string())]
        );
        assert!(f(3).is_empty());
        // 29 days after its merge: outside the window.
        assert!(f(4).is_empty());
        assert!(undone(get(&v, 3)).is_none());
    }

    #[test]
    fn what_a_row_already_says_is_kept_and_not_doubled() {
        let mut a = pr(1, "Round refunds", 6, 5);
        a.follow_ups.push(Suspect {
            repo: "acme/web".into(),
            number: 10,
            at: NOW - 2 * DAY,
            reason: "labeled hotfix and names it".into(),
        });
        let mut named = pr(10, "Fix the rounding", 3, 2);
        named.links.push(Link {
            kind: "references".into(),
            repo: "acme/web".into(),
            number: 1,
        });
        let mut v = vec![a, named];
        fill(&mut v);
        assert_eq!(get(&v, 1).follow_ups.len(), 1);
        assert_eq!(
            get(&v, 1).follow_ups[0].reason,
            "labeled hotfix and names it"
        );
    }

    #[test]
    fn titles_that_fix() {
        assert!(fixes("fix(cart): round totals"));
        assert!(fixes("Hotfix: empty basket"));
        assert!(fixes("Follow-up to the search change"));
        assert!(!fixes("Add a prefix to the order id"));
        assert!(!fixes("Fixture data for the tests"));
        assert_eq!(
            reverted_title("Revert \"Add retries\""),
            Some("Add retries")
        );
        assert_eq!(reverted_title("Reverting the cache"), None);
    }
}
