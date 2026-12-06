//! CI on every pull request of a run that spans several repositories.
//!
//! A run whose plan changes several repositories opens one pull request in
//! each. Its CI loop read every head and, when any of them was red, finished
//! with the pull requests open and the red ones left as they were. The
//! ledger here gives each pull request its own CI fix rounds instead:
//!
//! - **Each red pull request gets its own rounds.** The round is the one a
//!   single repository's run takes (the worker's `run_fix_round`, after the
//!   mode diagnosis), on that pull request's branch, counted on its own entry
//!   ([`PrCi`]); nothing is shared between repositories but the run.
//! - **Rounds go on while they make progress.** The bound is the single
//!   repository loop's own rule ([`crate::run_round::ci_cycle_goes_on`]): a
//!   round followed by the same failure it was asked to fix made no
//!   progress, and rounds in a row without progress stop that pull
//!   request's rounds ([`RepoCi::begin`]). A stop is CoderHelm's own problem
//!   ([`PrCi::stopped`]), never a person's to-do.
//! - **Repositories go independently, providers first.** A pull request
//!   whose change builds on another repository's ([`PrCi::after`]: the
//!   plan's order, which is the merge order) waits while that one is red or
//!   its CI runs; every other red pull request takes its round. Among
//!   several, the one with the fewest rounds goes first, then the plan's
//!   order ([`RepoCi::next`]).
//! - **The run ends only when every pull request is settled**: green, merged
//!   or closed, stopped as CoderHelm's own problem, or held by a typed
//!   person-only reason ([`crate::person_only::PersonOnly`],
//!   [`RepoCi::hold_for_person`]). They are offered for merge in the plan's
//!   order.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::run_prs::RunPr;

/// The run record field with the ledger ([`RepoCi`], as JSON).
pub const FIELD: &str = "repo_ci";

/// One pull request of the run, with its own CI fix rounds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrCi {
    pub url: String,
    /// `owner/name`.
    pub repo: String,
    pub number: u64,
    pub branch: String,
    /// The repositories whose change this one builds on: they are fixed and
    /// merge first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,
    /// CI fix rounds started on it.
    #[serde(default)]
    pub rounds: u32,
    /// Rounds in a row, up to now, after which the same failure came back.
    #[serde(default)]
    pub idle: u32,
    /// The failure its last round was asked to fix (its signature).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub asked: String,
    /// Why CoderHelm stopped its rounds here: its own problem, said as such.
    /// Empty while they go on.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stopped: String,
    /// The typed person-only reason that holds it ([`crate::person_only::PersonOnly::line`]).
    /// Empty when there is none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person: String,
    /// That reason's code ([`crate::person_only::PersonOnly::code`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_code: String,
    /// The mode repair's stuck record for this pull request (the worker's
    /// `mode_repair::StuckState`, as JSON): its tries count for it alone.
    /// Empty when nothing is stuck.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub mode_stuck: String,
}

impl PrCi {
    /// `owner/name#12`.
    pub fn label(&self) -> String {
        format!("{}#{}", self.repo, self.number)
    }

    /// No more rounds go to it while it stays red: stopped or held for a
    /// person.
    pub fn settled_red(&self) -> bool {
        !self.stopped.is_empty() || !self.person.is_empty()
    }

    fn builds_on(&self, repo: &str) -> bool {
        self.after.iter().any(|r| r.eq_ignore_ascii_case(repo))
    }
}

/// Every pull request of the run, in the plan's order (the merge order).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoCi {
    pub prs: Vec<PrCi>,
    /// The pull request whose round is on the run's record now (parked for
    /// a fresh step, or running); empty when none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fixing: String,
}

/// What one pull request's CI says now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ci {
    /// Its checks still run, or could not be read.
    Pending,
    /// Every check passed, or it runs none.
    Green,
    /// A check failed.
    Red,
    Merged,
    Closed,
}

/// What the run does next about its pull requests' CI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    /// A CI fix round on this pull request (its URL) now.
    Fix(String),
    /// CI still runs on these, or they wait on the repositories they build
    /// on: look again later.
    Wait(Vec<String>),
    /// Every pull request is green, merged or closed.
    Done,
    /// Every pull request is settled, and these are red: stopped as
    /// CoderHelm's own problem, or held by a person-only reason.
    Settled {
        stopped: Vec<String>,
        person: Vec<String>,
    },
}

/// Whether a pull request's next round starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Begin {
    /// It starts, as this round number of that pull request.
    Go(u32),
    /// Its rounds stop: CoderHelm's own problem, in these words.
    Stop(String),
}

impl RepoCi {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<RepoCi> {
        serde_json::from_str::<RepoCi>(s)
            .ok()
            .filter(|l| !l.prs.is_empty())
    }

    /// The ledger for the run's pull requests, in the plan's `order` (its
    /// repositories, the merge order; pull requests in a repository the
    /// plan doesn't name come after, as the run lists them), keeping what
    /// `prev` counted for each. A pull request builds on every repository
    /// the plan orders before its own; with no plan order, on none.
    pub fn of(prs: &[RunPr], order: &[String], prev: Option<&RepoCi>) -> RepoCi {
        let rank = |repo: &str| order.iter().position(|r| r.eq_ignore_ascii_case(repo));
        let mut sorted: Vec<&RunPr> = prs.iter().collect();
        sorted.sort_by_key(|p| rank(&p.repo).unwrap_or(usize::MAX));
        let mut out = RepoCi::default();
        for p in sorted {
            let after = match rank(&p.repo) {
                Some(i) => order[..i]
                    .iter()
                    .filter(|r| prs.iter().any(|o| o.repo.eq_ignore_ascii_case(r)))
                    .cloned()
                    .collect(),
                None => Vec::new(),
            };
            let kept = prev.and_then(|l| l.prs.iter().find(|e| e.url == p.url));
            out.prs.push(PrCi {
                url: p.url.clone(),
                repo: p.repo.clone(),
                number: p.pr_number,
                branch: p.branch.clone(),
                after,
                ..kept.cloned().unwrap_or_default()
            });
        }
        if let Some(l) = prev {
            if out.prs.iter().any(|p| p.url == l.fixing) {
                out.fixing = l.fixing.clone();
            }
        }
        out
    }

    pub fn entry(&self, url: &str) -> Option<&PrCi> {
        self.prs.iter().find(|p| p.url == url)
    }

    fn entry_mut(&mut self, url: &str) -> Option<&mut PrCi> {
        self.prs.iter_mut().find(|p| p.url == url)
    }

    /// What the run does next, from each pull request's CI now (`seen`, by
    /// URL; one not seen is read as still running).
    pub fn next(&self, seen: &HashMap<String, Ci>) -> Next {
        let ci = |p: &PrCi| seen.get(&p.url).copied().unwrap_or(Ci::Pending);
        // A repository others build on holds them while it is red and still
        // being fixed, or while its CI runs.
        let holds = |p: &PrCi| match ci(p) {
            Ci::Pending => true,
            Ci::Red => !p.settled_red(),
            _ => false,
        };
        let mut fix: Option<(u32, usize, &str)> = None;
        let mut waiting = Vec::new();
        let mut stopped = Vec::new();
        let mut person = Vec::new();
        for (i, p) in self.prs.iter().enumerate() {
            match ci(p) {
                Ci::Green | Ci::Merged | Ci::Closed => {}
                Ci::Pending => waiting.push(p.url.clone()),
                Ci::Red if !p.stopped.is_empty() => stopped.push(p.url.clone()),
                Ci::Red if !p.person.is_empty() => person.push(p.url.clone()),
                Ci::Red => {
                    let held = self
                        .prs
                        .iter()
                        .any(|d| d.url != p.url && p.builds_on(&d.repo) && holds(d));
                    if held {
                        waiting.push(p.url.clone());
                    } else if fix.is_none_or(|(r, j, _)| (p.rounds, i) < (r, j)) {
                        fix = Some((p.rounds, i, &p.url));
                    }
                }
            }
        }
        if let Some((_, _, url)) = fix {
            return Next::Fix(url.to_string());
        }
        if !waiting.is_empty() {
            return Next::Wait(waiting);
        }
        if stopped.is_empty() && person.is_empty() {
            Next::Done
        } else {
            Next::Settled { stopped, person }
        }
    }

    /// A round is about to start on `url` against the failure `sig`: the
    /// single repository loop's rule decides whether it goes on
    /// ([`crate::run_round::ci_cycle_goes_on`], with `usual` rounds). The
    /// same failure its last round was asked to fix is a round without
    /// progress; another failure is progress.
    pub fn begin(&mut self, url: &str, sig: &str, usual: u32) -> Begin {
        let Some(p) = self.entry_mut(url) else {
            return Begin::Stop(format!("{url} is not a pull request of this run"));
        };
        p.idle = if !p.asked.is_empty() && p.asked == sig {
            p.idle + 1
        } else {
            0
        };
        if !crate::run_round::ci_cycle_goes_on(p.rounds, usual, p.idle) {
            p.stopped = if p.idle > 0 {
                format!(
                    "CoderHelm's CI fix rounds on {} met the same failure after {} round(s) in a \
                     row, {} round(s) in all: its own dead end",
                    p.label(),
                    p.idle,
                    p.rounds
                )
            } else {
                format!(
                    "CoderHelm's CI fix rounds on {} reached their bound of {} round(s): its own \
                     limit",
                    p.label(),
                    p.rounds
                )
            };
            let why = p.stopped.clone();
            self.after_round(url);
            return Begin::Stop(why);
        }
        p.rounds += 1;
        p.asked = sig.to_string();
        let n = p.rounds;
        self.fixing = url.to_string();
        Begin::Go(n)
    }

    /// `url`'s work stops as CoderHelm's own problem, in these words: no
    /// more rounds go to it, and the others go on.
    pub fn stop(&mut self, url: &str, why: &str) {
        if let Some(e) = self.entry_mut(url) {
            e.stopped = why.to_string();
        }
        self.after_round(url);
    }

    /// Keeps `url`'s mode repair record (`stuck`, empty to clear it).
    pub fn keep_mode(&mut self, url: &str, stuck: &str) {
        if let Some(e) = self.entry_mut(url) {
            e.mode_stuck = stuck.to_string();
        }
    }

    /// The round on `url` ended (whatever it pushed: CI on its head says
    /// next whether it made progress).
    pub fn after_round(&mut self, url: &str) {
        if self.fixing == url {
            self.fixing.clear();
        }
    }

    /// `url` stays red for a reason only a person can clear: no more rounds
    /// go to it, and the run's ending names the reason.
    pub fn hold_for_person(&mut self, url: &str, p: &crate::person_only::PersonOnly) {
        if let Some(e) = self.entry_mut(url) {
            e.person = p.line();
            e.person_code = p.code().to_string();
        }
        self.after_round(url);
    }

    /// What a round on `url` is told about the run's other pull requests.
    pub fn brief(&self, url: &str) -> String {
        let Some((i, p)) = self.prs.iter().enumerate().find(|(_, p)| p.url == url) else {
            return String::new();
        };
        let others: Vec<String> = self
            .prs
            .iter()
            .filter(|o| o.url != url)
            .map(PrCi::label)
            .collect();
        let mut out = format!(
            "\n\nThis pull request is part {} of {} of one run that changes several \
             repositories; the others are {}. Fix this repository's failures here; a change \
             another repository needs belongs to that one's pull request.",
            i + 1,
            self.prs.len(),
            others.join(", ")
        );
        if !p.after.is_empty() {
            out.push_str(&format!(
                " This change builds on {}: they merge first, and their pull requests carry what \
                 this one uses.",
                p.after.join(", ")
            ));
        }
        out
    }

    /// The pull requests' lines for the run's ending, for `urls`.
    pub fn lines(&self, urls: &[String], f: impl Fn(&PrCi) -> String) -> Vec<String> {
        urls.iter().filter_map(|u| self.entry(u)).map(f).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pr(repo: &str, n: u64) -> RunPr {
        RunPr {
            repo: repo.into(),
            pr_number: n,
            branch: format!("coderhelm/book-{n}"),
            url: format!("https://github.com/{repo}/pull/{n}"),
            outcome: String::new(),
        }
    }

    fn seen(pairs: &[(&RunPr, Ci)]) -> HashMap<String, Ci> {
        pairs.iter().map(|(p, c)| (p.url.clone(), *c)).collect()
    }

    #[test]
    fn the_plan_orders_the_ledger_and_keeps_its_counts() {
        let api = pr("acme/orders-api", 4);
        let web = pr("acme/shop", 9);
        let order = vec!["acme/orders-api".to_string(), "acme/shop".to_string()];
        let mut l = RepoCi::of(&[web.clone(), api.clone()], &order, None);
        assert_eq!(l.prs[0].repo, "acme/orders-api");
        assert!(l.prs[0].after.is_empty());
        assert_eq!(l.prs[1].after, vec!["acme/orders-api".to_string()]);
        assert_eq!(l.begin(&web.url, "s1", 10), Begin::Go(1));
        let again = RepoCi::from_json(&l.to_json()).unwrap();
        let kept = RepoCi::of(&[api.clone(), web.clone()], &order, Some(&again));
        assert_eq!(kept.entry(&web.url).unwrap().rounds, 1);
        assert_eq!(kept.fixing, web.url);
        // No plan order: nothing builds on anything.
        let free = RepoCi::of(&[api, web], &[], None);
        assert!(free.prs.iter().all(|p| p.after.is_empty()));
    }

    #[test]
    fn a_repository_waits_while_the_one_it_builds_on_is_red_or_running() {
        let api = pr("acme/orders-api", 4);
        let web = pr("acme/shop", 9);
        let order = vec!["acme/orders-api".to_string(), "acme/shop".to_string()];
        let mut l = RepoCi::of(&[api.clone(), web.clone()], &order, None);
        let both_red = seen(&[(&api, Ci::Red), (&web, Ci::Red)]);
        assert_eq!(l.next(&both_red), Next::Fix(api.url.clone()));
        let running = seen(&[(&api, Ci::Pending), (&web, Ci::Red)]);
        assert_eq!(
            l.next(&running),
            Next::Wait(vec![api.url.clone(), web.url.clone()])
        );
        let green = seen(&[(&api, Ci::Green), (&web, Ci::Red)]);
        assert_eq!(l.next(&green), Next::Fix(web.url.clone()));
        // A provider whose rounds stopped holds nothing.
        l.prs[0].stopped = "stopped".into();
        assert_eq!(l.next(&both_red), Next::Fix(web.url.clone()));
        let done = seen(&[(&api, Ci::Merged), (&web, Ci::Green)]);
        assert_eq!(l.next(&done), Next::Done);
    }

    #[test]
    fn the_same_failure_twice_in_a_row_stops_as_its_own_problem() {
        let api = pr("acme/orders-api", 4);
        let mut l = RepoCi::of(std::slice::from_ref(&api), &[], None);
        assert_eq!(l.begin(&api.url, "a", 10), Begin::Go(1));
        // Another failure after it: progress.
        assert_eq!(l.begin(&api.url, "b", 10), Begin::Go(2));
        assert_eq!(l.begin(&api.url, "b", 10), Begin::Go(3));
        let Begin::Stop(why) = l.begin(&api.url, "b", 10) else {
            panic!("a second round without progress goes on")
        };
        assert!(why.contains("CoderHelm") && why.contains("its own dead end"));
        assert!(l.fixing.is_empty());
        assert_eq!(l.entry(&api.url).unwrap().rounds, 3);
    }
}
