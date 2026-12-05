//! xu. A ticket asked the bookstore's orders service to return a book's
//! price in cents and the storefront to show it. The plan changed both
//! repositories and the run opened a pull request in each. CI failed on the
//! storefront's: a price test still expected the old shape. The run's CI
//! loop read both heads, saw a red one, and finished with the pull requests
//! open, saying CoderHelm fixes CI only inside a single repository.
//! Nothing fixed the storefront, and the red check was left for a person.
//!
//! Why: the loop for a run with several pull requests only read CI. The
//! fix rounds, the mode diagnosis and the progress rule lived in the
//! single repository loop, which reads one repository and one branch from
//! the run record.
//!
//! Guarantee: each pull request of such a run is kept on its own entry
//! (`common::repo_ci`). A red one gets the same CI fix round a single
//! repository takes (`mode_cause`, then `run_fix_round` on its branch),
//! counted on its entry, and the run waits for CI on what it pushed. One
//! that builds on another repository's change (the plan's order) waits
//! while that one is red or its CI runs; the others go on by themselves.
//! Rounds go on while the failure changes; rounds in a row that meet the
//! same failure stop that pull request's rounds as CoderHelm's own problem,
//! never a person's. The run ends only when every pull request is settled,
//! offered for merge in the plan's order, and it names a person only for a
//! typed person-only reason.

use std::collections::HashMap;

use common::person_only::{admit, Grantor, Want};
use common::repo_ci::{Begin, Ci, Next, RepoCi};
use common::run_prs::RunPr;

const RESUME: &str = include_str!("../resume.rs");
const USUAL: u32 = 10;

const ORDERS: &str = "acme/orders-api";
const SHOP: &str = "acme/shop";

fn pr(repo: &str, n: u64) -> RunPr {
    RunPr {
        repo: repo.into(),
        pr_number: n,
        branch: "coderhelm/price-in-cents".into(),
        url: format!("https://github.com/{repo}/pull/{n}"),
        outcome: String::new(),
    }
}

/// One pull request in the replay: what CI says after each of its rounds
/// (`None` green, `Some` red with that failure), and what it says now.
struct Repo {
    after_rounds: Vec<Option<&'static str>>,
    now: Ci,
    failure: &'static str,
    /// CI on its head still runs for this many looks.
    running: u32,
}

/// How a replayed run ended, and what it did on the way.
#[derive(Debug, Default)]
struct Ended {
    /// Every round, by pull request URL, in the order they ran.
    rounds: Vec<String>,
    /// Pull requests offered for merge, in order.
    offered: Vec<String>,
    /// Own problems recorded.
    own: Vec<String>,
    stopped: Vec<String>,
    person: Vec<String>,
    /// For each look, the pull requests the run waited on.
    waits: Vec<Vec<String>>,
}

/// Runs the ledger the way `resume_multi_repo` does: one decision per look,
/// a round on the pull request it names, CI on what that round pushed.
fn replay(ledger: &mut RepoCi, world: &mut HashMap<String, Repo>) -> Ended {
    let mut out = Ended::default();
    for _ in 0..200 {
        let seen: HashMap<String, Ci> = world.iter().map(|(u, r)| (u.clone(), r.now)).collect();
        match ledger.next(&seen) {
            Next::Fix(url) => {
                let r = world.get_mut(&url).unwrap();
                match ledger.begin(&url, r.failure, USUAL) {
                    Begin::Go(n) => {
                        out.rounds.push(url.clone());
                        let next = r
                            .after_rounds
                            .get(n as usize - 1)
                            .copied()
                            .unwrap_or_else(|| r.after_rounds.last().copied().flatten());
                        match next {
                            Some(f) => r.failure = f,
                            None => r.failure = "",
                        }
                        // CI runs on what the round pushed.
                        r.now = Ci::Pending;
                        r.running = 1;
                        ledger.after_round(&url);
                    }
                    Begin::Stop(why) => out.own.push(why),
                }
            }
            Next::Wait(urls) => {
                out.waits.push(urls);
                for r in world.values_mut() {
                    if r.now == Ci::Pending {
                        if r.running > 0 {
                            r.running -= 1;
                        } else if r.failure.is_empty() {
                            r.now = Ci::Green;
                        } else {
                            r.now = Ci::Red;
                        }
                    }
                }
            }
            Next::Done => {
                out.offered = ledger.prs.iter().map(|p| p.url.clone()).collect();
                for p in &ledger.prs {
                    world.get_mut(&p.url).unwrap().now = Ci::Merged;
                }
                return out;
            }
            Next::Settled { stopped, person } => {
                out.offered = ledger.prs.iter().map(|p| p.url.clone()).collect();
                out.stopped = stopped;
                out.person = person;
                return out;
            }
        }
    }
    panic!("the run never settled: {out:?}");
}

fn repo(now: Ci, failure: &'static str, after_rounds: &[Option<&'static str>]) -> Repo {
    Repo {
        after_rounds: after_rounds.to_vec(),
        now,
        failure,
        running: 0,
    }
}

fn plan() -> Vec<String> {
    vec![ORDERS.to_string(), SHOP.to_string()]
}

/// The storefront's pull request is red and the orders service's green:
/// the storefront gets its round, CI goes green, and both are offered for
/// merge, the orders service first.
#[test]
fn a_red_pull_request_in_one_repository_is_fixed_and_merged() {
    let (api, web) = (pr(ORDERS, 31), pr(SHOP, 52));
    let mut ledger = RepoCi::of(&[web.clone(), api.clone()], &plan(), None);
    let mut world = HashMap::from([
        (api.url.clone(), repo(Ci::Green, "", &[])),
        (
            web.url.clone(),
            repo(
                Ci::Red,
                "price.test.ts: expected 1299, got \"12.99\"",
                &[None],
            ),
        ),
    ]);
    let end = replay(&mut ledger, &mut world);
    assert_eq!(end.rounds, vec![web.url.clone()]);
    assert_eq!(end.offered, vec![api.url.clone(), web.url.clone()]);
    assert!(end.own.is_empty() && end.stopped.is_empty() && end.person.is_empty());
    assert!(world.values().all(|r| r.now == Ci::Merged));
}

/// Both red, no plan order between them: each gets its own rounds, the one
/// with fewer rounds first, and a second failure after a fix is progress.
#[test]
fn both_red_both_get_their_rounds_and_go_green() {
    let (api, web) = (pr(ORDERS, 31), pr(SHOP, 52));
    let mut ledger = RepoCi::of(&[api.clone(), web.clone()], &[], None);
    let mut world = HashMap::from([
        (
            api.url.clone(),
            repo(
                Ci::Red,
                "orders.rs: mismatched types",
                &[Some("orders_test.rs: price_cents missing"), None],
            ),
        ),
        (
            web.url.clone(),
            repo(Ci::Red, "price.test.ts: expected 1299", &[None]),
        ),
    ]);
    let end = replay(&mut ledger, &mut world);
    // Independent: the storefront's round doesn't wait for the orders
    // service to go green.
    assert_eq!(
        end.rounds,
        vec![api.url.clone(), web.url.clone(), api.url.clone()]
    );
    assert!(end.own.is_empty() && end.stopped.is_empty());
    assert!(world.values().all(|r| r.now == Ci::Merged));
    assert_eq!(ledger.entry(&api.url).unwrap().rounds, 2);
    assert_eq!(ledger.entry(&web.url).unwrap().rounds, 1);
}

/// A pull request whose rounds keep meeting the same failure stops after
/// the bound, as CoderHelm's own problem: no person is named, the other
/// pull request is still fixed and offered, and the run's ending is the
/// stop.
#[test]
fn a_stuck_pull_request_stops_after_the_bound_as_its_own_problem() {
    let (api, web) = (pr(ORDERS, 31), pr(SHOP, 52));
    let mut ledger = RepoCi::of(&[api.clone(), web.clone()], &[], None);
    let same = "checkout.spec.ts: timeout waiting for #pay";
    let mut world = HashMap::from([
        (
            api.url.clone(),
            repo(Ci::Red, "orders.rs: mismatched types", &[None]),
        ),
        (web.url.clone(), repo(Ci::Red, same, &[Some(same)])),
    ]);
    let end = replay(&mut ledger, &mut world);
    let stuck = ledger.entry(&web.url).unwrap();
    // Two rounds met the same failure in a row: the third never starts.
    assert_eq!(stuck.rounds, 2);
    assert_eq!(end.rounds.iter().filter(|u| **u == web.url).count(), 2);
    assert_eq!(end.stopped, vec![web.url.clone()]);
    assert!(end.person.is_empty() && stuck.person.is_empty());
    assert_eq!(end.own.len(), 1);
    assert!(end.own[0].contains("CoderHelm") && end.own[0].contains("its own dead end"));
    for words in ["a person", "you ", "manual", "hand"] {
        assert!(!end.own[0].to_lowercase().contains(words), "{}", end.own[0]);
    }
    // The other repository was fixed meanwhile.
    assert_eq!(world[&api.url].now, Ci::Green);
    // While the failure changes, the rounds go on past two.
    let mut moving = RepoCi::of(std::slice::from_ref(&web), &[], None);
    let mut world = HashMap::from([(
        web.url.clone(),
        repo(Ci::Red, "a", &[Some("b"), Some("c"), Some("d"), None]),
    )]);
    let end = replay(&mut moving, &mut world);
    assert_eq!(end.rounds.len(), 4);
    assert!(end.own.is_empty());
}

/// The storefront builds on the orders service's change (the plan's
/// order): it waits while the orders service is red or its CI runs, gets
/// its round once that one is green, and they are offered in that order.
/// A stopped provider never holds the rest.
#[test]
fn a_dependent_repository_waits_for_the_one_it_builds_on() {
    let (api, web) = (pr(ORDERS, 31), pr(SHOP, 52));
    let mut ledger = RepoCi::of(&[web.clone(), api.clone()], &plan(), None);
    assert_eq!(ledger.prs[1].after, vec![ORDERS.to_string()]);
    let mut world = HashMap::from([
        (
            api.url.clone(),
            repo(Ci::Red, "orders.rs: price_cents not found", &[None]),
        ),
        (
            web.url.clone(),
            repo(Ci::Red, "api.ts: property price_cents missing", &[None]),
        ),
    ]);
    let end = replay(&mut ledger, &mut world);
    assert_eq!(end.rounds, vec![api.url.clone(), web.url.clone()]);
    // While the orders service's CI ran, the storefront waited on it.
    assert!(end.waits.iter().any(|w| w.contains(&web.url)));
    assert_eq!(end.offered, vec![api.url.clone(), web.url.clone()]);

    // The orders service stuck: once its rounds stop, the storefront goes
    // on by itself.
    let mut ledger = RepoCi::of(&[api.clone(), web.clone()], &plan(), None);
    let mut world = HashMap::from([
        (api.url.clone(), repo(Ci::Red, "x", &[Some("x")])),
        (web.url.clone(), repo(Ci::Red, "y", &[None])),
    ]);
    let end = replay(&mut ledger, &mut world);
    assert_eq!(end.stopped, vec![api.url.clone()]);
    assert_eq!(world[&web.url].now, Ci::Green);
    let web_first = end.rounds.iter().position(|u| *u == web.url).unwrap();
    let api_last = end.rounds.iter().rposition(|u| *u == api.url).unwrap();
    assert!(api_last < web_first, "{:?}", end.rounds);
}

/// Only a typed person-only reason holds a red pull request for a person;
/// words that name what CoderHelm owns never do.
#[test]
fn only_a_typed_person_only_reason_holds_a_red_pull_request() {
    let (api, web) = (pr(ORDERS, 31), pr(SHOP, 52));
    let mut ledger = RepoCi::of(&[api.clone(), web.clone()], &plan(), None);
    let grant = admit(
        Want::Grant(Grantor::RepoAdmin),
        "actions:write for the GitHub App on acme/shop, to start the deploy preview",
    )
    .expect("a permission only an admin grants");
    ledger.hold_for_person(&web.url, &grant);
    let seen = HashMap::from([(api.url.clone(), Ci::Green), (web.url.clone(), Ci::Red)]);
    assert_eq!(
        ledger.next(&seen),
        Next::Settled {
            stopped: vec![],
            person: vec![web.url.clone()]
        }
    );
    assert!(ledger
        .entry(&web.url)
        .unwrap()
        .person
        .contains("actions:write"));
    // CoderHelm's own sandbox is never a person's to grant.
    assert!(admit(
        Want::Grant(Grantor::RepoAdmin),
        "the sandbox's network allowlist blocks the package registry"
    )
    .is_err());
}

/// The run's CI loop for several pull requests runs the single repository
/// round, keeps the ledger, and names a person only through the typed
/// reason. The sentence that left red CI open is gone.
#[test]
fn the_multi_repository_loop_runs_rounds_through_the_ledger() {
    let start = RESUME
        .find("\nasync fn resume_multi_repo(")
        .expect("resume_multi_repo");
    let end = RESUME[start..]
        .find("\nstruct RepoRed")
        .map(|i| start + i)
        .expect("RepoRed");
    let multi = &RESUME[start..end];
    for call in [
        "RepoCi::of(",
        "ledger.next(&seen)",
        "ledger.begin(",
        "mode_cause(",
        "run_repo_round(",
        "stop_repo_rounds(",
        "stop_red(",
        "ready_in_merge_order(",
        "claim_for_round(",
    ] {
        assert!(multi.contains(call), "resume_multi_repo lost {call}");
    }
    let round = super::fixture::fn_src(RESUME, "\nasync fn run_repo_round(");
    assert!(round.contains("run_fix_round("));
    assert!(round.contains("hold_for_person("));
    assert!(round.contains("person_only::{admit"));
    let stop = super::fixture::fn_src(RESUME, "\nasync fn stop_repo_rounds(");
    assert!(stop.contains("own_problems::record("));
    assert!(!stop.contains("wait_for_review(") && !stop.contains("NEEDS_INPUT"));
    // The parked round runs for the pull request it belongs to.
    assert!(multi.contains("ledger.entry(&ledger.fixing)"));
    let low = RESUME.to_lowercase();
    assert!(!low.contains("one repository at a time"));
    assert!(!low.contains("so it finished with the pull requests open"));
    // The single repository loop and these rounds read the same rules.
    assert_eq!(RESUME.matches("{CI_FIX_RULES}").count(), 2);
}
