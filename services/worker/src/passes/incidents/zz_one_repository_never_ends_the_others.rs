//! zz. A plan had work in two repositories. A teammate's open pull request
//! in one of them raised a question that stopped every step before the
//! other was built, until the run said it couldn't build it. In another run
//! the token limit refused both repositories, each refusal was kept as that
//! repository's failure, and the run ended with a line naming no cause.
//!
//! Guarantee: a question holds its own repository only; an error every
//! repository would meet reaches the run's one error path with its type;
//! and a run with no pull request says the real reason.

use common::plan_repos::{Next, PlanRepos};
use common::run_recovery::{classify, Kind};

use super::fixture::fn_src;
use crate::passes::{no_pull_request_error, stops_every_repository};

type Error = Box<dyn std::error::Error + Send + Sync>;

const SHOP: &str = "fernway/shop";
const MAIL: &str = "fernway/mail";
/// An installation no other test marks: what GitHub last answered is kept per
/// installation for the whole process, and the client's tests use 0.
const INSTALL: u64 = 888_000_071;

const LIMIT: &str = "Monthly new tokens limit reached (4.1M of 4M). New model calls are stopped \
     until the month turns or an admin raises the limit in Settings, Token limits.";

fn plan() -> PlanRepos {
    PlanRepos::of_tasks(
        SHOP,
        "## fernway/shop\n- [ ] 1 Show the gift note\n## fernway/mail\n- [ ] 2 Print the gift note\n",
    )
    .unwrap()
}

#[test]
fn a_question_holds_its_own_repository_only() {
    let mut p = plan();
    p.part_mut(MAIL).unwrap().held = "open_pr:fernway/mail#12".into();
    assert_eq!(p.next(), Next::Build(vec![SHOP.into()]), "the rest first");
    // The rest is built: nothing is owed, so the wait can be written
    // (`run_ending::PLAN_GATE`) and the plan sweep spends no step on it.
    let p = p.with_prs([(SHOP, 7)]);
    assert!(p.owed().is_empty());
    // Kept on the run, so a later step doesn't decide it again.
    let back = PlanRepos::from_json(&p.to_json()).unwrap();
    assert_eq!(back.parts[1].held, "open_pr:fernway/mail#12");
    // Its pull request settles it.
    let p = p.with_prs([(MAIL, 9)]);
    assert!(p.parts[1].held.is_empty());
    assert_eq!(p.next(), Next::Done);
}

#[test]
fn an_error_every_repository_meets_reaches_the_runs_error_path() {
    for text in [
        LIMIT,
        "HTTP status server error (502 Bad Gateway) for url \
         (https://api.github.com/repos/fernway/shop/pulls): {\"message\":\"Server Error\"}",
        "Implement failed: CoderHelm's servers didn't answer (broker_unreachable)",
        "Run cancelled by user",
    ] {
        let e: Error = text.into();
        assert!(stops_every_repository(&*e, INSTALL), "{text}");
    }
    // A repository's own verdict stays its own, whatever its tasks say.
    for text in [
        "Stopped before opening a pull request: 2 of 5 planned tasks are not done \
         (`src/http/timeout.ts`, `src/http/rate limit.ts`). The work so far is on branch `x`.",
        "fernway/mail: Stopped without a pull request: the coder made no write to the branch, \
         although the ticket and plan say what to build (1 planned task(s): `src/timeout.ts`).",
        "The type checker found an error nobody expected",
    ] {
        let e: Error = text.into();
        assert!(!stops_every_repository(&*e, INSTALL), "{text}");
    }
}

#[test]
fn a_run_with_no_pull_request_says_the_real_reason() {
    let first: Error = "The type checker found an error nobody expected".into();
    assert!(no_pull_request_error(Some(first), "", &plan())
        .to_string()
        .contains("type checker"));
    // The limit that kept the next step back is a pause with its own wake.
    let first: Error = "The coder stopped".into();
    let e = no_pull_request_error(Some(first), LIMIT, &plan());
    assert_eq!(classify(&e.to_string()).kind, Kind::TokenLimit);
    let e = no_pull_request_error(None, "no queue to continue on", &plan());
    assert_eq!(e.to_string(), "no queue to continue on");
}

#[test]
fn the_loop_builds_the_rest_before_it_asks() {
    let src = include_str!("../mod.rs");
    let from = src.find("let mut asked: Vec<AskedPr>").expect("the loop");
    let part = &src[from..];
    let built = part.find("let piped = run_repo_pipeline(").unwrap();
    let kept = built + part[built..].find("plan_continue::record(").unwrap();
    let whole = part.find("if let Some(e) = whole_run {").unwrap();
    let next = part
        .find("The plan still has tasks in {}: the next step builds them")
        .unwrap();
    let ask = part.find("ask_about_open_pr(").unwrap();
    assert!(
        built < kept && kept < whole,
        "the plan is kept, then the error"
    );
    assert!(whole < next, "an outage is never counted as a step of work");
    assert!(next < ask, "the question comes after the last build");
    assert!(!src.contains("Multi-repo pipeline produced no PRs"));
    assert!(fn_src(src, "async fn ask_about_open_pr(").contains("mark_run_needs_input("));
}
