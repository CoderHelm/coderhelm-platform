//! wi. An installation with no runs for days still logged GitHub rate
//! limits every day. GitHub had most of each hour left: what refused the
//! requests was CoderHelm's own hourly cap per sweep, which the stuck-review
//! and pull-request sweeps reached every hour. They read every open pull
//! request's checks, reviews and status again on every cycle, and the reads
//! were counted, because the validators that make an unchanged read free
//! were kept only in the process that made them, and each cycle ran on
//! whichever of the worker's processes was free. Once a sweep reached its
//! cap, even a read GitHub would have answered free was refused, and each
//! refusal was logged as a GitHub rate limit, one warning per pull request.
//!
//! Guarantees: a read nobody waits on (a sweep's, a run's own steps') is
//! kept with its validator for every process, so a sweep asks GitHub only
//! whether it changed and an unchanged item costs nothing; a sweep at its
//! own cap may still ask conditionally (a bounded grace for reads that did
//! change), while the share kept for runs and a spent limit still hold it;
//! a sweep reaching its own cap is logged as pacing, never as GitHub's rate
//! limit; and the stuck-review sweep stops at its budget instead of warning
//! for every pull request left.

use std::sync::atomic::Ordering;

use crate::clients::github::budget_tests::{client, counts, github, read};
use crate::clients::{github_budget as ledger, github_cache};
use common::github_budget::{self as rules, caller as who, Hold, Spend};

const SEND: &str = include_str!("../../clients/github.rs");
const SWEEP: &str = include_str!("../review_sweep.rs");
const MAIN: &str = include_str!("../../main.rs");

fn body(src: &'static str, sig: &str) -> &'static str {
    let start = src.find(sig).unwrap_or_else(|| panic!("{sig}"));
    let rest = &src[start..];
    &rest[..rest.find("\n    }\n").map(|i| i + 6).unwrap_or(rest.len())]
}

/// Three sweep cycles of an idle installation, each on a process that has
/// never made these reads (a pull request list and two heads' checks):
/// GitHub counts the first cycle's reads and none after it.
#[tokio::test]
async fn an_idle_installations_sweep_makes_no_counted_repeat_reads() {
    let id = 930_101;
    let (base, hits) = github(4_500).await;
    let urls = [
        format!("{base}/repos/acme/site/pulls?state=open&per_page=100"),
        format!(
            "{base}/repos/acme/site/commits/0123456789abcdef0123456789abcdef01234567/check-runs"
        ),
        format!(
            "{base}/repos/acme/site/commits/89abcdef0123456789abcdef0123456789abcdef/check-runs"
        ),
    ];
    for cycle in 0..3 {
        // A new process: nothing this one kept.
        github_cache::forget_installation(id);
        let c = client(id);
        ledger::scoped(who::SWEEP_REVIEW, async {
            for u in &urls {
                assert_eq!(read(&c, u).await.unwrap()["state"], "open", "{cycle}");
            }
        })
        .await;
    }
    assert_eq!(hits.load(Ordering::SeqCst), 9, "every cycle still asks");
    let spent = counts(id);
    assert_eq!(
        spent[who::SWEEP_REVIEW],
        ledger::Counts {
            sent: 3,
            not_modified: 6,
            ..Default::default()
        },
        "only the first cycle's reads are counted"
    );
    ledger::drain_routes(id);

    // Work a person waits on reads only its process's own: a new process
    // asks it whole.
    github_cache::forget_installation(id);
    ledger::scoped(who::REVIEW, async {
        read(&client(id), &urls[1]).await.unwrap()
    })
    .await;
    assert_eq!(counts(id)[who::REVIEW].sent, 1);
    ledger::drain_routes(id);
}

/// The budget, read from GitHub's own headers, stops a sweep before the
/// runs' share and lets a run through; at the sweep's own cap a read that
/// only asks whether it changed still goes and costs nothing.
#[tokio::test]
async fn the_budget_stops_a_sweep_before_the_limit_and_lets_a_run_through() {
    // 2,400 of 5,000 left: under the half kept for runs.
    let id = 930_102;
    let (base, hits) = github(2_400).await;
    let c = client(id);
    let url = format!("{base}/repos/acme/site/pulls/7");
    ledger::scoped(who::RUN, async { read(&c, &url).await.unwrap() }).await;
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let held = ledger::scoped(who::SWEEP_REVIEW, async { read(&c, &url).await }).await;
    assert!(held.unwrap_err().to_string().contains("kept for runs"));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "the sweep's read never left"
    );
    // A run's step still goes, to the share kept for people.
    ledger::scoped(who::CI, async { read(&c, &url).await.unwrap() }).await;
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    counts(id);
    ledger::drain_routes(id);

    // Plenty left, but the sweep made its hour's requests.
    let id = 930_103;
    let (base, hits) = github(4_500).await;
    let c = client(id);
    let kept = format!("{base}/repos/acme/site/pulls/8");
    let fresh = format!("{base}/repos/acme/site/pulls/9");
    ledger::scoped(who::SWEEP_REVIEW, async { read(&c, &kept).await.unwrap() }).await;
    let cap = rules::hourly_cap(who::SWEEP_REVIEW).unwrap();
    let hour = chrono::Utc::now().timestamp() as u64 / 3600;
    ledger::adopt(
        id,
        hour,
        &std::collections::HashMap::from([(who::SWEEP_REVIEW.to_string(), cap)]),
        None,
        0,
        hour * 3600,
    );
    ledger::scoped(who::SWEEP_REVIEW, async {
        // Asked before: asked conditionally, 304, not counted.
        assert_eq!(read(&c, &kept).await.unwrap()["state"], "open");
        // Never asked: held for the next hour.
        let e = read(&c, &fresh).await.unwrap_err();
        assert!(e.to_string().contains("made its requests for this hour"));
    })
    .await;
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    let spent = counts(id);
    assert_eq!(spent[who::SWEEP_REVIEW].not_modified, 1);
    assert_eq!(spent[who::SWEEP_REVIEW].held, 1);
    // ...while a run's read goes whatever the sweeps did.
    ledger::scoped(who::RUN, async { read(&c, &fresh).await.unwrap() }).await;
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    counts(id);
    ledger::drain_routes(id);
}

#[test]
fn a_sweeps_own_cap_is_pacing_not_a_rate_limit() {
    let cap = rules::hourly_cap(who::SWEEP_PR_WATCH).unwrap();
    let b = Some(rules::Budget {
        remaining: 4_400,
        limit: 5_000,
        reset: 1_800_000_000,
    });
    let now = 1_800_000_000 - 1_000;
    let Spend::Hold { why, .. } = rules::decide_read(who::SWEEP_PR_WATCH, b, None, cap, now, false)
    else {
        panic!("held at the cap");
    };
    assert_eq!(why, Hold::HourlyCap);
    assert!(!why.alarms());
    // The held request is logged by `RateLimited::held`: the rate-limit
    // line only for holds that alarm, the pacing line for a sweep's cap.
    let held = body(SEND, "    fn held(wait_secs: u64");
    assert!(held.contains("if why.alarms()"));
    assert!(held.contains("event = PACED_EVENT"));
    let send = body(SEND, "    async fn send_tracked(");
    assert!(send.contains("RateLimited::held("));
    assert!(!send.contains("RateLimited::logged("));
}

#[test]
fn reads_are_shared_before_they_are_asked_and_after_they_change() {
    let send = body(SEND, "    async fn send_tracked(");
    let shared_get = send.find("github_shared::get(").unwrap();
    let conditional = send.find("IF_NONE_MATCH").unwrap();
    let admit = send.find("github_budget::admit(").unwrap();
    assert!(shared_get < conditional && conditional < admit);
    assert!(send.contains("admit(self.installation_id, now, asked.is_some())"));
    assert!(send.contains("github_shared::put("));
    // The worker keeps them on its table.
    assert!(MAIN.contains("clients::github_shared::set_store("));
    // The stuck-review sweep stops at its budget, once, not per pull request.
    let repo = body(SWEEP, "async fn sweep_repo(");
    let stop = repo.find("if github.held() {").unwrap();
    assert!(stop < repo.find("close_stale(").unwrap());
}
