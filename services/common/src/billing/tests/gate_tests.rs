//! Enforcement (spec 23.4): the Free limits at the points where work
//! starts, the marker, meter equals gate, GitHub account keying, the month
//! turn, failing open, and nothing at all while billing isn't enforced or on
//! a self-hosted install.

use super::*;
use crate::billing::counter::MemoryPlanCounter;
use crate::billing::entitlements::{entitlements_with, Sources};
use crate::billing::store::{row_to_item, Cond, Memory, Table};
use crate::billing::types::{BillingRow, State, FLAGS_PK, FLAGS_SK};
use crate::billing::usage::RUNS_FIELD;
use serde_json::json;

const TEAM: &str = "TEAM#acme";

fn at(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn now() -> DateTime<Utc> {
    at("2026-12-11T12:00:00Z")
}

async fn table(team: &str, state: Option<State>, internal: bool, enforced: bool) -> Memory {
    let m = Memory::new();
    put_row(&m, team, state, internal).await;
    m.put(
        json!({"pk": FLAGS_PK, "sk": FLAGS_SK, "enforced": enforced})
            .as_object()
            .cloned()
            .unwrap(),
        Cond::Any,
    )
    .await
    .unwrap();
    m
}

async fn put_row(m: &Memory, team: &str, state: Option<State>, internal: bool) {
    if let Some(s) = state {
        let mut r = BillingRow::free(team);
        r.state = s;
        r.plan = s.plan();
        r.internal = internal;
        m.put(row_to_item(&r), Cond::Any).await.unwrap();
    }
}

async fn ent_at(
    m: &Memory,
    c: &MemoryPlanCounter,
    team: &str,
    when: DateTime<Utc>,
) -> Entitlements {
    entitlements_with(
        &Sources {
            table: m,
            usage: c,
            self_hosted: false,
        },
        team,
        when,
    )
    .await
}

async fn ent(m: &Memory, c: &MemoryPlanCounter) -> Entitlements {
    ent_at(m, c, TEAM, now()).await
}

/// Starts `n` new runs, each through a fresh read (as the worker does),
/// and returns how many started.
async fn start_runs(m: &Memory, c: &MemoryPlanCounter, from: u32, n: u32) -> u32 {
    let mut started = 0;
    for i in from..from + n {
        let e = ent(m, c).await;
        let g = e.can_start_run_with(Some(c), &format!("run-{i}")).await;
        if run_pause(&e, g).is_none() {
            started += 1;
        }
    }
    started
}

#[tokio::test]
async fn the_25th_run_starts_and_the_26th_waits_on_the_plan() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let c = MemoryPlanCounter::new();
    assert_eq!(start_runs(&m, &c, 0, 25).await, 25);
    let e = ent(&m, &c).await;
    let p =
        run_pause(&e, e.can_start_run_with(Some(&c), "run-25").await).expect("the 26th run waits");
    assert_eq!(p.kind, PauseKind::PlanLimit);
    assert_eq!((p.used, p.max), (25, 25));
    assert_eq!(p.resumes_at, "2027-01-01T00:00:00Z");
    assert!(!p.mid_run(), "a run that never started");
    assert!(p.line.contains("Free plan limit reached (25 of 25 runs"));
    assert_eq!(
        c.count(TEAM, "2026-12", RUNS_FIELD),
        25,
        "the waiting run isn't counted"
    );
}

#[tokio::test]
async fn a_run_woken_three_times_counts_once() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let c = MemoryPlanCounter::new();
    for _ in 0..3 {
        let e = ent(&m, &c).await;
        assert!(e.can_start_run_with(Some(&c), "run-a").await.is_go());
    }
    assert_eq!(c.count(TEAM, "2026-12", RUNS_FIELD), 1);
    // At the limit, a run counted before still goes on.
    c.set(TEAM, "2026-12", RUNS_FIELD, 25);
    let e = ent(&m, &c).await;
    assert!(e.can_start_run_with(Some(&c), "run-a").await.is_go());
    assert!(!e.can_start_run_with(Some(&c), "run-b").await.is_go());
}

#[tokio::test]
async fn the_101st_pull_request_is_skipped_and_a_re_review_still_runs() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let c = MemoryPlanCounter::new();
    for pr in 1..=100u64 {
        let e = ent(&m, &c).await;
        assert!(
            e.can_review_with(Some(&c), "acme/web", pr).await.is_go(),
            "{pr}"
        );
    }
    let e = ent(&m, &c).await;
    assert_eq!(
        e.can_review_with(Some(&c), "acme/web", 101).await,
        Gate::Wait {
            kind: LimitKind::Reviews,
            resets_at: "2027-01-01T00:00:00Z".into()
        }
    );
    // Pushes to a pull request reviewed this month are reviewed again.
    assert!(e.can_review_with(Some(&c), "Acme/Web", 7).await.is_go());
    // The same pull request next month counts again (and has room).
    let jan = ent_at(&m, &c, TEAM, at("2027-01-02T09:00:00Z")).await;
    assert!(jan.can_review_with(Some(&c), "acme/web", 7).await.is_go());
    assert_eq!(
        c.count(TEAM, "2027-01", crate::billing::usage::REVIEWS_FIELD),
        1
    );
}

#[tokio::test]
async fn the_third_repository_is_refused_and_build_minutes_cap_builds() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let c = MemoryPlanCounter::new();
    let e = ent(&m, &c).await;
    assert!(e.can_activate_repo(1).is_go());
    assert!(matches!(
        e.can_activate_repo(2),
        Gate::Wait {
            kind: LimitKind::Repos,
            ..
        }
    ));
    assert!(build_pause(&e).is_none());
    c.set(
        TEAM,
        "2026-12",
        crate::billing::usage::BUILD_SECONDS_FIELD,
        1000 * 60,
    );
    let e = ent(&m, &c).await;
    let p = build_pause(&e).expect("builds wait");
    assert_eq!(p.limit, crate::token_room::PLAN_BUILD_MINUTES);
    assert!(p.mid_run(), "the run had started: it goes first when woken");
    assert!(p.line.contains("build minutes for this month are used"));
}

#[tokio::test]
async fn not_enforced_nothing_waits_but_runs_are_counted() {
    let m = table(TEAM, Some(State::Free), false, false).await;
    let c = MemoryPlanCounter::new();
    assert_eq!(start_runs(&m, &c, 0, 40).await, 40, "nothing pauses");
    let e = ent(&m, &c).await;
    assert!(e.limits.is_unlimited());
    for pr in 1..=120 {
        assert!(e.can_review_with(Some(&c), "acme/web", pr).await.is_go());
    }
    assert!(e.can_activate_repo(50).is_go());
    assert!(build_pause(&e).is_none());
    assert_eq!(c.count(TEAM, "2026-12", RUNS_FIELD), 40, "still counted");
}

#[tokio::test]
async fn team_internal_and_every_paid_state_are_never_limited() {
    for (s, internal) in [
        (State::Active, false),
        (State::Canceling, false),
        (State::PastDue, false),
        (State::Internal, true),
        (State::Free, true),
    ] {
        let m = table(TEAM, Some(s), internal, true).await;
        let c = MemoryPlanCounter::new();
        c.set(TEAM, "2026-12", RUNS_FIELD, 5000);
        let e = ent(&m, &c).await;
        assert!(e.can_start_run_with(Some(&c), "r").await.is_go(), "{s:?}");
        assert!(e.can_activate_repo(500).is_go(), "{s:?}");
    }
}

#[tokio::test]
async fn restricted_and_disputed_follow_free_limits() {
    for s in [State::Restricted, State::Disputed] {
        let m = table(TEAM, Some(s), false, true).await;
        let c = MemoryPlanCounter::new();
        c.set(TEAM, "2026-12", RUNS_FIELD, 25);
        let e = ent(&m, &c).await;
        assert!(!e.can_start_run_with(Some(&c), "r").await.is_go(), "{s:?}");
    }
}

#[tokio::test]
async fn self_hosted_is_never_limited_and_never_read() {
    let m = Memory::new();
    m.panic_on_read();
    let c = MemoryPlanCounter::new();
    let e = entitlements_with(
        &Sources {
            table: &m,
            usage: &c,
            self_hosted: true,
        },
        TEAM,
        now(),
    )
    .await;
    for i in 0..1000 {
        assert!(e
            .can_start_run_with(Some(&c), &format!("r{i}"))
            .await
            .is_go());
    }
    assert!(e.can_activate_repo(10).is_go());
    assert!(build_pause(&e).is_none());
    assert_eq!(
        c.takes.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "nothing is counted on a self-hosted install"
    );
    // The deployment-level gates answer go without a runtime.
    assert!(!hosted());
    assert!(run_gate(TEAM, "r").await.is_none());
    assert!(review_gate(TEAM, "acme/web", 1).await.is_go());
    assert!(repo_gate(TEAM, 99).await.is_go());
    assert!(!free_installation_taken(TEAM, 42).await);
}

#[tokio::test]
async fn meter_equals_gate_after_any_mix() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let c = MemoryPlanCounter::new();
    let mut started = 0u64;
    // Runs, re-wakes of the same runs, retries (new ids), and re-reviews.
    for i in 0..40u32 {
        let id = format!("run-{}", i % 30);
        let e = ent(&m, &c).await;
        let before = e.usage.runs;
        if e.can_start_run_with(Some(&c), &id).await.is_go()
            && ent(&m, &c).await.usage.runs > before
        {
            started += 1;
        }
        let _ = e
            .can_review_with(Some(&c), "acme/web", u64::from(i % 7))
            .await;
    }
    let e = ent(&m, &c).await;
    assert_eq!(e.usage.runs, started);
    assert_eq!(e.usage.runs, 25, "the meter stops where the gate stops");
    assert_eq!(e.usage.reviews, 7);
    // The meter's 25 of 25 is the gate's refusal.
    assert!(!e.can_start_run_with(Some(&c), "fresh").await.is_go());
}

#[tokio::test]
async fn a_new_team_on_the_same_github_account_keeps_the_month() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    put_row(&m, "TEAM#fresh", Some(State::Free), false).await;
    let c = MemoryPlanCounter::new();
    c.link(TEAM, 4242);
    assert_eq!(start_runs(&m, &c, 0, 25).await, 25);
    // Unlinked from the first team and linked to a fresh one (or the App
    // reinstalled: the account id stays).
    c.unlink(TEAM);
    c.link("TEAM#fresh", 4242);
    let e = ent_at(&m, &c, "TEAM#fresh", now()).await;
    assert!(!e.can_start_run_with(Some(&c), "x").await.is_go());
}

#[tokio::test]
async fn our_own_failure_lets_the_work_go() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let c = MemoryPlanCounter::new();
    c.set(TEAM, "2026-12", RUNS_FIELD, 25);
    c.fail();
    let e = ent(&m, &c).await;
    assert!(e.can_start_run_with(Some(&c), "r").await.is_go());
    assert!(e.can_review_with(Some(&c), "acme/web", 3).await.is_go());
    // A billing table that can't be read: unlimited.
    let e = entitlements_with(
        &Sources {
            table: &FailingTable,
            usage: &c,
            self_hosted: false,
        },
        TEAM,
        now(),
    )
    .await;
    assert!(e.limits.is_unlimited());
}

struct FailingTable;

#[async_trait::async_trait]
impl crate::billing::store::Table for FailingTable {
    async fn get(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<crate::billing::store::Item>, crate::billing::store::StoreError> {
        Err(crate::billing::store::StoreError::Other("injected".into()))
    }
    async fn put(
        &self,
        _: crate::billing::store::Item,
        _: Cond,
    ) -> Result<(), crate::billing::store::StoreError> {
        unreachable!()
    }
    async fn query(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Vec<crate::billing::store::Item>, crate::billing::store::StoreError> {
        unreachable!()
    }
    async fn query_gsi1(
        &self,
        _: &str,
    ) -> Result<Vec<crate::billing::store::Item>, crate::billing::store::StoreError> {
        unreachable!()
    }
    async fn scan_sk(
        &self,
        _: &str,
    ) -> Result<Vec<crate::billing::store::Item>, crate::billing::store::StoreError> {
        unreachable!()
    }
    async fn remove_map_key(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, crate::billing::store::StoreError> {
        unreachable!()
    }
    async fn delete(&self, _: &str, _: &str) -> Result<(), crate::billing::store::StoreError> {
        unreachable!()
    }
    async fn claim_map_key(
        &self,
        _: &crate::billing::store::MapKey<'_>,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, crate::billing::store::StoreError> {
        unreachable!()
    }
    async fn unclaim_map_key(
        &self,
        _: &crate::billing::store::MapKey<'_>,
        _: &str,
    ) -> Result<(), crate::billing::store::StoreError> {
        unreachable!()
    }
}

fn waiter(id: &str, since: &str, paused_at: &str, kind: PauseKind) -> Waiter {
    let p = match kind {
        PauseKind::NoModelKey => Pause::no_model_key(),
        _ => Pause::plan_limit(
            PLAN_RUNS,
            25,
            25,
            &crate::billing::usage::resets_at(at(paused_at))
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        ),
    };
    Waiter {
        run_id: id.into(),
        since: since.into(),
        pause: p,
    }
}

#[test]
fn upgrade_starts_every_waiting_run_oldest_first() {
    let w = vec![
        waiter(
            "b",
            "2026-12-20T00:00:00Z",
            "2026-12-20T00:00:00Z",
            PauseKind::PlanLimit,
        ),
        waiter(
            "a",
            "2026-11-02T00:00:00Z",
            "2026-11-02T00:00:00Z",
            PauseKind::PlanLimit,
        ),
    ];
    let wakes = plan_wakes(&w, None, 80, true, at("2026-12-21T00:00:00Z"));
    assert_eq!(wakes.start, vec!["a", "b"]);
    assert!(wakes.stale.is_empty());
}

#[test]
fn the_month_turn_starts_only_runs_that_waited_a_week_or_less() {
    let turn = at("2027-01-01T00:05:00Z");
    let w = vec![
        waiter(
            "old",
            "2026-12-10T00:00:00Z",
            "2026-12-10T00:00:00Z",
            PauseKind::PlanLimit,
        ),
        waiter(
            "new1",
            "2026-12-28T00:00:00Z",
            "2026-12-28T00:00:00Z",
            PauseKind::PlanLimit,
        ),
        waiter(
            "new2",
            "2026-12-30T00:00:00Z",
            "2026-12-30T00:00:00Z",
            PauseKind::PlanLimit,
        ),
        waiter(
            "new3",
            "2026-12-31T00:00:00Z",
            "2026-12-31T00:00:00Z",
            PauseKind::PlanLimit,
        ),
    ];
    let wakes = plan_wakes(&w, Some(25), 0, true, turn);
    assert_eq!(wakes.start, vec!["new1", "new2", "new3"]);
    assert_eq!(wakes.stale, vec!["old"]);
    // Only the room left starts.
    let wakes = plan_wakes(&w, Some(25), 23, true, turn);
    assert_eq!(wakes.start, vec!["new1", "new2"]);
    // Before the month turns, a limited team with no room starts nothing.
    let wakes = plan_wakes(&w, Some(25), 25, true, at("2026-12-31T23:59:59Z"));
    assert!(wakes.start.is_empty());
    assert!(wakes.stale.is_empty(), "not stale before the month turns");
}

#[test]
fn runs_waiting_for_a_key_start_once_it_is_saved() {
    let w = vec![waiter(
        "k",
        "2026-12-01T00:00:00Z",
        "2026-12-01T00:00:00Z",
        PauseKind::NoModelKey,
    )];
    assert!(plan_wakes(&w, Some(25), 0, false, now()).start.is_empty());
    assert_eq!(plan_wakes(&w, Some(25), 0, true, now()).start, vec!["k"]);
}

#[test]
fn skipped_reviews_wake_only_with_a_push_in_the_last_week_at_most_fifty() {
    let s = |pr: u64, pushed: &str| SkippedReview {
        repo_owner: "acme".into(),
        repo_name: "web".into(),
        pr,
        installation_id: 1,
        head_sha: "abc".into(),
        pushed_at: pushed.into(),
        label: String::new(),
        commented: false,
    };
    let now = at("2027-01-01T00:00:00Z");
    let mut all = vec![s(1, "2026-12-20T00:00:00Z"), s(2, "2026-12-29T00:00:00Z")];
    for pr in 10..80 {
        all.push(s(pr, "2026-12-30T00:00:00Z"));
    }
    let woken = reviews_to_wake(&all, now);
    assert_eq!(woken.len(), MAX_WOKEN);
    assert_eq!(woken[0].pr, 2, "oldest push first");
    assert!(woken.iter().all(|w| w.pr != 1), "no push in 7 days");
}

#[tokio::test]
async fn a_skip_is_kept_once_and_remembers_its_comment() {
    let m = Memory::new();
    let mut s = SkippedReview {
        repo_owner: "Acme".into(),
        repo_name: "Web".into(),
        pr: 9,
        installation_id: 1,
        head_sha: "a1".into(),
        pushed_at: "2026-12-11T00:00:00Z".into(),
        label: String::new(),
        commented: true,
    };
    remember_skip(&m, TEAM, "2026-12", &s).await.unwrap();
    s.head_sha = "b2".into();
    s.commented = false;
    remember_skip(&m, TEAM, "2026-12", &s).await.unwrap();
    let all = skipped_reviews(&m, TEAM, "2026-12").await;
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].head_sha, "b2");
    assert!(all[0].commented, "one comment per pull request per month");
    forget_skip(&m, TEAM, "2026-12", &all[0]).await;
    assert!(skipped_reviews(&m, TEAM, "2026-12").await.is_empty());
}

#[test]
fn refusal_messages_are_the_spec_copy() {
    let l = crate::billing::Limits {
        runs: Some(25),
        reviews: Some(100),
        repos: Some(2),
        build_minutes: Some(1000),
    };
    let r = "2027-01-01T00:00:00Z";
    assert_eq!(
        message(LimitKind::Runs, &l, r),
        "Free plan limit reached: 25 of 25 runs this month. New runs wait until January 1 at \
         00:00 UTC, or start now on Team."
    );
    assert_eq!(
        message(LimitKind::Reviews, &l, r),
        "Free plan limit reached: 100 of 100 reviews this month. Reviews resume on January 1 \
         at 00:00 UTC, or right away on Team."
    );
    assert_eq!(
        message(LimitKind::BuildMinutes, &l, r),
        "Build minutes for this month are used on the Free plan. Builds resume on January 1 at \
         00:00 UTC, or right away on Team."
    );
    assert_eq!(
        message(LimitKind::Repos, &l, r),
        "The Free plan has 2 active repositories. Turn one off, or move to Team for unlimited \
         repositories."
    );
}

#[test]
fn fair_use_is_past_the_flags_numbers() {
    let f = crate::billing::BillingFlags::default();
    assert!(!past_fair_use(999, 4999, &f));
    assert!(past_fair_use(1000, 0, &f));
    assert!(past_fair_use(0, 5000, &f));
}

/// Never answers (a DynamoDB call that hangs).
struct Hanging;

#[async_trait::async_trait]
impl crate::billing::PlanCounter for Hanging {
    async fn take(
        &self,
        _: &str,
        _: crate::billing::entitlements::CountKind,
        _: &str,
        _: Option<u64>,
    ) -> Result<crate::billing::entitlements::Taken, String> {
        std::future::pending().await
    }
}

/// Panics if the team's usage is read.
struct NoUsageReads;

#[async_trait::async_trait]
impl crate::billing::usage::UsageReader for NoUsageReads {
    async fn month_item(
        &self,
        _: &str,
        _: &str,
    ) -> Result<std::collections::HashMap<String, u64>, String> {
        panic!("usage read while billing isn't enforced")
    }
}

#[tokio::test(start_paused = true)]
async fn a_hanging_count_never_holds_a_run_up() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let u = MemoryPlanCounter::new();
    for enforced in [true, false] {
        let src = GateSources {
            enforced,
            table: &m,
            usage: &u,
            counter: Some(&Hanging),
        };
        let started = tokio::time::Instant::now();
        let r = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            run_gate_with(&src, TEAM, "run-1", now()),
        )
        .await
        .expect("the gate answers within its own bound");
        assert!(r.0.is_none(), "slow is go (enforced: {enforced})");
        assert!(started.elapsed() <= HOT_PATH + std::time::Duration::from_millis(10));
    }
}

#[tokio::test(start_paused = true)]
async fn hanging_reads_never_hold_a_run_up() {
    let c = MemoryPlanCounter::new();
    let src = GateSources {
        enforced: true,
        table: &HangingTable,
        usage: &c,
        counter: Some(&c),
    };
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        run_gate_with(&src, TEAM, "run-1", now()),
    )
    .await
    .expect("bounded");
    assert!(r.0.is_none());
}

#[tokio::test]
async fn not_enforced_counts_without_reading_the_team() {
    let m = Memory::new();
    m.panic_on_read();
    let c = MemoryPlanCounter::new();
    let src = GateSources {
        enforced: false,
        table: &m,
        usage: &NoUsageReads,
        counter: Some(&c),
    };
    for i in 0..30 {
        let (pause, ent) = run_gate_with(&src, TEAM, &format!("run-{i}"), now()).await;
        assert!(pause.is_none() && ent.is_none());
    }
    // Woken again: the same marker, counted once.
    run_gate_with(&src, TEAM, "run-0", now()).await;
    assert_eq!(c.count(TEAM, "2026-12", RUNS_FIELD), 30);
}

#[tokio::test]
async fn a_woken_run_is_counted_once_and_waits_when_there_is_no_room() {
    let m = table(TEAM, Some(State::Free), false, true).await;
    let c = MemoryPlanCounter::new();
    c.set(TEAM, "2026-12", RUNS_FIELD, 24);
    let src = GateSources {
        enforced: true,
        table: &m,
        usage: &c,
        counter: Some(&c),
    };
    assert!(run_gate_with(&src, TEAM, "woken-a", now())
        .await
        .0
        .is_none());
    assert!(
        run_gate_with(&src, TEAM, "woken-a", now())
            .await
            .0
            .is_none(),
        "counted before"
    );
    assert_eq!(c.count(TEAM, "2026-12", RUNS_FIELD), 25);
    let (p, _) = run_gate_with(&src, TEAM, "woken-b", now()).await;
    assert_eq!(
        p.map(|p| p.kind),
        Some(PauseKind::PlanLimit),
        "stays waiting"
    );
}

/// Every read hangs.
struct HangingTable;

#[async_trait::async_trait]
impl crate::billing::store::Table for HangingTable {
    async fn get(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<crate::billing::store::Item>, crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn put(
        &self,
        _: crate::billing::store::Item,
        _: Cond,
    ) -> Result<(), crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn query(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Vec<crate::billing::store::Item>, crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn query_gsi1(
        &self,
        _: &str,
    ) -> Result<Vec<crate::billing::store::Item>, crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn scan_sk(
        &self,
        _: &str,
    ) -> Result<Vec<crate::billing::store::Item>, crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn remove_map_key(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn delete(&self, _: &str, _: &str) -> Result<(), crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn claim_map_key(
        &self,
        _: &crate::billing::store::MapKey<'_>,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, crate::billing::store::StoreError> {
        std::future::pending().await
    }
    async fn unclaim_map_key(
        &self,
        _: &crate::billing::store::MapKey<'_>,
        _: &str,
    ) -> Result<(), crate::billing::store::StoreError> {
        std::future::pending().await
    }
}

#[test]
fn provider_waits_start_when_the_provider_answers_again() {
    let n = at("2026-12-12T10:00:00Z");
    let busy = Waiter {
        run_id: "busy".into(),
        since: "2026-12-12T09:50:00Z".into(),
        pause: Pause::provider_busy(at("2026-12-12T09:50:00Z")),
    };
    let refused = Waiter {
        run_id: "refused".into(),
        since: "2026-12-12T09:00:00Z".into(),
        pause: Pause::provider_refused("Your credit balance is too low."),
    };
    let heavy = Waiter {
        run_id: "heavy".into(),
        since: "2026-12-12T09:10:00Z".into(),
        pause: Pause::provider_refused("No access to this model.").for_model("claude-opus-4-8"),
    };
    let plan = waiter(
        "plan",
        "2026-12-01T00:00:00Z",
        "2026-12-01T00:00:00Z",
        PauseKind::PlanLimit,
    );
    let all = vec![busy.clone(), refused.clone(), heavy, plan];
    let none: Vec<String> = vec![];
    // Ten minutes in: the busy wait isn't due, the key still refused.
    assert!(provider_wakes(&all, &none, n).is_empty());
    // Its time has come.
    let later = n + Duration::minutes(6);
    assert_eq!(provider_wakes(&all, &none, later), vec!["busy"]);
    // The primary model answers again: its refused run starts too, oldest
    // first; the run refused on another model still waits on that model;
    // a plan wait is never the provider's to start.
    let primary = vec![String::new()];
    assert_eq!(
        provider_wakes(&all, &primary, later),
        vec!["refused", "busy"]
    );
    let both = vec![String::new(), "claude-opus-4-8".to_string()];
    assert_eq!(
        provider_wakes(&all, &both, later),
        vec!["refused", "heavy", "busy"]
    );
    // The plan's own wake leaves provider waits alone.
    let w = plan_wakes(&all, None, 0, true, later);
    assert_eq!(w.start, vec!["plan"]);
}
