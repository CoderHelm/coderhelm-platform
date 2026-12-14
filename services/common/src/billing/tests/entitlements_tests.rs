//! Entitlements for every plan and state, internal and self-hosted, the
//! Free limits at their boundaries, and failing open.

use super::*;
use crate::billing::store::{row_to_item, Memory, StoreError};
use crate::billing::types::{BillingRow, FLAGS_PK, FLAGS_SK};
use crate::billing::usage::{MemoryUsage, BUILD_SECONDS_FIELD, REVIEWS_FIELD, RUNS_FIELD};
use serde_json::json;
use std::sync::Mutex as StdMutex;

const TEAM: &str = "TEAM#acme";

fn now() -> DateTime<Utc> {
    crate::billing::derive::parse_time("2026-12-11T12:00:00Z").unwrap()
}

async fn table(state: Option<State>, internal: bool, enforced: bool) -> Memory {
    let m = Memory::new();
    if let Some(s) = state {
        let mut r = BillingRow::free(TEAM);
        r.state = s;
        r.plan = s.plan();
        r.internal = internal;
        m.put(row_to_item(&r), crate::billing::store::Cond::Any)
            .await
            .unwrap();
    }
    m.put(
        json!({"pk": FLAGS_PK, "sk": FLAGS_SK, "enforced": enforced})
            .as_object()
            .cloned()
            .unwrap(),
        crate::billing::store::Cond::Any,
    )
    .await
    .unwrap();
    m
}

async fn ent(m: &Memory, u: &MemoryUsage) -> Entitlements {
    entitlements_with(
        &Sources {
            table: m,
            usage: u,
            self_hosted: false,
        },
        TEAM,
        now(),
    )
    .await
}

#[tokio::test]
async fn every_state_gives_its_plan_and_limits_when_enforced() {
    let u = MemoryUsage::default();
    for s in State::ALL {
        let m = table(Some(s), s == State::Internal, true).await;
        let e = ent(&m, &u).await;
        assert_eq!(e.state, Some(s));
        assert_eq!(e.plan, s.plan(), "{s:?}");
        assert!(e.enforced);
        let free = matches!(
            s,
            State::Free | State::CheckoutPending | State::Restricted | State::Disputed
        );
        assert_eq!(e.limits.is_unlimited(), !free, "{s:?}");
        if free {
            assert_eq!(
                e.limits,
                Limits {
                    runs: Some(25),
                    reviews: Some(100),
                    repos: Some(2),
                    build_minutes: Some(1000)
                }
            );
        }
    }
}

#[tokio::test]
async fn a_team_without_a_row_is_free() {
    let m = table(None, false, true).await;
    let e = ent(&m, &MemoryUsage::default()).await;
    assert_eq!((e.plan, e.state), (Plan::Free, Some(State::Free)));
    assert_eq!(e.limits.runs, Some(25));
}

/// A GitHub account's counts this month, under the billing table's
/// account item.
async fn account_used(m: &Memory, account: u64, runs: u64, build_secs: u64) {
    use crate::billing::counter::{account_pk, account_usage_sk, link_account};
    link_account(m, TEAM, account).await.unwrap();
    m.put(
        json!({"pk": account_pk(account), "sk": account_usage_sk("2026-12"),
               RUNS_FIELD: runs, BUILD_SECONDS_FIELD: build_secs})
        .as_object()
        .cloned()
        .unwrap(),
        crate::billing::store::Cond::Any,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_free_team_meets_its_github_accounts_counts() {
    // A fresh team whose GitHub account used the month under another team.
    let m = table(None, false, true).await;
    account_used(&m, 41, 25, 1_000 * 60).await;
    let u = MemoryUsage::default();
    u.set(TEAM, "2026-12", RUNS_FIELD, 1);
    let e = ent(&m, &u).await;
    assert_eq!((e.usage.runs, e.usage.build_minutes), (25, 1_000));
    assert!(!e.can_start_run_with(None, "run-2").await.is_go());
    assert!(!e.can_build().is_go());
    // Not enforced: the team's own counts, nothing more is read.
    let off = table(None, false, false).await;
    account_used(&off, 41, 25, 0).await;
    assert_eq!(ent(&off, &u).await.usage.runs, 1);
    // Team: unlimited, its own counts.
    let team = table(Some(State::Active), false, true).await;
    account_used(&team, 41, 25, 0).await;
    let e = ent(&team, &u).await;
    assert_eq!(e.usage.runs, 1);
    assert!(e.can_build().is_go());
}

#[tokio::test]
async fn internal_is_unlimited_and_labelled() {
    let m = table(Some(State::Internal), true, true).await;
    let e = ent(&m, &MemoryUsage::default()).await;
    assert!(e.internal);
    assert_eq!(e.plan, Plan::Team);
    assert!(e.limits.is_unlimited());
}

#[tokio::test]
async fn not_enforced_is_unlimited_for_everyone() {
    for s in State::ALL {
        let m = table(Some(s), s == State::Internal, false).await;
        let e = ent(&m, &MemoryUsage::default()).await;
        assert!(!e.enforced);
        assert!(e.limits.is_unlimited(), "{s:?}");
        assert!(e.can_start_run_with(None, "run-1").await.is_go());
    }
    // The default flags (no row at all) are not enforced.
    let m = Memory::new();
    let e = ent(&m, &MemoryUsage::default()).await;
    assert!(!e.enforced && e.limits.is_unlimited());
}

#[tokio::test]
async fn self_hosted_is_unlimited_and_never_reads() {
    let m = Memory::new();
    m.panic_on_read();
    let e = entitlements_with(
        &Sources {
            table: &m,
            usage: &MemoryUsage::default(),
            self_hosted: true,
        },
        TEAM,
        now(),
    )
    .await;
    assert_eq!(e.plan, Plan::SelfHosted);
    assert!(e.self_hosted && e.limits.is_unlimited() && e.state.is_none());
    // A counter that panics proves nothing is counted either.
    struct Panics;
    #[async_trait::async_trait]
    impl PlanCounter for Panics {
        async fn take(
            &self,
            _: &str,
            _: CountKind,
            _: &str,
            _: Option<u64>,
        ) -> Result<Taken, String> {
            panic!("self-hosted counted a run")
        }
    }
    for _ in 0..1000 {
        assert!(e.can_start_run_with(Some(&Panics), "r").await.is_go());
    }
    assert!(e
        .can_review_with(Some(&Panics), "acme/api", 7)
        .await
        .is_go());
    assert!(e.can_build().is_go());
    assert!(e.can_activate_repo(10).is_go());
    assert_eq!(m.reads(), 0);
}

struct FailingTable;
#[async_trait::async_trait]
impl crate::billing::store::Table for FailingTable {
    async fn get(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<crate::billing::store::Item>, StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn put(
        &self,
        _: crate::billing::store::Item,
        _: crate::billing::store::Cond,
    ) -> Result<(), StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn query(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Vec<crate::billing::store::Item>, StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn query_gsi1(&self, _: &str) -> Result<Vec<crate::billing::store::Item>, StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn scan_sk(&self, _: &str) -> Result<Vec<crate::billing::store::Item>, StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn remove_map_key(&self, _: &str, _: &str, _: &str, _: &str) -> Result<bool, StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn delete(&self, _: &str, _: &str) -> Result<(), StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn claim_map_key(
        &self,
        _: &crate::billing::store::MapKey<'_>,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
    async fn unclaim_map_key(
        &self,
        _: &crate::billing::store::MapKey<'_>,
        _: &str,
    ) -> Result<(), StoreError> {
        Err(StoreError::Other("throttled".into()))
    }
}

#[tokio::test]
async fn a_read_error_fails_open() {
    let e = entitlements_with(
        &Sources {
            table: &FailingTable,
            usage: &MemoryUsage::default(),
            self_hosted: false,
        },
        TEAM,
        now(),
    )
    .await;
    assert!(e.limits.is_unlimited());
    assert_eq!(e.state, None);
    assert!(e.can_start_run_with(None, "r").await.is_go());
}

/// A counter like the gate's transaction: marker once, conditional add.
#[derive(Default)]
struct Counter {
    markers: StdMutex<std::collections::HashSet<String>>,
    runs: StdMutex<u64>,
    reviews: StdMutex<u64>,
}

#[async_trait::async_trait]
impl PlanCounter for Counter {
    async fn take(
        &self,
        _team: &str,
        kind: CountKind,
        marker: &str,
        limit: Option<u64>,
    ) -> Result<Taken, String> {
        if self.markers.lock().unwrap().contains(marker) {
            return Ok(Taken::AlreadyCounted);
        }
        let n = match kind {
            CountKind::Run => &self.runs,
            CountKind::Review => &self.reviews,
        };
        let mut n = n.lock().unwrap();
        if limit.is_some_and(|l| *n >= l) {
            return Ok(Taken::AtLimit);
        }
        *n += 1;
        self.markers.lock().unwrap().insert(marker.to_string());
        Ok(Taken::Counted)
    }
}

#[tokio::test]
async fn free_runs_at_limit_minus_one_limit_and_plus_one() {
    let m = table(Some(State::Free), false, true).await;
    let e = ent(&m, &MemoryUsage::default()).await;
    let c = Counter::default();
    *c.runs.lock().unwrap() = 23;
    assert!(
        e.can_start_run_with(Some(&c), "run-24").await.is_go(),
        "the 24th"
    );
    assert!(
        e.can_start_run_with(Some(&c), "run-25").await.is_go(),
        "the 25th"
    );
    let w = e.can_start_run_with(Some(&c), "run-26").await;
    assert_eq!(
        w,
        Gate::Wait {
            kind: LimitKind::Runs,
            resets_at: "2027-01-01T00:00:00Z".into()
        },
        "the 26th waits"
    );
    // A run counted before starts again without counting (woken 3 times).
    for _ in 0..3 {
        assert!(e.can_start_run_with(Some(&c), "run-25").await.is_go());
    }
    assert_eq!(*c.runs.lock().unwrap(), 25);
}

#[tokio::test]
async fn reviews_count_once_per_pull_request_per_month() {
    let m = table(Some(State::Free), false, true).await;
    let e = ent(&m, &MemoryUsage::default()).await;
    let c = Counter::default();
    *c.reviews.lock().unwrap() = 99;
    assert!(e.can_review_with(Some(&c), "Acme/API", 7).await.is_go());
    assert!(
        e.can_review_with(Some(&c), "acme/api", 7).await.is_go(),
        "a re-review"
    );
    assert!(
        !e.can_review_with(Some(&c), "acme/api", 8).await.is_go(),
        "the 101st"
    );
    // Next month the same pull request is a new review.
    assert_ne!(
        review_marker("2026-12", "acme/api", 7),
        review_marker("2027-01", "acme/api", 7)
    );
}

#[tokio::test]
async fn upgrade_mid_month_unlocks_at_once_and_downgrade_carries_the_count() {
    let u = MemoryUsage::default();
    u.set(TEAM, "2026-12", RUNS_FIELD, 80);
    let m = table(Some(State::Active), false, true).await;
    let e = ent(&m, &u).await;
    assert!(
        e.can_start_run_with(None, "r").await.is_go(),
        "Team is unlimited at 80 runs"
    );
    let m = table(Some(State::Free), false, true).await;
    let e = ent(&m, &u).await;
    assert_eq!(e.usage.runs, 80);
    assert!(
        !e.can_start_run_with(None, "r").await.is_go(),
        "the month's runs count on Free"
    );
}

#[tokio::test]
async fn build_minutes_and_repositories_at_the_boundary() {
    let u = MemoryUsage::default();
    u.set(TEAM, "2026-12", BUILD_SECONDS_FIELD, 999 * 60);
    u.set(TEAM, "2026-12", REVIEWS_FIELD, 3);
    let m = table(Some(State::Free), false, true).await;
    let e = ent(&m, &u).await;
    assert!(e.can_build().is_go());
    u.set(TEAM, "2026-12", BUILD_SECONDS_FIELD, 999 * 60 + 1);
    let e = ent(&m, &u).await;
    assert_eq!(
        e.can_build(),
        Gate::Wait {
            kind: LimitKind::BuildMinutes,
            resets_at: "2027-01-01T00:00:00Z".into()
        }
    );
    assert!(e.can_activate_repo(1).is_go());
    assert!(!e.can_activate_repo(2).is_go(), "a third repository");
    assert_eq!(LimitKind::Repos.code(), "plan_limit_repos");
}

#[tokio::test]
async fn the_month_rolls_over_at_midnight_utc() {
    let u = MemoryUsage::default();
    u.set(TEAM, "2026-12", RUNS_FIELD, 25);
    let m = table(Some(State::Free), false, true).await;
    let at = |s: &str| crate::billing::derive::parse_time(s).unwrap();
    let src = Sources {
        table: &m,
        usage: &u,
        self_hosted: false,
    };
    let e = entitlements_with(&src, TEAM, at("2026-12-31T23:59:59Z")).await;
    assert!(!e.can_start_run_with(None, "r").await.is_go());
    let e = entitlements_with(&src, TEAM, at("2027-01-01T00:00:00Z")).await;
    assert_eq!(e.usage.month, "2027-01");
    assert!(e.can_start_run_with(None, "r").await.is_go());
}

#[tokio::test]
async fn a_counter_error_fails_open() {
    struct Broken;
    #[async_trait::async_trait]
    impl PlanCounter for Broken {
        async fn take(
            &self,
            _: &str,
            _: CountKind,
            _: &str,
            _: Option<u64>,
        ) -> Result<Taken, String> {
            Err("throttled".into())
        }
    }
    let m = table(Some(State::Free), false, true).await;
    let e = ent(&m, &MemoryUsage::default()).await;
    assert!(e.can_start_run_with(Some(&Broken), "r").await.is_go());
}
