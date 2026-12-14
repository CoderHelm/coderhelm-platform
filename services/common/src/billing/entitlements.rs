//! One answer to "what may this team do now" (spec 13): its plan, state,
//! limits and this month's usage.
//!
//! * A self-hosted install answers [`Plan::SelfHosted`], unlimited, without
//!   reading anything: billing code can never limit a self-hosted install.
//! * On hosted, limits apply only when `BILLING_FLAGS.enforced` is true
//!   (off until go-live); while off every team is unlimited, and usage is
//!   still counted by the gate (task 2).
//! * A read error fails open (unlimited) and logs
//!   `billing.entitlements.read_error`: our own fault never stops work.
//!
//! Answers are cached 30 seconds per instance; the reconciler's write drops
//! the team's entry here at once ([`invalidate`]).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::store::{self, Table};
use super::types::{BillingFlags, Plan, State};
use super::usage::{self, MonthUsage, UsageReader};

const CACHE_FOR: Duration = Duration::from_secs(30);
const FLAGS_FOR: Duration = Duration::from_secs(60);

/// The limits that apply; `None` is unlimited.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct Limits {
    pub runs: Option<u64>,
    pub reviews: Option<u64>,
    pub repos: Option<u64>,
    pub build_minutes: Option<u64>,
}

impl Limits {
    pub fn unlimited() -> Limits {
        Limits::default()
    }
    pub fn free(flags: &BillingFlags) -> Limits {
        Limits {
            runs: Some(flags.free_runs),
            reviews: Some(flags.free_reviews),
            repos: Some(flags.free_repos),
            build_minutes: Some(flags.free_build_minutes),
        }
    }
    pub fn is_unlimited(&self) -> bool {
        *self == Limits::unlimited()
    }
}

/// The limit a refusal is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LimitKind {
    Runs,
    Reviews,
    BuildMinutes,
    Repos,
}

impl LimitKind {
    /// The API error code (13.3).
    pub fn code(self) -> &'static str {
        match self {
            LimitKind::Runs => "plan_limit_runs",
            LimitKind::Reviews => "plan_limit_reviews",
            LimitKind::BuildMinutes => "plan_limit_build_minutes",
            LimitKind::Repos => "plan_limit_repos",
        }
    }
}

/// A gate's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    Go,
    /// Over the limit: the work waits until `resets_at` or an upgrade.
    Wait {
        kind: LimitKind,
        resets_at: String,
    },
}

impl Gate {
    pub fn is_go(&self) -> bool {
        matches!(self, Gate::Go)
    }
}

/// What a counter is counting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CountKind {
    Run,
    Review,
}

/// What a count did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Taken {
    /// Added (the marker was new and the limit allowed it).
    Counted,
    /// The marker was there: counted before, so it goes on without counting.
    AlreadyCounted,
    /// The limit's condition failed: nothing added.
    AtLimit,
}

/// The gate's counting transaction (13.2): marker, the team's `<month>`
/// field and each linked GitHub account's, in one DynamoDB transaction.
/// Task 2 implements it on `team_counts`; `limit: None` counts without a
/// condition (unlimited plans still count, for the fair-use alert).
#[async_trait::async_trait]
pub trait PlanCounter: Send + Sync {
    async fn take(
        &self,
        team: &str,
        kind: CountKind,
        marker: &str,
        limit: Option<u64>,
    ) -> Result<Taken, String>;
}

/// The run marker's sort key in `COUNTED#<team>`.
pub fn run_marker(month: &str, run_id: &str) -> String {
    format!("PLANRUN#{month}#{run_id}")
}

/// The review marker's sort key in `COUNTED#<team>`.
pub fn review_marker(month: &str, repo: &str, pr: u64) -> String {
    format!("REVIEWED#{month}#{}#{pr}", repo.to_ascii_lowercase())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct Entitlements {
    pub team: String,
    pub plan: Plan,
    /// `None` on a self-hosted install, and when the row couldn't be read.
    pub state: Option<State>,
    pub limits: Limits,
    pub usage: MonthUsage,
    pub internal: bool,
    pub self_hosted: bool,
    /// Whether limits are being enforced at all (`BILLING_FLAGS.enforced`).
    pub enforced: bool,
}

impl Entitlements {
    /// Unlimited: self-hosted, not enforced, or a read that failed.
    fn unlimited(team: &str, plan: Plan, state: Option<State>, now: DateTime<Utc>) -> Entitlements {
        Entitlements {
            team: team.to_string(),
            plan,
            state,
            limits: Limits::unlimited(),
            usage: usage::from_item(&HashMap::new(), now),
            internal: false,
            self_hosted: plan == Plan::SelfHosted,
            enforced: false,
        }
    }

    fn wait(&self, kind: LimitKind) -> Gate {
        Gate::Wait {
            kind,
            resets_at: self.usage.resets_at.clone(),
        }
    }

    /// May this run start? Counts it once (by its marker) through the
    /// installed counter; a run woken again isn't counted twice.
    pub async fn can_start_run(&self, run_id: &str) -> Gate {
        let counter = super::runtime().and_then(|rt| rt.counter());
        self.can_start_run_with(counter.as_deref(), run_id).await
    }

    pub async fn can_start_run_with(
        &self,
        counter: Option<&dyn PlanCounter>,
        run_id: &str,
    ) -> Gate {
        let marker = run_marker(&self.usage.month, run_id);
        self.take(
            counter,
            CountKind::Run,
            &marker,
            self.limits.runs,
            self.usage.runs,
            LimitKind::Runs,
        )
        .await
    }

    /// May a review start on this pull request? A pull request reviewed
    /// this month already goes on without counting.
    pub async fn can_review(&self, repo: &str, pr: u64) -> Gate {
        let counter = super::runtime().and_then(|rt| rt.counter());
        self.can_review_with(counter.as_deref(), repo, pr).await
    }

    pub async fn can_review_with(
        &self,
        counter: Option<&dyn PlanCounter>,
        repo: &str,
        pr: u64,
    ) -> Gate {
        let marker = review_marker(&self.usage.month, repo, pr);
        self.take(
            counter,
            CountKind::Review,
            &marker,
            self.limits.reviews,
            self.usage.reviews,
            LimitKind::Reviews,
        )
        .await
    }

    async fn take(
        &self,
        counter: Option<&dyn PlanCounter>,
        kind: CountKind,
        marker: &str,
        limit: Option<u64>,
        used: u64,
        limit_kind: LimitKind,
    ) -> Gate {
        if self.self_hosted {
            return Gate::Go;
        }
        match counter {
            Some(c) => match c.take(&self.team, kind, marker, limit).await {
                Ok(Taken::AtLimit) if limit.is_some() => self.wait(limit_kind),
                Ok(_) => Gate::Go,
                Err(e) => {
                    tracing::warn!(metric = "billing.entitlements.read_error", error = %e, "plan count failed; work goes on");
                    Gate::Go
                }
            },
            // No counter installed yet: decide from the meter alone.
            None => match limit {
                Some(l) if used >= l => self.wait(limit_kind),
                _ => Gate::Go,
            },
        }
    }

    /// May a sandbox build start? (Build seconds are added when it ends.)
    pub fn can_build(&self) -> Gate {
        match self.limits.build_minutes {
            Some(l) if !self.self_hosted && self.usage.build_minutes >= l => {
                self.wait(LimitKind::BuildMinutes)
            }
            _ => Gate::Go,
        }
    }

    /// May one more repository be turned on, with `active_repos` on now?
    pub fn can_activate_repo(&self, active_repos: u64) -> Gate {
        match self.limits.repos {
            Some(l) if !self.self_hosted && active_repos >= l => self.wait(LimitKind::Repos),
            _ => Gate::Go,
        }
    }
}

/// What [`entitlements_with`] reads.
pub struct Sources<'a> {
    pub table: &'a dyn Table,
    pub usage: &'a dyn UsageReader,
    pub self_hosted: bool,
}

/// The answer from explicit sources, uncached.
pub async fn entitlements_with(src: &Sources<'_>, team: &str, now: DateTime<Utc>) -> Entitlements {
    if src.self_hosted {
        return Entitlements::unlimited(team, Plan::SelfHosted, None, now);
    }
    let flags = match store::get_flags(src.table).await {
        Ok(f) => f,
        Err(e) => return read_error(team, now, &e.to_string()),
    };
    let row = match store::get_row(src.table, team).await {
        Ok(r) => r,
        Err(e) => return read_error(team, now, &e.to_string()),
    };
    let (state, plan, internal) = match row.as_ref() {
        Some(r) => (r.state, r.state.plan(), r.internal),
        None => (State::Free, Plan::Free, false),
    };
    let free_limits = flags.enforced && plan == Plan::Free && !internal;
    // Held to Free limits: the larger of the team's and its GitHub
    // accounts' counts (7.3). Otherwise the team's own (nothing more is
    // read while billing isn't enforced).
    let read = if free_limits {
        usage::month_usage_free_with(src.usage, src.table, team, now).await
    } else {
        usage::month_usage_with(src.usage, team, now).await
    };
    let usage = match read {
        Ok(u) => u,
        Err(e) => return read_error(team, now, &e),
    };
    let limits = if free_limits {
        Limits::free(&flags)
    } else {
        Limits::unlimited()
    };
    Entitlements {
        team: team.to_string(),
        plan,
        state: Some(state),
        limits,
        usage,
        internal,
        self_hosted: false,
        enforced: flags.enforced,
    }
}

fn read_error(team: &str, now: DateTime<Utc>, e: &str) -> Entitlements {
    tracing::warn!(metric = "billing.entitlements.read_error", team_id = %team, error = %e, "billing read failed; unlimited");
    Entitlements::unlimited(team, Plan::Free, None, now)
}

type Cache = Mutex<HashMap<String, (Instant, Entitlements)>>;

fn cache() -> &'static Cache {
    static C: std::sync::OnceLock<Cache> = std::sync::OnceLock::new();
    C.get_or_init(Default::default)
}

/// Drops a team's cached answer (the reconciler, after its write).
pub fn invalidate(team: &str) {
    cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(team);
}

/// The team's entitlements now (cached 30 seconds).
pub async fn entitlements(team: &str) -> Entitlements {
    let now = Utc::now();
    if super::self_hosted() {
        return Entitlements::unlimited(team, Plan::SelfHosted, None, now);
    }
    let Some(rt) = super::runtime() else {
        return Entitlements::unlimited(team, Plan::Free, None, now);
    };
    if let Some((at, e)) = cache().lock().unwrap_or_else(|e| e.into_inner()).get(team) {
        if at.elapsed() < CACHE_FOR && e.usage.month == usage::month_of(now) {
            return e.clone();
        }
    }
    let e = entitlements_with(
        &Sources {
            table: rt.table.as_ref(),
            usage: rt.usage.as_ref(),
            self_hosted: false,
        },
        team,
        now,
    )
    .await;
    if e.state.is_some() {
        cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(team.to_string(), (Instant::now(), e.clone()));
    }
    e
}

/// The flags with a 60 second cache (for callers that need only them).
pub async fn flags(table: &Arc<dyn Table>) -> BillingFlags {
    static F: Mutex<Option<(Instant, BillingFlags)>> = Mutex::new(None);
    if let Some((at, f)) = F.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
        if at.elapsed() < FLAGS_FOR {
            return f.clone();
        }
    }
    let f = store::get_flags(table.as_ref()).await.unwrap_or_default();
    *F.lock().unwrap_or_else(|e| e.into_inner()) = Some((Instant::now(), f.clone()));
    f
}

#[cfg(test)]
#[path = "tests/entitlements_tests.rs"]
mod tests;
