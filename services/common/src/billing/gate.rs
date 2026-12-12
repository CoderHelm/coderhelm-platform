//! The Free plan at the points where work starts (spec 13.1), in the words
//! the callers need: a run's pause, a review's skip, a build's wait, a
//! repository's refusal, an installation's refusal.
//!
//! Every answer here is "go" on a self-hosted install (nothing is read), and
//! on hosted while `BILLING_FLAGS.enforced` is false: [`super::entitlements`]
//! then gives every team unlimited limits, so no caller pauses, skips or
//! refuses anything it didn't before. Runs and reviews are still counted
//! (the gate's markers), which nobody sees until go-live. A read or count
//! that fails lets the work go on.

use chrono::{DateTime, Duration, Utc};

use super::entitlements::{entitlements, Entitlements, Gate, LimitKind};
use crate::token_room::{Pause, PauseKind, PLAN_BUILD_MINUTES, PLAN_RUNS};

/// Runs that waited longer than this over a month turn don't start by
/// themselves (spec 7.5): weeks-old tickets must not eat the new month.
pub const WAITED_DAYS: i64 = 7;

/// Most waiting runs, or skipped reviews, one wake starts.
pub const MAX_WOKEN: usize = 50;

/// Whether any of this applies: the hosted deployment with billing set up.
pub fn hosted() -> bool {
    !super::self_hosted() && super::runtime().is_some()
}

/// The team's entitlements when limits are being enforced on it (hosted,
/// enforced, Free and not internal); `None` otherwise, and then the caller
/// does exactly what it did before billing.
pub async fn enforcing(team: &str) -> Option<Entitlements> {
    if !hosted() {
        return None;
    }
    let e = entitlements(team).await;
    (e.enforced && !e.limits.is_unlimited()).then_some(e)
}

/// Whether billing is enforced on this deployment at all (hosted and
/// `BILLING_FLAGS.enforced`), whatever the team's plan.
pub async fn enforced_here() -> bool {
    match super::runtime() {
        Some(rt) if !super::self_hosted() => super::entitlements::flags(&rt.table).await.enforced,
        _ => false,
    }
}

/// A new run's gate: counts it once (by its marker) and answers the pause
/// when the Free plan's runs are used up. `None`: it starts.
pub async fn run_gate(team: &str, run_id: &str) -> Option<Pause> {
    if !hosted() {
        return None;
    }
    let e = entitlements(team).await;
    let gate = e.can_start_run(run_id).await;
    if !e.limits.is_unlimited() {
        warn_near_limit(&e, LimitKind::Runs, &gate).await;
    } else if e.enforced {
        fair_use(&e).await;
    }
    let pause = run_pause(&e, gate);
    if let Some(p) = &pause {
        due_at_turn(team, &p.resumes_at).await;
    }
    pause
}

/// The pause for a run gate's answer.
pub fn run_pause(e: &Entitlements, gate: Gate) -> Option<Pause> {
    match gate {
        Gate::Go => None,
        Gate::Wait { resets_at, .. } => Some(Pause::plan_limit(
            PLAN_RUNS,
            e.usage.runs,
            e.limits.runs.unwrap_or(0),
            &resets_at,
        )),
    }
}

/// A sandbox build's gate. `None`: it starts.
pub async fn build_gate(team: &str) -> Option<Pause> {
    let e = enforcing(team).await?;
    let pause = build_pause(&e);
    if let Some(p) = &pause {
        let gate = Gate::Wait {
            kind: LimitKind::BuildMinutes,
            resets_at: p.resumes_at.clone(),
        };
        warn_near_limit(&e, LimitKind::BuildMinutes, &gate).await;
        due_at_turn(team, &p.resumes_at).await;
    }
    pause
}

pub fn build_pause(e: &Entitlements) -> Option<Pause> {
    match e.can_build() {
        Gate::Go => None,
        Gate::Wait { resets_at, .. } => Some(Pause::plan_limit(
            PLAN_BUILD_MINUTES,
            e.usage.build_minutes,
            e.limits.build_minutes.unwrap_or(0),
            &resets_at,
        )),
    }
}

/// A review's gate: a pull request reviewed this month goes on without
/// counting; a new one counts, or waits when the Free plan's reviews are
/// used up.
pub async fn review_gate(team: &str, repo: &str, pr: u64) -> Gate {
    if !hosted() {
        return Gate::Go;
    }
    let e = entitlements(team).await;
    let gate = e.can_review(repo, pr).await;
    if !e.limits.is_unlimited() {
        warn_near_limit(&e, LimitKind::Reviews, &gate).await;
        if let Gate::Wait { resets_at, .. } = &gate {
            due_at_turn(team, resets_at).await;
        }
    }
    gate
}

/// Whether one more repository may be turned on with `active` on now.
pub async fn repo_gate(team: &str, active: u64) -> Gate {
    match enforcing(team).await {
        Some(e) => e.can_activate_repo(active),
        None => Gate::Go,
    }
}

/// The 13.3 message of a refusal, with `{reset}` as "January 1 at 00:00
/// UTC" (an API answer has no viewer's time zone).
pub fn message(kind: LimitKind, limits: &super::Limits, resets_at: &str) -> String {
    let reset = reset_words(resets_at);
    match kind {
        LimitKind::Runs => format!(
            "Free plan limit reached: {n} of {n} runs this month. New runs wait until {reset}, \
             or start now on Team.",
            n = limits.runs.unwrap_or(0)
        ),
        LimitKind::Reviews => format!(
            "Free plan limit reached: {n} of {n} reviews this month. Reviews resume on {reset}, \
             or right away on Team.",
            n = limits.reviews.unwrap_or(0)
        ),
        LimitKind::BuildMinutes => format!(
            "Build minutes for this month are used on the Free plan. Builds resume on {reset}, \
             or right away on Team."
        ),
        LimitKind::Repos => format!(
            "The Free plan has {} active repositories. Turn one off, or move to Team for \
             unlimited repositories.",
            limits.repos.unwrap_or(0)
        ),
    }
}

/// "January 1 at 00:00 UTC".
pub fn reset_words(resets_at: &str) -> String {
    DateTime::parse_from_rfc3339(resets_at)
        .map(|t| {
            t.with_timezone(&Utc)
                .format("%B %-d at %H:%M UTC")
                .to_string()
        })
        .unwrap_or_else(|_| "the first of next month".to_string())
}

/// What a neutral "CoderHelm review" check says on a commit the Free plan
/// skipped (spec 7.5); also the comment's text where checks can't be
/// written.
pub fn review_skip_text(e: &Entitlements, month_name: &str, billing_url: &str) -> (String, String) {
    let title = "Review skipped: Free plan limit".to_string();
    let summary = format!(
        "This team has used its {} pull request reviews for {month_name} on CoderHelm's Free \
         plan. Reviews resume on {}, or right away on the Team plan: {billing_url}",
        e.limits.reviews.unwrap_or(0),
        reset_words(&e.usage.resets_at)
    );
    (title, summary)
}

/// A run waiting on the Free plan, as the wake reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiter {
    pub run_id: String,
    /// When it started waiting (RFC 3339).
    pub since: String,
    pub pause: Pause,
}

/// Which waiting runs a wake starts now, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Wakes {
    pub start: Vec<String>,
    /// Waited past a month turn for more than [`WAITED_DAYS`]: they stay
    /// waiting for a person's Start now or Cancel.
    pub stale: Vec<String>,
}

/// Plans a wake of the team's runs waiting on the Free plan.
///
/// * Runs limits unlimited (moved to Team, internal, or not enforced):
///   every waiting run starts.
/// * Still limited: what is left of the month's runs is given, oldest
///   first, to runs that waited [`WAITED_DAYS`] or less; a run that waited
///   longer, past a month turn, stays waiting (`stale`).
/// * Runs waiting for a model key start once `has_key`.
pub fn plan_wakes(
    waiters: &[Waiter],
    runs_limit: Option<u64>,
    runs_used: u64,
    has_key: bool,
    now: DateTime<Utc>,
) -> Wakes {
    let mut sorted: Vec<&Waiter> = waiters.iter().collect();
    sorted.sort_by(|a, b| a.since.cmp(&b.since));
    let mut out = Wakes::default();
    let mut room = match runs_limit {
        None => usize::MAX,
        Some(l) => l.saturating_sub(runs_used) as usize,
    };
    let cutoff = now - Duration::days(WAITED_DAYS);
    for w in sorted {
        if out.start.len() >= MAX_WOKEN {
            break;
        }
        match w.pause.kind {
            PauseKind::NoModelKey => {
                if has_key {
                    out.start.push(w.run_id.clone());
                }
            }
            PauseKind::PlanLimit => {
                let waited_long = DateTime::parse_from_rfc3339(&w.since)
                    .map(|t| t.with_timezone(&Utc) < cutoff)
                    .unwrap_or(false);
                if runs_limit.is_some() && waited_long && w.pause.month_turned(now) {
                    out.stale.push(w.run_id.clone());
                    continue;
                }
                if room == 0 {
                    continue;
                }
                // A build's wait is on build minutes, which a new month or
                // Team clears: it holds none of the run room.
                if w.pause.limit != PLAN_BUILD_MINUTES {
                    room = room.saturating_sub(1);
                }
                out.start.push(w.run_id.clone());
            }
            _ => {}
        }
    }
    out
}

/// A skipped review, as kept in the billing table (`<team>` /
/// `REVIEWSKIP#<month>#<repo>#<pr>`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SkippedReview {
    pub repo_owner: String,
    pub repo_name: String,
    pub pr: u64,
    pub installation_id: u64,
    pub head_sha: String,
    /// When the last skipped push came (RFC 3339).
    pub pushed_at: String,
    #[serde(default)]
    pub label: String,
    /// The comment fallback was posted for this pull request this month.
    #[serde(default)]
    pub commented: bool,
}

/// The sort key of a skipped review.
pub fn skip_sk(month: &str, owner: &str, repo: &str, pr: u64) -> String {
    format!(
        "REVIEWSKIP#{month}#{}/{}#{pr}",
        owner.to_ascii_lowercase(),
        repo.to_ascii_lowercase()
    )
}

/// Skipped reviews older than this many days without a push aren't
/// reviewed on a wake (spec 7.5).
pub const SKIP_PUSH_DAYS: i64 = 7;

/// Which skipped reviews a wake re-reviews: a push in the last 7 days,
/// oldest first, at most [`MAX_WOKEN`]. Whether each is still open is the
/// caller's to check.
pub fn reviews_to_wake(skips: &[SkippedReview], now: DateTime<Utc>) -> Vec<SkippedReview> {
    let cutoff = now - Duration::days(SKIP_PUSH_DAYS);
    let mut fresh: Vec<SkippedReview> = skips
        .iter()
        .filter(|s| {
            DateTime::parse_from_rfc3339(&s.pushed_at)
                .map(|t| t.with_timezone(&Utc) >= cutoff)
                .unwrap_or(false)
        })
        .cloned()
        .collect();
    fresh.sort_by(|a, b| a.pushed_at.cmp(&b.pushed_at));
    fresh.truncate(MAX_WOKEN);
    fresh
}

/// Keeps a skipped review (the push time and head move forward; whether
/// the comment was posted stays).
pub async fn remember_skip(
    table: &dyn super::store::Table,
    team: &str,
    month: &str,
    skip: &SkippedReview,
) -> Result<(), String> {
    let sk = skip_sk(month, &skip.repo_owner, &skip.repo_name, skip.pr);
    let commented = table
        .get(team, &sk)
        .await
        .ok()
        .flatten()
        .and_then(|i| i.get("commented").and_then(serde_json::Value::as_bool))
        .unwrap_or(false);
    let mut v = serde_json::to_value(SkippedReview {
        commented: commented || skip.commented,
        ..skip.clone()
    })
    .map_err(|e| e.to_string())?;
    if let serde_json::Value::Object(m) = &mut v {
        m.insert("pk".into(), team.into());
        m.insert("sk".into(), sk.into());
        // 62 days: the month and the next one's wake.
        let ttl = (Utc::now() + Duration::days(62)).timestamp();
        m.insert("ttl".into(), ttl.into());
        table
            .put(m.clone(), super::store::Cond::Any)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// The team's skipped reviews of `month`.
pub async fn skipped_reviews(
    table: &dyn super::store::Table,
    team: &str,
    month: &str,
) -> Vec<SkippedReview> {
    table
        .query(team, &format!("REVIEWSKIP#{month}#"))
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|i| serde_json::from_value(serde_json::Value::Object(i)).ok())
        .collect()
}

/// Drops a skipped review once it was sent for review.
pub async fn forget_skip(
    table: &dyn super::store::Table,
    team: &str,
    month: &str,
    s: &SkippedReview,
) {
    let _ = table
        .delete(team, &skip_sk(month, &s.repo_owner, &s.repo_name, s.pr))
        .await;
}

/// Whether linking the GitHub `account` to `team` is refused by "one Free
/// team per GitHub account" (spec 7.7): enforced, `team` is on Free (not
/// internal), and another Free, non-internal team already uses the account.
pub async fn free_installation_taken(team: &str, account: u64) -> bool {
    if account == 0 || enforcing(team).await.is_none() {
        return false;
    }
    let Some(rt) = super::runtime() else {
        return false;
    };
    let others = match super::counter::teams_of_account(rt.table.as_ref(), account).await {
        Ok(t) => t,
        Err(_) => return false,
    };
    for other in others.iter().filter(|t| t.as_str() != team) {
        let free = match super::store::get_row(rt.table.as_ref(), other).await {
            Ok(Some(r)) => r.state.plan() == super::Plan::Free && !r.internal,
            Ok(None) => true,
            Err(_) => false,
        };
        if free {
            return true;
        }
    }
    false
}

/// The 13.3 answer to that refusal.
pub const FREE_INSTALLATION_TAKEN: &str = "This GitHub organization already uses CoderHelm's \
    Free plan in another team. Ask that team's admin to invite you, or upgrade this team to Team.";

/// Records that `team` uses the GitHub `account` (hosted only; once per
/// instance). Never fails the caller.
pub async fn note_account(team: &str, account: u64) {
    if account == 0 || !hosted() || super::counter::seen_link(team, account) {
        return;
    }
    if let Some(rt) = super::runtime() {
        if let Err(e) = super::counter::link_account(rt.table.as_ref(), team, account).await {
            tracing::warn!(team_id = %team, error = %e, "GitHub account link not recorded");
        }
    }
}

/// Sends one billing email once (its `NOTICE#` marker), through the
/// installed effects (task 5 renders it). Never fails the caller.
pub async fn notify_once(team: &str, template: super::Template, key: &str) {
    let Some(rt) = super::runtime() else {
        return;
    };
    let now = Utc::now();
    let t = template.as_str();
    match super::notices::claim(rt.table.as_ref(), team, t, key, now).await {
        Ok(true) => {}
        _ => return,
    }
    match rt.effects().send(template, team, key).await {
        Ok(()) => {
            let _ = super::notices::mark_sent(rt.table.as_ref(), team, t, key, now).await;
        }
        Err(e) => {
            tracing::warn!(team_id = %team, template = t, error = %e, "billing email not sent");
            let _ = super::notices::release(rt.table.as_ref(), team, t, key).await;
        }
    }
}

/// The Free plan's warnings after a gate answered (spec 7.4): at 80% of a
/// limit `free_limit_near`, at the limit `free_limit_reached`, once per
/// kind per month. Only while enforced (a limit is set).
pub async fn warn_near_limit(e: &Entitlements, kind: LimitKind, gate: &Gate) {
    let (limit, used) = match kind {
        LimitKind::Runs => (e.limits.runs, e.usage.runs),
        LimitKind::Reviews => (e.limits.reviews, e.usage.reviews),
        LimitKind::BuildMinutes => (e.limits.build_minutes, e.usage.build_minutes),
        LimitKind::Repos => return,
    };
    let Some(limit) = limit.filter(|l| *l > 0) else {
        return;
    };
    let name = match kind {
        LimitKind::Runs => "runs",
        LimitKind::Reviews => "reviews",
        _ => "build_minutes",
    };
    let key = format!("{name}:{}", e.usage.month);
    // The count this answer made (a go adds one).
    let now_used = if gate.is_go() { used + 1 } else { used };
    if !gate.is_go() || now_used >= limit {
        notify_once(&e.team, super::Template::FreeLimitReached, &key).await;
    } else if now_used * 5 >= limit * 4 {
        notify_once(&e.team, super::Template::FreeLimitNear, &key).await;
    }
}

/// Whether a team on an unlimited plan went past fair use this month
/// (spec 5): `runs` or `build_minutes` at or over the flags' numbers.
pub fn past_fair_use(runs: u64, build_minutes: u64, flags: &super::BillingFlags) -> bool {
    runs >= flags.fair_use_runs || build_minutes >= flags.fair_use_build_minutes
}

/// Fair use on Team (and internal teams) is a staff alert, never a stop:
/// one alert per team per month.
async fn fair_use(e: &Entitlements) {
    let Some(rt) = super::runtime() else {
        return;
    };
    let flags = super::entitlements::flags(&rt.table).await;
    if !past_fair_use(e.usage.runs + 1, e.usage.build_minutes, &flags) {
        return;
    }
    let key = format!("fair_use:{}", e.usage.month);
    if let Ok(true) = super::notices::claim(
        rt.table.as_ref(),
        &e.team,
        "staff_fair_use",
        &key,
        Utc::now(),
    )
    .await
    {
        let _ = rt.effects().staff_alert(&e.team, "fair_use", &key).await;
        let _ = super::notices::mark_sent(
            rt.table.as_ref(),
            &e.team,
            "staff_fair_use",
            &key,
            Utc::now(),
        )
        .await;
    }
}

/// The partition of teams whose waiting work starts at a month's turn.
pub fn turn_pk(month: &str) -> String {
    format!("PLANWAKE#{month}")
}

/// Remembers that `team` has work waiting for the month that starts at
/// `resets_at`, so the first sweep of that month wakes it.
pub async fn due_at_turn(team: &str, resets_at: &str) {
    let Some(rt) = super::runtime() else {
        return;
    };
    let month = resets_at.get(..7).unwrap_or("");
    if month.len() != 7 {
        return;
    }
    let ttl = (Utc::now() + Duration::days(70)).timestamp();
    if let serde_json::Value::Object(m) =
        serde_json::json!({"pk": turn_pk(month), "sk": team, "team": team, "ttl": ttl})
    {
        let _ = rt.table.put(m, super::store::Cond::Any).await;
    }
}

/// The teams with work waiting for `month`'s turn.
pub async fn due_teams(month: &str) -> Vec<String> {
    let Some(rt) = super::runtime() else {
        return Vec::new();
    };
    rt.table
        .query(&turn_pk(month), "")
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|i| {
            i.get("team")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        })
        .collect()
}

/// Drops a team from `month`'s turn once its wake ran.
pub async fn turn_done(team: &str, month: &str) {
    if let Some(rt) = super::runtime() {
        let _ = rt.table.delete(&turn_pk(month), team).await;
    }
}

#[cfg(test)]
#[path = "tests/gate_tests.rs"]
mod tests;
