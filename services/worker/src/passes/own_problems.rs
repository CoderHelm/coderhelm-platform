//! CoderHelm's own problems, its hand-off counts and its stalls.
//!
//! - [`record`]: a limit CoderHelm owns that a writer tried to hand a
//!   person (`common::person_only::OwnProblem`) is an internal alert for
//!   CoderHelm's maintainers (an error log line carrying [`ALERT_MARK`],
//!   which the log alarm reads, and a row under [`ALERT_PK`]) and one plain
//!   line on the run page. The work goes on by another route.
//! - [`record_handoffs`]: the team's counts of hand-offs by reason and of
//!   its own problems by subject ([`STATS_SK`]), so a rise shows.
//! - [`stall`]: a CoderHelm pull request or run with no progress for
//!   [`STALL_HOURS`] gets a self-diagnosis line, a retry along its next
//!   route, and an internal alert. It never sits silent for days.

use aws_sdk_dynamodb::types::AttributeValue;
use common::person_only::{OwnProblem, OwnSubject, PersonOnly};
use tracing::{error, warn};

use super::{attr_n, attr_s};
use crate::WorkerState;

/// The marker on every internal alert's log line.
pub const ALERT_MARK: &str = "CODERHELM_OWN_PROBLEM";
/// Where internal alerts are kept, across teams (settings table).
pub const ALERT_PK: &str = "CODERHELM#OWN_PROBLEMS";
/// The team's hand-off counts (settings table, under the team).
pub const STATS_SK: &str = "HANDOFF_STATS";
/// Hours without progress before a pull request or run counts as stalled.
pub const STALL_HOURS: i64 = 24;
/// Alerts are kept this long.
const ALERT_DAYS: i64 = 30;

/// The count attribute for a hand-off reason.
pub fn person_attr(p: &PersonOnly) -> String {
    format!("person_{}", p.code())
}

/// The count attribute for an own problem's subject.
pub fn own_attr(s: OwnSubject) -> String {
    format!("own_{}", s.code())
}

/// Records one own problem: the internal alert and the run page's line.
pub async fn record(state: &WorkerState, team_id: &str, run_id: &str, p: &OwnProblem) {
    alert(state, team_id, run_id, p.subject.code(), &p.text).await;
    super::add_progress_note(state, team_id, run_id, &p.line()).await;
    add(state, team_id, &[(own_attr(p.subject), 1)]).await;
}

/// CoderHelm's own review findings its rounds couldn't finish: an internal
/// alert per finding, never a deferral and never a person's to-do.
pub async fn alert_own_limit(state: &WorkerState, team_id: &str, run_id: &str, lines: &[String]) {
    for l in lines {
        alert(state, team_id, run_id, "own_review_open", l).await;
    }
}

/// An internal alert for CoderHelm's maintainers: never shown to the team
/// as a to-do.
pub async fn alert(state: &WorkerState, team_id: &str, run_id: &str, kind: &str, text: &str) {
    error!(
        marker = ALERT_MARK,
        team_id, run_id, kind, text, "CoderHelm met a limit it owns"
    );
    let now = chrono::Utc::now();
    let ttl = (now + chrono::Duration::days(ALERT_DAYS)).timestamp();
    if let Err(e) = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(ALERT_PK))
        .item(
            "sk",
            attr_s(&format!("{}#{team_id}#{run_id}#{kind}", now.to_rfc3339())),
        )
        .item("team_id", attr_s(team_id))
        .item("run_id", attr_s(run_id))
        .item("kind", attr_s(kind))
        .item("text", attr_s(common::truncate_str(text, 1_000)))
        .item("ttl", AttributeValue::N(ttl.to_string()))
        .send()
        .await
    {
        warn!(team_id, run_id, error = %e, "Could not keep the internal alert");
    }
}

/// The counts one gated list adds: each hand-off by its reason, each own
/// problem by its subject.
pub fn handoff_counts(g: &common::person_gate::Gated) -> Vec<(String, u64)> {
    let mut out: Vec<(String, u64)> = Vec::new();
    let mut bump = |k: String| match out.iter_mut().find(|(a, _)| *a == k) {
        Some((_, n)) => *n += 1,
        None => out.push((k, 1)),
    };
    for h in g.human() {
        bump(person_attr(h.person()));
    }
    for p in g.problems() {
        bump(own_attr(p.subject));
    }
    out
}

/// Keeps a gated list's hand-offs and own problems: the team's counts, and
/// each own problem as an internal alert with its run-page line.
pub async fn record_handoffs(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    g: &common::person_gate::Gated,
) {
    let counts = handoff_counts(g);
    if counts.is_empty() {
        return;
    }
    add(state, team_id, &counts).await;
    let mut seen: Vec<&str> = Vec::new();
    for p in g.problems() {
        if seen.contains(&p.text.as_str()) {
            continue;
        }
        seen.push(&p.text);
        alert(state, team_id, run_id, p.subject.code(), &p.text).await;
        super::add_progress_note(state, team_id, run_id, &p.line()).await;
    }
}

/// Adds to the team's counts. Best effort.
async fn add(state: &WorkerState, team_id: &str, counts: &[(String, u64)]) {
    if counts.is_empty() {
        return;
    }
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(STATS_SK));
    let mut parts = Vec::new();
    for (i, (k, n)) in counts.iter().enumerate() {
        parts.push(format!("#k{i} :v{i}"));
        req = req
            .expression_attribute_names(format!("#k{i}"), k.clone())
            .expression_attribute_values(format!(":v{i}"), attr_n(*n));
    }
    if let Err(e) = req
        .update_expression(format!("ADD {}", parts.join(", ")))
        .send()
        .await
    {
        warn!(team_id, error = %e, "Could not keep the team's hand-off counts");
    }
}

// ── stalls ───────────────────────────────────────────────────────────────

/// The run attribute holding when the stall detector last acted, and how
/// many times, as `<updated_at>#<tries>`.
pub const STALL_FIELD: &str = "stall_seen";
/// The run attribute holding the seconds its pull request spent blocked.
pub const BLOCKED_FIELD: &str = "blocked_secs";

/// The next route a stalled pull request takes, by how many times the
/// detector already acted on the same stall.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// Ask the ready decision again (it re-reads checks, previews, holds).
    Ready,
    /// Ask CoderHelm's review of the head again, with what the run settled.
    Review,
    /// Ask the ready decision and the review again together.
    Both,
}

/// What the detector does about one pull request now, or `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stall {
    pub route: Route,
    pub tries: u32,
    /// The run page's self-diagnosis line.
    pub diagnosis: String,
}

fn hours_between(from: &str, to: &str) -> Option<i64> {
    let a = chrono::DateTime::parse_from_rfc3339(from).ok()?;
    let b = chrono::DateTime::parse_from_rfc3339(to).ok()?;
    Some((b - a).num_hours())
}

/// Whether the run's pull request stalled: open, no change to the run for
/// [`STALL_HOURS`], and not already acted on in the last [`STALL_HOURS`]
/// (`seen`: [`STALL_FIELD`]). `waiting` is what the pull request waits on
/// as the run page says it. Pure.
pub fn stall(open: bool, updated_at: &str, seen: &str, waiting: &str, now: &str) -> Option<Stall> {
    if !open || updated_at.is_empty() {
        return None;
    }
    if hours_between(updated_at, now)? < STALL_HOURS {
        return None;
    }
    let (at, tries) = match seen.split_once('#') {
        Some((at, n)) => (at, n.parse::<u32>().unwrap_or(0)),
        None => ("", 0),
    };
    if !at.is_empty() && hours_between(at, now).is_some_and(|h| h < STALL_HOURS) {
        return None;
    }
    let route = match tries % 3 {
        0 => Route::Ready,
        1 => Route::Review,
        _ => Route::Both,
    };
    let what = if waiting.trim().is_empty() {
        "nothing it recorded".to_string()
    } else {
        waiting.trim().trim_end_matches('.').to_string()
    };
    let next = match route {
        Route::Ready => "asking the ready decision again",
        Route::Review => "asking its own review of the head again",
        Route::Both => "asking the ready decision and its review again",
    };
    Some(Stall {
        route,
        tries: tries + 1,
        diagnosis: format!(
            "No progress on this pull request for {} hours. It was waiting on: {what}. CoderHelm is {next}, and its maintainers were alerted.",
            hours_between(updated_at, now).unwrap_or(STALL_HOURS)
        ),
    })
}

/// Seconds a pull request spent blocked since the last look: the time
/// between looks while its standing said it waits on something other than
/// CoderHelm. Pure.
pub fn blocked_delta(standing_json: &str, looked_at: &str, now: &str) -> i64 {
    let Some(s) = common::merge_standing::Standing::from_json(standing_json) else {
        return 0;
    };
    let blocked = s.needs_person
        || matches!(
            s.code.as_str(),
            "review_changes_requested" | "draft" | "checks_failing" | "conflict"
        );
    if !blocked || looked_at.is_empty() {
        return 0;
    }
    let (Ok(a), Ok(b)) = (
        chrono::DateTime::parse_from_rfc3339(looked_at),
        chrono::DateTime::parse_from_rfc3339(now),
    ) else {
        return 0;
    };
    (b - a).num_seconds().clamp(0, 6 * 3600)
}

/// The detector, for one pull request the 15-minute sweep looked at: keeps
/// the time it spent blocked, and acts on a stall.
pub async fn check(state: &WorkerState, c: &super::pr_watch::Candidate) {
    let now = chrono::Utc::now().to_rfc3339();
    let open = super::pr_watch::watched(&c.status) && c.status != "merged";
    let blocked = blocked_delta(&c.standing, &c.looked_at, &now);
    if blocked > 0 {
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(&c.team_id))
            .key("run_id", attr_s(&c.run_id))
            .update_expression("ADD #b :d")
            .condition_expression("attribute_exists(run_id)")
            .expression_attribute_names("#b", BLOCKED_FIELD)
            .expression_attribute_values(":d", attr_n(blocked as u64))
            .send()
            .await;
        add(
            state,
            &c.team_id,
            &[("pr_blocked_secs".to_string(), blocked as u64)],
        )
        .await;
    }
    let standing = common::merge_standing::Standing::from_json(&c.standing);
    let waiting = c.waiting_line(standing.as_ref());
    let seen = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .projection_expression("#s")
        .expression_attribute_names("#s", STALL_FIELD)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get(STALL_FIELD).and_then(|v| v.as_s().ok()).cloned())
        .unwrap_or_default();
    let Some(s) = stall(open, &c.updated_at, &seen, &waiting, &now) else {
        return;
    };
    // Claimed first: a second sweep never acts on the same stall.
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .update_expression("SET #s = :new")
        .condition_expression(
            "attribute_exists(run_id) AND (attribute_not_exists(#s) OR #s = :old)",
        )
        .expression_attribute_names("#s", STALL_FIELD)
        .expression_attribute_values(":new", attr_s(&format!("{now}#{}", s.tries)))
        .expression_attribute_values(":old", attr_s(&seen))
        .send()
        .await
        .is_ok();
    if !claimed {
        return;
    }
    super::add_progress_note(state, &c.team_id, &c.run_id, &s.diagnosis).await;
    alert(state, &c.team_id, &c.run_id, "stall", &s.diagnosis).await;
    add(state, &c.team_id, &[("stalls".to_string(), 1)]).await;
    if matches!(s.route, Route::Ready | Route::Both) {
        super::ready::request_for(
            state,
            &c.team_id,
            c.installation_id,
            &c.owner,
            &c.repo,
            c.pr,
        )
        .await;
    }
    if matches!(s.route, Route::Review | Route::Both) {
        let head = super::pr_watch::Probe::parse(&c.probe)
            .map(|p| p.seen.head)
            .unwrap_or_default();
        if !head.is_empty() {
            super::review_pr::review_for_ready(
                state,
                &c.team_id,
                c.installation_id,
                (&c.owner, &c.repo, c.pr),
                &head,
            )
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pull_request_quiet_for_a_day_is_diagnosed_and_retried_along_routes() {
        let now = "2026-11-20T12:00:00Z";
        assert!(stall(true, "2026-11-20T00:00:00Z", "", "a review", now).is_none());
        let s = stall(true, "2026-11-18T12:00:00Z", "", "CoderHelm's review", now).unwrap();
        assert_eq!(s.route, Route::Ready);
        assert!(s.diagnosis.contains("48 hours"));
        assert!(s.diagnosis.contains("CoderHelm's review"));
        // Acted on within the day: nothing more yet.
        assert!(stall(
            true,
            "2026-11-18T12:00:00Z",
            "2026-11-20T06:00:00Z#1",
            "",
            now
        )
        .is_none());
        // A day later the next route.
        let s = stall(
            true,
            "2026-11-18T12:00:00Z",
            "2026-11-19T06:00:00Z#1",
            "",
            now,
        )
        .unwrap();
        assert_eq!((s.route, s.tries), (Route::Review, 2));
        // Closed or merged: never.
        assert!(stall(false, "2026-11-01T00:00:00Z", "", "", now).is_none());
    }
}
