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
//!   route, and an internal alert. It never sits silent for days. A pull
//!   request that waits on a person (its standing names them, through the
//!   typed hand-off) is not CoderHelm's limit: its page says who must act,
//!   once, and nobody is alerted. A merged or closed pull request never
//!   stalls, whatever the run's status says ([`pr_open`]); a stall note
//!   written on one is taken off its page ([`false_stall_notes`]).

use aws_sdk_dynamodb::types::AttributeValue;
use common::person_only::{OwnProblem, OwnSubject, PersonOnly};
use tracing::{error, info, warn};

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

/// One own problem met where the run stops (`resume::hand_off_red_ci`): the
/// internal alert and the counts, with no run page line. Its stop has its
/// own one note, and a line saying it "is taking another route" there would
/// contradict it.
pub async fn alert_quietly(state: &WorkerState, team_id: &str, run_id: &str, p: &OwnProblem) {
    alert(state, team_id, run_id, p.subject.code(), &p.text).await;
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
    // A person cancelled the run: whatever stopped after that is their
    // cancel, never a limit of CoderHelm's (`common::run_stop`).
    if common::run_stop::stopped() {
        return;
    }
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
    /// The pull request waits on a person (the line naming who must act):
    /// not CoderHelm's limit, so no alert and no retry.
    pub person: Option<String>,
}

/// How every stall note of CoderHelm's own begins (the run page's line).
pub const STALL_NOTE: &str = "No progress on this pull request for ";
/// The mark on [`STALL_FIELD`] for a wait on a person already said.
const PERSON_MARK: &str = "person";

/// Whether the run's pull request is open, for the stall detector: the
/// pull request's own state as the last look recorded it (`standing`,
/// `merge_standing`) decides; the run's status only when no look recorded
/// one. A run that ended "completed" on a pull request a person merged or
/// closed is not open. Pure.
pub fn pr_open(status: &str, standing: Option<&common::merge_standing::Standing>) -> bool {
    match standing.map(|s| s.code.as_str()) {
        Some("merged" | "closed") => false,
        Some(_) => status != "merged",
        None => super::pr_watch::watched(status) && status != "merged",
    }
}

/// The person a pull request waits on, as the line naming who must act:
/// only a standing that names one through the typed hand-off
/// (`Standing::person_only`). Pure.
pub fn person_wait(standing: Option<&common::merge_standing::Standing>) -> Option<String> {
    let s = standing?;
    if !s.needs_person {
        return None;
    }
    let p = s.person_only()?;
    Some(p.line())
}

/// The progress notes (by their place in the run's list) that are stall
/// notes of CoderHelm's own: on a merged or closed pull request they were
/// never true. Pure.
pub fn false_stall_notes<'a>(messages: impl IntoIterator<Item = &'a str>) -> Vec<usize> {
    messages
        .into_iter()
        .enumerate()
        .filter(|(_, m)| m.starts_with(STALL_NOTE) && m.contains("its maintainers were alerted"))
        .map(|(i, _)| i)
        .collect()
}

fn hours_between(from: &str, to: &str) -> Option<i64> {
    let a = chrono::DateTime::parse_from_rfc3339(from).ok()?;
    let b = chrono::DateTime::parse_from_rfc3339(to).ok()?;
    Some((b - a).num_hours())
}

/// Whether the run's pull request stalled: open, no change to the run for
/// [`STALL_HOURS`], and not already acted on in the last [`STALL_HOURS`]
/// (`seen`: [`STALL_FIELD`]). `waiting` is what the pull request waits on
/// as the run page says it; `person`, the person it waits on
/// ([`person_wait`]), said once and never alerted. Pure.
pub fn stall(
    open: bool,
    updated_at: &str,
    seen: &str,
    waiting: &str,
    person: Option<&str>,
    now: &str,
) -> Option<Stall> {
    if !open || updated_at.is_empty() {
        return None;
    }
    let quiet = hours_between(updated_at, now)?;
    if quiet < STALL_HOURS {
        return None;
    }
    let mut parts = seen.split('#');
    let at = parts.next().unwrap_or("");
    let tries = parts
        .next()
        .and_then(|n| n.parse::<u32>().ok())
        .unwrap_or(0);
    let said = parts.next() == Some(PERSON_MARK);
    if let Some(who) = person {
        // Said once for as long as it waits on a person.
        if said {
            return None;
        }
        return Some(Stall {
            route: Route::Ready,
            tries,
            diagnosis: format!(
                "No change on this pull request for {quiet} hours: it waits on a person, not on \
                 CoderHelm. {}. CoderHelm goes on once they act.",
                who.trim().trim_end_matches('.')
            ),
            person: Some(who.to_string()),
        });
    }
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
            "{STALL_NOTE}{quiet} hours. It was waiting on: {what}. CoderHelm is {next}, and its maintainers were alerted."
        ),
        person: None,
    })
}

impl Stall {
    /// What [`STALL_FIELD`] keeps once the detector acted at `now`.
    pub fn seen_value(&self, now: &str) -> String {
        match self.person {
            Some(_) => format!("{now}#{}#{PERSON_MARK}", self.tries),
            None => format!("{now}#{}", self.tries),
        }
    }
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
            "review_changes_requested"
                | "draft"
                | "checks_failing"
                | common::outside_cause::CODE
                | "conflict"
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
/// the time it spent blocked, and acts on a stall. What the pull request
/// is (merged, closed, waiting on a person) is read from the standing the
/// look just wrote, never from the run's status alone.
pub async fn check(state: &WorkerState, c: &super::pr_watch::Candidate) {
    let now = chrono::Utc::now().to_rfc3339();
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
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .projection_expression("#s, #ms, #n")
        .expression_attribute_names("#s", STALL_FIELD)
        .expression_attribute_names("#ms", common::merge_standing::FIELD)
        .expression_attribute_names("#n", "progress_notes")
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .unwrap_or_default();
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let seen = text(STALL_FIELD);
    // The standing this look wrote; the one the sweep read when none was.
    let standing_json = Some(text(common::merge_standing::FIELD))
        .filter(|j| !j.is_empty())
        .unwrap_or_else(|| c.standing.clone());
    let standing = common::merge_standing::Standing::from_json(&standing_json);
    if !pr_open(&c.status, standing.as_ref()) {
        if !seen.is_empty() {
            clear_false_stalls(state, c, &item, &seen).await;
        }
        return;
    }
    let waiting = c.waiting_line(standing.as_ref());
    let person = person_wait(standing.as_ref());
    let Some(s) = stall(
        true,
        &c.updated_at,
        &seen,
        &waiting,
        person.as_deref(),
        &now,
    ) else {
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
        .expression_attribute_values(":new", attr_s(&s.seen_value(&now)))
        .expression_attribute_values(":old", attr_s(&seen))
        .send()
        .await
        .is_ok();
    if !claimed {
        return;
    }
    super::add_progress_note(state, &c.team_id, &c.run_id, &s.diagnosis).await;
    if s.person.is_some() {
        // A person's to act: said on the page, counted, never alerted, and
        // nothing of CoderHelm's is asked again.
        info!(team_id = %c.team_id, run_id = %c.run_id, "PR waits on a person; its page says who");
        add(state, &c.team_id, &[("person_waits".to_string(), 1)]).await;
        return;
    }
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

/// Takes the stall notes off the page of a run whose pull request is
/// merged or closed, and the detector's mark with them, so it is done once.
/// Each note goes only if it is still the one read (the list may have
/// moved since).
async fn clear_false_stalls(
    state: &WorkerState,
    c: &super::pr_watch::Candidate,
    item: &std::collections::HashMap<String, AttributeValue>,
    seen: &str,
) {
    let notes: Vec<String> = item
        .get("progress_notes")
        .and_then(|v| v.as_l().ok())
        .map(|l| {
            l.iter()
                .map(|n| {
                    n.as_m()
                        .ok()
                        .and_then(|m| m.get("message"))
                        .and_then(|v| v.as_s().ok())
                        .cloned()
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default();
    let gone = false_stall_notes(notes.iter().map(String::as_str));
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&c.team_id))
        .key("run_id", attr_s(&c.run_id))
        .expression_attribute_names("#s", STALL_FIELD)
        .expression_attribute_values(":seen", attr_s(seen));
    let mut removes = vec!["#s".to_string()];
    let mut conds = vec!["#s = :seen".to_string()];
    if !gone.is_empty() {
        req = req
            .expression_attribute_names("#l", "progress_notes")
            .expression_attribute_names("#m", "message");
    }
    for (k, i) in gone.iter().enumerate() {
        removes.push(format!("#l[{i}]"));
        conds.push(format!("#l[{i}].#m = :n{k}"));
        req = req.expression_attribute_values(format!(":n{k}"), attr_s(&notes[*i]));
    }
    match req
        .update_expression(format!("REMOVE {}", removes.join(", ")))
        .condition_expression(conds.join(" AND "))
        .send()
        .await
    {
        Ok(_) if !gone.is_empty() => {
            info!(run_id = %c.run_id, notes = gone.len(), "Took the stall notes off a finished pull request's run page");
        }
        Ok(_) => {}
        Err(e) => {
            warn!(run_id = %c.run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not take the stall notes off a finished pull request's run page");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::merge_standing::{decide, Facts, Standing};

    #[test]
    fn a_pull_request_quiet_for_a_day_is_diagnosed_and_retried_along_routes() {
        let now = "2026-11-20T12:00:00Z";
        assert!(stall(true, "2026-11-20T00:00:00Z", "", "a review", None, now).is_none());
        let s = stall(
            true,
            "2026-11-18T12:00:00Z",
            "",
            "CoderHelm's review",
            None,
            now,
        )
        .unwrap();
        assert_eq!(s.route, Route::Ready);
        assert!(s.diagnosis.contains("48 hours"));
        assert!(s.diagnosis.contains("CoderHelm's review"));
        assert!(s.diagnosis.starts_with(STALL_NOTE));
        assert_eq!(false_stall_notes([s.diagnosis.as_str()]), vec![0]);
        // Acted on within the day: nothing more yet.
        assert!(stall(
            true,
            "2026-11-18T12:00:00Z",
            "2026-11-20T06:00:00Z#1",
            "",
            None,
            now
        )
        .is_none());
        // A day later the next route.
        let s = stall(
            true,
            "2026-11-18T12:00:00Z",
            "2026-11-19T06:00:00Z#1",
            "",
            None,
            now,
        )
        .unwrap();
        assert_eq!((s.route, s.tries), (Route::Review, 2));
        assert_eq!(s.seen_value(now), format!("{now}#2"));
        // Closed or merged: never.
        assert!(stall(false, "2026-11-01T00:00:00Z", "", "", None, now).is_none());
    }

    fn standing(f: Facts) -> Standing {
        decide("fernway/shop", &f)
    }

    /// The pull request's own state decides, never the run's status: a
    /// run that ended "completed" on a pull request a person merged or
    /// closed is not open.
    #[test]
    fn a_merged_or_closed_pull_request_is_never_open_whatever_the_run_says() {
        let merged = standing(Facts {
            merged: true,
            ..Default::default()
        });
        let closed = standing(Facts {
            closed: true,
            ..Default::default()
        });
        let open = standing(Facts {
            reviewer_on: true,
            head: "abc1234".into(),
            ..Default::default()
        });
        for status in ["completed", "success"] {
            assert!(!pr_open(status, Some(&merged)), "{status}");
            assert!(!pr_open(status, Some(&closed)), "{status}");
            assert!(pr_open(status, Some(&open)), "{status}");
            // No look recorded yet: the status says.
            assert!(pr_open(status, None), "{status}");
        }
        assert!(!pr_open("merged", None));
        assert!(!pr_open("merged", Some(&open)));
    }

    /// A pull request held for a person's approval is the person's to act
    /// on: said once on its page, never an alert, never retried.
    #[test]
    fn a_wait_on_a_person_is_said_once_and_never_alerted() {
        let now = "2026-11-20T12:00:00Z";
        let s = standing(Facts {
            head: "abc1234".into(),
            reviewer_on: true,
            own_verdict: Some(("APPROVE".into(), "abc1234".into())),
            auto_merge: true,
            require_human_approval: true,
            approvals_required: 1,
            ..Default::default()
        });
        let who = person_wait(Some(&s)).expect("a person");
        assert!(who.contains("1 approval from a person"));
        let st = stall(true, "2026-11-18T12:00:00Z", "", "", Some(&who), now).unwrap();
        assert!(st.person.is_some());
        assert!(!st.diagnosis.contains("maintainers were alerted"));
        assert!(st.diagnosis.contains("waits on a person"));
        assert!(st.diagnosis.contains("1 approval from a person"));
        assert!(false_stall_notes([st.diagnosis.as_str()]).is_empty());
        let kept = st.seen_value(now);
        assert!(kept.ends_with("#person"), "{kept}");
        // A day, a week later: never said again while it waits on them.
        for later in ["2026-11-21T13:00:00Z", "2026-11-28T13:00:00Z"] {
            assert!(stall(true, "2026-11-18T12:00:00Z", &kept, "", Some(&who), later).is_none());
        }
        // Once it no longer waits on a person, a stall of CoderHelm's own is
        // CoderHelm's again, a day after the last act.
        let own = stall(
            true,
            "2026-11-18T12:00:00Z",
            &kept,
            "",
            None,
            "2026-11-21T13:00:00Z",
        )
        .unwrap();
        assert!(own.person.is_none());
        assert!(own.diagnosis.contains("maintainers were alerted"));
        // CoderHelm's own work never names a person.
        let reviewing = standing(Facts {
            head: "abc1234".into(),
            reviewer_on: true,
            ..Default::default()
        });
        assert_eq!(person_wait(Some(&reviewing)), None);
        assert_eq!(person_wait(None), None);
    }

    #[test]
    fn only_coderhelms_own_stall_notes_are_taken_off() {
        let notes = [
            "Opened the pull request.",
            "No progress on this pull request for 30 hours. It was waiting on: a review. CoderHelm is asking the ready decision again, and its maintainers were alerted.",
            "No change on this pull request for 30 hours: it waits on a person, not on CoderHelm. Needs a person's approval. CoderHelm goes on once they act.",
            "Merged.",
        ];
        assert_eq!(false_stall_notes(notes), vec![1]);
    }
}
