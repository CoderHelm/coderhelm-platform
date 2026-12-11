//! The nightly replay of this install's own runs that waited past their
//! deadline, through the wait rules as they are now
//! (`common::wait_replay`). A run that would still hang is named in the
//! result kept here for admins (the open waits page). It reads the facts
//! each run recorded, changes nothing on a run, and sends nothing to
//! GitHub or anyone: what it finds stays in the install.

use aws_sdk_dynamodb::types::AttributeValue;
use common::wait_replay::{replay_runs, ReplayResult, Shape};
use tracing::{info, warn};

use super::team_runs::{Filter, Item};
use crate::WorkerState;

/// The settings record that keeps a team's last result.
pub const RESULT_SK: &str = "WAIT_REPLAY";
const DAY_CLAIM_SK: &str = "WAIT_REPLAY_DAY";
/// Runs older than this are history, not waits.
const RECENT_SECS: i64 = 30 * 24 * 3600;
/// One replay a night: the claim holds a little under a day.
const CLAIM_SECS: u64 = 20 * 3600;
/// The status a run waits on a question in, read here to find waits (never written).
const ASKING: &str = "needs_input";
const FILTER: &str = "attribute_exists(merge_standing) OR attribute_exists(ci_wait) OR attribute_exists(draft_hold) OR #s = :ni";

fn text(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The code of the wait on a run, if it has one with a deadline.
fn standing_code(item: &Item) -> String {
    common::merge_standing::Standing::from_json(&text(item, common::merge_standing::FIELD))
        .map(|s| s.code)
        .unwrap_or_default()
}

/// How long this run's wait is given, in seconds, from what the record holds.
fn limit_of(item: &Item) -> i64 {
    common::wait_deadline::deadline_secs(&standing_code(item))
        .unwrap_or(common::draft_hold::WAIT_LIMIT_SECS)
}

/// Whether this run waited past its deadline within the recent past.
pub fn overdue(item: &Item, now: i64) -> bool {
    let Ok(t) = chrono::DateTime::parse_from_rfc3339(&text(item, "updated_at")) else {
        return false;
    };
    let age = now - t.timestamp();
    age >= limit_of(item) && age <= RECENT_SECS
}

/// The run's recorded facts as a shape for the replay.
fn shape_of<'a>(item: &'a Item, code: &'a str, status: &'a str, ci_last: &'a str) -> Shape<'a> {
    Shape {
        name: "a run of this install",
        status,
        ci_last,
        ci_wait: item.contains_key(common::ci_watch::FIELD),
        hold: item.contains_key(common::draft_hold::FIELD).then_some(true),
        standing: code,
    }
}

/// The replay of every overdue run, as one result.
pub fn replay_items(items: &[Item], now: i64) -> ReplayResult {
    let strings: Vec<(String, String, String, String, String)> = items
        .iter()
        .filter(|i| overdue(i, now))
        .map(|i| {
            (
                text(i, "run_id"),
                text(i, "title"),
                standing_code(i),
                text(i, "status"),
                text(i, "ci_last"),
            )
        })
        .collect();
    let overdue_items: Vec<&Item> = items.iter().filter(|i| overdue(i, now)).collect();
    replay_runs(
        now,
        strings
            .iter()
            .zip(overdue_items)
            .map(|((id, title, code, status, ci), item)| {
                (
                    id.as_str(),
                    title.as_str(),
                    shape_of(item, code, status, ci),
                )
            }),
    )
}

/// When this process last replayed (epoch seconds), so the 15-minute
/// sweep reads no runs for it more than once a night.
static LAST: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Once a night per team: replay, and keep the result.
pub async fn nightly(state: &WorkerState) {
    let started = chrono::Utc::now().timestamp();
    let last = LAST.load(std::sync::atomic::Ordering::Relaxed);
    if started - last < CLAIM_SECS as i64 {
        return;
    }
    LAST.store(started, std::sync::atomic::Ordering::Relaxed);
    let table = &state.config.settings_table_name;
    let now = chrono::Utc::now().timestamp();
    let filter = Filter {
        expr: FILTER,
        names: vec![("#s", "status")],
        values: vec![(":ni", super::attr_s(ASKING))],
        projection: None,
    };
    let mut by_team: std::collections::BTreeMap<String, Vec<Item>> = Default::default();
    for item in super::team_runs::matching(state, "Wait replay", &filter).await {
        by_team
            .entry(text(&item, "team_id"))
            .or_default()
            .push(item);
    }
    for (team, items) in by_team {
        if !common::claim::claim(&state.dynamo, table, &team, DAY_CLAIM_SK, CLAIM_SECS)
            .await
            .won_or_failed_open()
        {
            continue;
        }
        let result = replay_items(&items, now);
        if !result.hangs.is_empty() {
            warn!(team_id = %team, hangs = result.hangs.len(), "A replayed wait would still hang");
        }
        info!(team_id = %team, replayed = result.replayed, "Wait replay done");
        if let Err(e) = state
            .dynamo
            .put_item()
            .table_name(table)
            .item("pk", AttributeValue::S(team.clone()))
            .item("sk", AttributeValue::S(RESULT_SK.to_string()))
            .item("result", AttributeValue::S(result.to_json()))
            .send()
            .await
        {
            warn!(team_id = %team, error = %e, "Could not keep the wait replay result");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(
        id: &str,
        status: &str,
        standing: &str,
        age_secs: i64,
        ci_wait: bool,
        ci_last: &str,
    ) -> Item {
        let mut i = Item::new();
        let at = chrono::Utc::now() - chrono::Duration::seconds(age_secs);
        for (k, v) in [
            ("run_id", id),
            ("title", "A change"),
            ("status", status),
            ("ci_last", ci_last),
        ] {
            i.insert(k.into(), AttributeValue::S(v.into()));
        }
        i.insert("updated_at".into(), AttributeValue::S(at.to_rfc3339()));
        if !standing.is_empty() {
            i.insert(
                common::merge_standing::FIELD.into(),
                AttributeValue::S(format!(
                    r#"{{"code":"{standing}","text":"","next":"","needs_person":false}}"#
                )),
            );
        }
        if ci_wait {
            i.insert(
                common::ci_watch::FIELD.into(),
                AttributeValue::S(
                    r#"{"head":"abc","pending":["Plan (in_progress)"],"since":1}"#.into(),
                ),
            );
        }
        i
    }

    #[test]
    fn only_recent_runs_past_their_deadline_are_replayed_and_hangs_are_named() {
        let day = 24 * 3600;
        let now = chrono::Utc::now().timestamp();
        let items = vec![
            // Past its deadline, ends under the rules.
            run(
                "a",
                "completed",
                "needs_person_approval",
                3 * day,
                false,
                "passed",
            ),
            // Not past its deadline yet.
            run(
                "b",
                "completed",
                "needs_person_approval",
                3600,
                false,
                "passed",
            ),
            // Months old: history.
            run(
                "c",
                "completed",
                "needs_person_approval",
                90 * day,
                false,
                "passed",
            ),
            // A check wait on a run that awaits CI with a green result: no rule ends it.
            run("d", "awaiting_ci", "", 3 * day, true, "passed"),
        ];
        let r = replay_items(&items, now);
        assert_eq!(r.replayed, 2);
        assert_eq!(r.hangs.len(), 1);
        assert_eq!(r.hangs[0].run_id, "d");
        assert_eq!(r.settled, 1);
    }
}
