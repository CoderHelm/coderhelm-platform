//! The sweep that moves a wait past its deadline to its next step
//! (`common::wait_deadline`): a merge conflict is tried again, a review
//! asking for changes is asked for again, a person is reminded once, and
//! what is still waiting after that is handed to the team with a note on
//! the pull request. Runs with the other wait sweeps (every 15 minutes and
//! on the first pass after a release).
//!
//! Retrying a conflict and asking for a review again clear the PR watch's
//! mark for that step, so the watch's next look does it through its
//! normal code (a conflict round merges the base in, never a reset). The
//! step is recorded on the run ([`common::wait_deadline::FIELD`]) with a
//! conditional write, so the same step is never done twice.

use aws_sdk_dynamodb::types::AttributeValue;
use common::wait_deadline::{self as wd, Escalation, Step};
use tracing::{info, warn};

use super::attr_s;
use super::pr_watch::Marks;
use super::team_runs::{Filter, Item};
use crate::WorkerState;

/// What one sweep did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    pub looked_at: usize,
    pub retried: usize,
    /// Messages sent: reminders to people and team digests.
    pub messages: usize,
    pub cleared: usize,
}

fn text(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The status a run waits on a question in, read here to find waits (never written).
const ASKING: &str = "needs_input";

/// The code of the wait a run is in now: the standing's code, or
/// `needs_input` for a run waiting on a question.
pub fn code_of(item: &Item) -> Option<String> {
    wd::code_of(
        &text(item, "status"),
        &text(item, common::merge_standing::FIELD),
    )
}

/// The person a wait is for: who started the run, when the record says.
fn person_of(item: &Item) -> String {
    ["started_by_login", "requested_by", "created_by"]
        .iter()
        .map(|k| text(item, k))
        .find(|v| !v.is_empty())
        .unwrap_or_default()
}

/// One run's wait as the plan reads it.
pub fn input_of(item: &Item, code: &str) -> wd::Input {
    let recorded = Escalation::from_json(&text(item, wd::FIELD)).filter(|e| e.code == code);
    let since = chrono::DateTime::parse_from_rfc3339(&text(item, "updated_at"))
        .map(|t| t.timestamp())
        .unwrap_or_else(|_| chrono::Utc::now().timestamp());
    wd::Input {
        run_id: text(item, "run_id"),
        code: code.to_string(),
        recorded,
        since,
        person: person_of(item),
        has_pr: super::pr_watch::candidate_of(item).is_some(),
    }
}

const FILTER: &str =
    "attribute_exists(merge_standing) OR #s = :ni OR attribute_exists(wait_escalation)";

pub async fn sweep(state: &WorkerState) -> Report {
    let mut report = Report::default();
    let now = chrono::Utc::now().timestamp();
    let filter = Filter {
        expr: FILTER,
        names: vec![("#s", "status")],
        values: vec![(":ni", attr_s(ASKING))],
        projection: None,
    };
    let mut teams: std::collections::BTreeMap<String, Vec<(Item, String)>> = Default::default();
    for item in super::team_runs::matching(state, "Wait deadline", &filter).await {
        report.looked_at += 1;
        let (team, run) = (text(&item, "team_id"), text(&item, "run_id"));
        match code_of(&item) {
            // The wait ended: its record goes with it.
            None => {
                if item.contains_key(wd::FIELD) && write(state, &team, &run, None).await {
                    report.cleared += 1;
                }
            }
            Some(code) => teams.entry(team).or_default().push((item, code)),
        }
    }
    let mut clients = std::collections::HashMap::new();
    for (team, waits) in teams {
        sweep_team(state, &team, &waits, now, &mut clients, &mut report).await;
    }
    info!(
        looked_at = report.looked_at,
        retried = report.retried,
        messages = report.messages,
        cleared = report.cleared,
        "Wait deadline sweep done"
    );
    report
}

/// How long a claim for a reminder or a digest holds: until the next day.
const GAP_SECS: u64 = wd::REMIND_GAP_SECS as u64;

fn digest_sk() -> String {
    "WAITDIGEST".to_string()
}

fn remind_sk(person: &str) -> String {
    format!("WAITREMIND#{}", person.to_ascii_lowercase())
}

async fn sweep_team(
    state: &WorkerState,
    team: &str,
    waits: &[(Item, String)],
    now: i64,
    clients: &mut std::collections::HashMap<u64, crate::clients::github::GitHubClient>,
    report: &mut Report,
) {
    let table = &state.config.settings_table_name;
    // The settings table is keyed by the team id as the run records it.
    let pk = team.to_string();
    let inputs: Vec<wd::Input> = waits.iter().map(|(i, c)| input_of(i, c)).collect();
    let digest_due = common::claim::claimed_at(&state.dynamo, table, &pk, &digest_sk())
        .await
        .is_none();
    let mut reminded_at = std::collections::HashMap::new();
    for p in inputs
        .iter()
        .map(|i| i.person.clone())
        .filter(|p| !p.is_empty())
    {
        if common::claim::claimed_at(&state.dynamo, table, &pk, &remind_sk(&p))
            .await
            .is_some()
        {
            reminded_at.insert(p, now);
        }
    }
    let plan = wd::plan(&inputs, now, &reminded_at, digest_due);
    for (run, esc) in &plan.records {
        write(state, team, run, Some(esc)).await;
    }
    for (run, step) in &plan.code_steps {
        let mark = match step {
            Step::RetryConflict => Marks::CONFLICT,
            _ => Marks::REVIEW,
        };
        clear_mark(state, team, run, mark).await;
        report.retried += 1;
    }
    let by_run: std::collections::HashMap<String, &(Item, String)> =
        waits.iter().map(|w| (text(&w.0, "run_id"), w)).collect();
    for r in &plan.reminders {
        let lines: Vec<String> = r
            .run_ids
            .iter()
            .filter_map(|id| by_run.get(id))
            .map(|(i, c)| format!("{} ({})", wd::what_words(c), text(i, "title")))
            .collect();
        let body = wd::reminder_note(&r.person, &lines);
        if let Some((item, _)) = r.run_ids.iter().find_map(|id| by_run.get(id)) {
            if common::claim::claim(&state.dynamo, table, &pk, &remind_sk(&r.person), GAP_SECS)
                .await
                .won_or_failed_open()
            {
                say(state, "wait-reminder", item, clients, &body).await;
                report.messages += 1;
            }
        }
    }
    if !plan.digest.is_empty()
        && common::claim::claim(&state.dynamo, table, &pk, &digest_sk(), GAP_SECS)
            .await
            .won_or_failed_open()
    {
        let counts = wd::digest_counts(
            plan.digest
                .iter()
                .filter_map(|id| by_run.get(id))
                .map(|(_, c)| c.as_str()),
        );
        send_digest(state, team, &counts).await;
        report.messages += 1;
    }
}

/// The one message to the team's update channel: how many waits are past
/// their deadline, by kind, with a link to the list. Never one per wait.
async fn send_digest(state: &WorkerState, team: &str, counts: &[(String, usize)]) {
    use common::notify::{Block, Button, Message, Text};
    let base = super::skills::app_url(&state.config.stage);
    let link = format!("{base}/runs/waits");
    let total: usize = counts.iter().map(|c| c.1).sum();
    let summary = wd::digest_summary(total);
    let mut blocks = vec![Block::Text(Text::new(&summary).bold())];
    for (what, n) in counts {
        blocks.push(Block::Text(Text::new(format!("• {n}: {what}"))));
    }
    let msg = Message {
        summary,
        blocks,
        buttons: vec![Button::new("See the waits", link)],
        full_width: false,
    };
    let channels = super::security_fixes::team_channels(state, team)
        .await
        .get(common::notify::route::Kind::Update);
    common::notify::deliver_recorded(
        &common::notify::Http(&state.http),
        &channels,
        &msg,
        "wait_digest",
        &state.dynamo,
        &state.config.settings_table_name,
        team,
    )
    .await;
}

/// Keep (or, with `None`, remove) the run's escalation. False when the
/// write failed or the run was gone.
async fn write(state: &WorkerState, team: &str, run: &str, esc: Option<&Escalation>) -> bool {
    let req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team))
        .key("run_id", attr_s(run))
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#e", wd::FIELD);
    let req = match esc {
        Some(e) => req
            .update_expression("SET #e = :e")
            .expression_attribute_values(":e", AttributeValue::S(e.to_json())),
        None => req.update_expression("REMOVE #e"),
    };
    req.send()
        .await
        .map_err(|e| {
            warn!(run_id = run, error = %aws_sdk_dynamodb::error::DisplayErrorContext(e), "Could not keep a wait's escalation");
        })
        .is_ok()
}

async fn clear_mark(state: &WorkerState, team: &str, run: &str, mark: &str) {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team))
        .key("run_id", attr_s(run))
        .update_expression("REMOVE #m")
        .expression_attribute_names("#m", mark)
        .send()
        .await;
    if let Err(e) = r {
        warn!(run_id = run, error = %aws_sdk_dynamodb::error::DisplayErrorContext(e), "Could not clear a watch mark");
    }
}

/// A note on the run's pull request, when it has one. Best effort: a run
/// with no pull request is told on its page (the open waits list).
async fn say(
    state: &WorkerState,
    slot: &str,
    item: &Item,
    clients: &mut std::collections::HashMap<u64, crate::clients::github::GitHubClient>,
    line: &str,
) {
    let Some(c) = super::pr_watch::candidate_of(item) else {
        return;
    };
    if let std::collections::hash_map::Entry::Vacant(slot) = clients.entry(c.installation_id) {
        if let Some(g) = super::pr_watch::client(state, c.installation_id) {
            slot.insert(g);
        }
    }
    let Some(g) = clients.get(&c.installation_id) else {
        return;
    };
    if let Err(e) = super::conversation::github(
        g,
        &c.owner,
        &c.repo,
        c.pr,
        common::conversation::Say::note(slot, line.to_string()),
    )
    .await
    {
        warn!(run_id = %c.run_id, error = %e, "Could not post the wait's note on the pull request");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(status: &str, code: &str) -> Item {
        let mut i = Item::new();
        i.insert("status".into(), attr_s(status));
        if !code.is_empty() {
            let s = common::merge_standing::Standing {
                code: code.into(),
                text: String::new(),
                next: String::new(),
                needs_person: false,
                link: String::new(),
                approvals: 0,
                blocked_why: None,
                file: String::new(),
                outside: None,
                ended: false,
            };
            i.insert(common::merge_standing::FIELD.into(), attr_s(&s.to_json()));
        }
        i
    }

    #[test]
    fn the_wait_is_read_from_the_standing_or_the_question() {
        assert_eq!(
            code_of(&item("completed", "conflict")).as_deref(),
            Some("conflict")
        );
        assert_eq!(
            code_of(&item("needs_input", "")).as_deref(),
            Some("needs_input")
        );
        assert_eq!(code_of(&item("completed", "merging")), None);
        // An ended run waits for nothing.
        assert_eq!(code_of(&item("merged", "conflict")), None);
    }
}
