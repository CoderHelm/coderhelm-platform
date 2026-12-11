//! How CoderHelm would do one ticket, made because a person asked
//! (`common::ticket_approach`).
//!
//! Only an ask the gateway saved (`making`) is made: a stray or repeated
//! message makes nothing. It is grounded the way the run's planner is: the
//! code map of each repository the ticket would change (`code_map::render`,
//! what the planner starts from) and what the app map says the ticket
//! touches (`course_map`). One structured call on the run's model; a file
//! the answer names that neither map shows is dropped. The call is counted
//! under its own feature (`usage::feature::APPROACH`), so a daily limit
//! refuses it, and the refusal's words are saved for the page.

use std::collections::BTreeMap;
use std::sync::Arc;

use common::course_facts::TicketInfo;
use common::course_map::{self, AppMapState};
use common::ticket_approach::{self as ta, ApproachMessage, Grounding, Saved};
use tracing::{info, warn};

use crate::models::TokenUsage;
use crate::WorkerState;

/// Repositories whose code map is read, at most.
const MAX_REPOS: usize = 3;
/// Longest the answer may be.
const MAX_TOKENS: i32 = 6_000;

pub async fn run(state: &WorkerState, msg: ApproachMessage) {
    let table = state.config.settings_table_name.as_str();
    let Some(asked) = ta::read(&state.dynamo, table, &msg.team_id, &msg.ticket)
        .await
        .filter(|s| s.state == ta::state::MAKING)
    else {
        info!(team_id = %msg.team_id, "Ticket approach: no open ask, nothing made");
        return;
    };
    let done = make(state, &msg).await;
    let row = finish(asked, &msg, done, chrono::Utc::now().timestamp());
    if let Err(e) = ta::put(&state.dynamo, table, &msg.team_id, &row).await {
        warn!(team_id = %msg.team_id, error = %e, "Ticket approach: not saved");
    }
}

/// What making it came to.
pub type Made = Result<(ta::Approach, usize, Vec<String>), String>;

/// The saved row after an attempt: the new approach, or why not (a daily
/// limit's refusal is marked as one). A failure keeps the approach made
/// before.
pub fn finish(mut row: Saved, msg: &ApproachMessage, done: Made, now: i64) -> Saved {
    match done {
        Ok((approach, dropped, read)) => {
            row.state = ta::state::READY.into();
            row.made_at = now;
            row.basis = msg.basis.clone();
            row.approach = Some(approach);
            row.dropped_files = dropped;
            row.grounded_on = read;
            row.error.clear();
            row.limit = false;
        }
        Err(e) => {
            row.state = ta::state::FAILED.into();
            row.limit = common::token_watch::read_refusal(&e).is_some();
            row.error = if row.limit {
                // The limit's own words, from where they start.
                e.find(|c: char| c.is_ascii_uppercase())
                    .map_or(e.clone(), |i| e[i..].to_string())
            } else {
                common::truncate_str(&e, 300).to_string()
            };
        }
    }
    row
}

async fn grounding(state: &WorkerState, msg: &ApproachMessage) -> Grounding {
    let mut g = Grounding::default();
    for repo in msg.repos.iter().take(MAX_REPOS) {
        if let Some(m) = common::code_map::load(
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
            repo,
        )
        .await
        {
            g.add_code_map(repo, &m);
        }
    }
    let map =
        common::app_map::load_graph_dated(&state.s3, &state.config.bucket_name, &msg.team_id).await;
    if let Some((graph, at)) = map {
        let fresh = at == 0 || chrono::Utc::now().timestamp() - at <= course_map::STALE_SECS;
        if fresh {
            let tickets: BTreeMap<String, TicketInfo> = BTreeMap::from([(
                msg.ticket.clone(),
                TicketInfo {
                    description: msg.description.clone(),
                    repos: msg.repos.clone(),
                    ..Default::default()
                },
            )]);
            let reach = course_map::read(
                &AppMapState::Fresh(Arc::new(graph)),
                &[(msg.ticket.clone(), msg.title.clone())],
                &BTreeMap::new(),
                &tickets,
            );
            if let Some(t) = reach.tickets.get(&msg.ticket) {
                g.add_reach(t);
            }
        }
    }
    g
}

async fn make(state: &WorkerState, msg: &ApproachMessage) -> Made {
    // Asked before anything is read: a feature at its limit spends nothing.
    if let Some(reason) =
        common::usage::feature_refusal(&msg.team_id, common::usage::feature::APPROACH).await
    {
        return Err(reason);
    }
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await
    .map_err(|e| format!("no model is set up for the team ({e})"))?;
    let g = grounding(state, msg).await;
    let mut usage = TokenUsage::default();
    let answer = crate::agent::anthropic::converse_json(
        &provider.client(),
        &state.config.model_id,
        ta::SYSTEM,
        &ta::prompt(msg, &g),
        &ta::output_schema(),
        true,
        "medium",
        MAX_TOKENS,
        &mut usage,
    )
    .await
    .map_err(|e| e.to_string())?;
    let (approach, dropped) = ta::parse(&answer, &g, &msg.repos)
        .ok_or_else(|| "the answer held no approach".to_string())?;
    info!(
        team_id = %msg.team_id,
        steps = approach.steps.len(),
        files = approach.files.len(),
        dropped,
        input_tokens = usage.input_tokens,
        output_tokens = usage.output_tokens,
        "Ticket approach made"
    );
    Ok((approach, dropped, g.read))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked() -> Saved {
        ta::asked(None, "ACME-12", "Dana", "b2", 1_000)
    }

    fn msg() -> ApproachMessage {
        ApproachMessage {
            ticket: "ACME-12".into(),
            basis: "b2".into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_made_approach_is_saved_with_when_and_what_it_stood_on() {
        let a = ta::Approach {
            summary: "Show the balance.".into(),
            steps: vec!["Add the row.".into()],
            ..Default::default()
        };
        let row = finish(
            asked(),
            &msg(),
            Ok((a, 2, vec!["the code map of acme/web".into()])),
            1_090,
        );
        assert_eq!(row.state, ta::state::READY);
        assert_eq!(row.made_at, 1_090);
        assert_eq!(row.basis, "b2");
        assert_eq!(row.dropped_files, 2);
        assert_eq!(
            row.grounded_on,
            vec!["the code map of acme/web".to_string()]
        );
    }

    #[test]
    fn a_daily_limit_refusal_is_saved_as_the_limit_in_its_own_words() {
        let words = common::token_watch::refusal_text("Ticket approaches", 5.0);
        let row = finish(
            asked(),
            &msg(),
            Err(format!("limit reached: {words}")),
            1_090,
        );
        assert_eq!(row.state, ta::state::FAILED);
        assert!(row.limit);
        assert!(row
            .error
            .starts_with("Ticket approaches reached its daily limit"));
        let v = ta::view(Some(&row), "b2", 1_100);
        assert_eq!(v["limit"], true);
        // Any other failure is just that.
        let other = finish(asked(), &msg(), Err("the model was busy".into()), 1_090);
        assert!(!other.limit);
        assert_eq!(other.error, "the model was busy");
    }

    #[test]
    fn a_failure_keeps_the_approach_made_before() {
        let mut before = asked();
        before.approach = Some(ta::Approach {
            summary: "The first one.".into(),
            ..Default::default()
        });
        before.made_at = 900;
        let row = finish(before, &msg(), Err("timed out".into()), 1_090);
        assert_eq!(row.made_at, 900);
        assert_eq!(row.approach.unwrap().summary, "The first one.");
    }
}
