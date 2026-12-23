//! The worker's door to `common::local_runs::assignee`: every new run of a
//! ticket passes [`settle`] in `orchestrate_ticket` before its record is
//! written, whoever sent it (a webhook, a person, a wake, a voyage, a
//! deadline). A message a sender already settled is left as it is.

use common::local_runs::assignee::{self as core, Lookup, Now, Settled};
use common::messages::{TicketMessage, TicketSource};
use tracing::info;

use crate::WorkerState;

/// The tables and transport the tracker is read with.
pub(crate) fn lookup<'a>(
    state: &'a WorkerState,
    http: &'a common::mcp_remote::http::GuardedHttps,
) -> Lookup<'a> {
    Lookup {
        dynamo: &state.dynamo,
        runs: &state.config.runs_table_name,
        settings: &state.config.settings_table_name,
        users: &state.config.users_table_name,
        jira_config: &state.config.jira_config_table_name,
        http,
    }
}

/// Settles who `msg`'s run is for (see `common::local_runs::assignee`).
pub(crate) async fn settle(state: &WorkerState, msg: &mut TicketMessage) -> Settled {
    if let Some(s) = msg.route_from {
        return s;
    }
    let http = common::mcp_remote::http::GuardedHttps;
    let l = lookup(state, &http);
    let now = match msg.source {
        TicketSource::Jira if msg.voyage_item.is_none() => {
            match core::jira_now(&l, &msg.team_id, &msg.ticket_id).await {
                Some(account) => Now::Jira(account),
                None => Now::Unread,
            }
        }
        _ => Now::Unread,
    };
    let settled = core::settle(&l, msg, now).await;
    info!(
        ticket_id = %msg.ticket_id,
        settled = settled.as_str(),
        assigned = msg.assignee_id.is_some(),
        "Run's assignee settled"
    );
    settled
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    fn sources() -> Vec<(String, String)> {
        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            if let Ok(rd) = std::fs::read_dir(dir) {
                for e in rd.flatten() {
                    let p = e.path();
                    if p.is_dir() {
                        walk(&p, out);
                    } else if p.extension().is_some_and(|x| x == "rs") {
                        out.push(p);
                    }
                }
            }
        }
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut files = vec![];
        for svc in ["worker/src", "gateway/src", "common/src"] {
            walk(&root.join(svc), &mut files);
        }
        files
            .into_iter()
            .map(|f| {
                let src = std::fs::read_to_string(&f).unwrap_or_default();
                (f.display().to_string(), src)
            })
            .collect()
    }

    /// Every new run of a ticket passes the one step before its record is
    /// written, and its record is written in one place: a start path that
    /// forgets the assignee can't exist, because no path writes a run
    /// without the step.
    #[test]
    fn every_new_run_is_settled_before_its_record_is_written() {
        let src = include_str!("../mod.rs");
        let start = src
            .find("pub async fn orchestrate_ticket(")
            .expect("orchestrate_ticket");
        let body = &src[start..];
        let settle = body
            .find("local_run::assignee::settle(state, &mut msg)")
            .expect("orchestrate_ticket settles the assignee");
        let record = body
            .find("create_run_record(state, &msg, &run_id, RecordDetail::Full)")
            .expect("orchestrate_ticket writes the record");
        assert!(settle < record, "the step comes before the record");
        let calls: Vec<usize> = src
            .match_indices("create_run_record(state")
            .map(|(i, _)| i)
            .collect();
        let end = start + body.find("\n}\n").unwrap();
        assert!(
            calls.iter().all(|&i| i > start && i < end),
            "a run record is written only by orchestrate_ticket"
        );
    }

    /// Setting `route_from` by hand skips the step: only the events that
    /// carry the issue as the tracker has it now (and the step itself) may.
    #[test]
    fn only_the_tracker_events_settle_a_run_by_hand() {
        const ALLOWED: &[&str] = &[
            "gateway/src/routes/jira_webhook.rs",
            "gateway/src/routes/github_webhook.rs",
            "common/src/local_runs/assignee.rs",
            "common/src/messages.rs",
        ];
        let mut offenders = vec![];
        for (name, src) in sources() {
            if name.contains("/tests") || name.ends_with("_tests.rs") || name.ends_with("e2e.rs") {
                continue;
            }
            let prod = src.split("#[cfg(test)]").next().unwrap_or("");
            if prod.contains("route_from: Some(") && !ALLOWED.iter().any(|a| name.ends_with(a)) {
                offenders.push(name);
            }
        }
        assert!(offenders.is_empty(), "{offenders:#?}");
    }
}
