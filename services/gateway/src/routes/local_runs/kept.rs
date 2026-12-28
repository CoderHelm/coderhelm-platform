//! The half-done work CoderHelm keeps of a run its person took over (the
//! run's `local_checkpoint`): a round's last save, sent by its machine and
//! not on the branch yet.
//!
//! The machine that worked the round has it in its copy. A copy made
//! anywhere else is made from the run's branch, so the work goes on that
//! branch first ([`before_a_copy`]). Where that couldn't be, a give-back by
//! branch asks before it goes on without the work ([`ask_first`]).

use std::collections::HashMap;
use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::given::{PutKept, KEPT_LEFT_OUT, KEPT_TOLD, PUT_KEPT};
use common::local_runs::store::{Accepted, RunRecord};
use runner_api::handed::HandedPost;

use super::handed::{kept_here, plain_ref};
use super::session::On;
use super::tables;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

/// How long a person waits at most for the work to be put on a branch. A
/// worker that comes later still puts it there, and their push joins it.
const PUT_WITHIN: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 12 });
/// The files named in a question.
const NAMED: usize = 3;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn text<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map_or("", |v| v.as_str())
}

/// What is kept of this round, as the run names it.
fn key<'a>(item: &'a Item, team: &str, rec: &RunRecord) -> Option<&'a str> {
    kept_here(item, team, rec).then(|| text(item, "local_checkpoint"))
}

/// Puts what is kept on the run's branch when the machine that asks makes
/// its copy from there. Whatever fails leaves the work kept, and the run
/// says that this copy was made without it.
pub(super) async fn before_a_copy(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
    on: On<'_>,
) {
    let (Some(device), Some(kept)) = (on.copy(), key(item, team, rec)) else {
        return;
    };
    // An older runner doesn't say: another machine than the round's has
    // nothing of it.
    let another = !rec.device.is_empty() && rec.device != device;
    if text(item, "local_handed_device") != device || !on.from_branch.unwrap_or(another) {
        return;
    }
    let run = rec.run_id.as_str();
    let t = tables(state);
    let branch = super::by_branch::branch_of(&t, team, rec, item).await;
    let there = match &branch {
        Ok(Ok(b)) => put(state, team, run, kept, b, true).await,
        _ => false,
    };
    let wrote = match &branch {
        Ok(Ok(b)) if there => {
            let on = t.kept_is_on_branch(team, run, kept, b).await;
            on.map(|_| ())
        }
        _ => t.set_run(team, run, &[(KEPT_LEFT_OUT, s(kept))]).await,
    };
    if let Err(e) = wrote {
        tracing::warn!(run, there, error = %e, "What became of a run's kept work wasn't written");
    }
}

/// Asks the worker to put the kept work on `branch`: whether it is there.
async fn put(state: &AppState, team: &str, run: &str, kept: &str, branch: &str, own: bool) -> bool {
    let name = &state.config.worker_function_name;
    if name.is_empty() {
        return false;
    }
    let ask = serde_json::json!({ PUT_KEPT: PutKept {
        team_id: team.into(),
        run_id: run.into(),
        key: kept.into(),
        branch: branch.into(),
        own,
    }});
    let asked = state
        .lambda
        .invoke()
        .function_name(name)
        .payload(aws_sdk_lambda::primitives::Blob::new(ask.to_string()))
        .send();
    match tokio::time::timeout(PUT_WITHIN, asked).await {
        Ok(Ok(a)) if a.function_error().is_none() => a
            .payload()
            .and_then(|p| serde_json::from_slice::<serde_json::Value>(p.as_ref()).ok())
            .is_some_and(|v| v["on"] == true),
        Ok(Ok(_)) => false,
        Ok(Err(e)) => {
            tracing::warn!(run, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Kept work wasn't put on a branch");
            false
        }
        Err(_) => {
            tracing::warn!(run, "Kept work wasn't put on a branch in time");
            false
        }
    }
}

/// Whether the copy given back holds the kept work: the machine of the round
/// says that it is the one the round worked in. What it doesn't say isn't
/// guessed.
fn in_the_copy(rec: &RunRecord, item: &Item, kept: &str, post: &HandedPost) -> bool {
    let device = text(item, "local_handed_device");
    text(item, KEPT_LEFT_OUT) != kept
        && !device.is_empty()
        && rec.device == device
        && post.round == rec.round
        && post.from_branch == Some(false)
}

/// What to ask before the run goes on from `branch`, when something is kept
/// that the copy was made without: the question, and its mark. The yes is a
/// give-back that names the mark; from a runner that knows none, the next one
/// in the same takeover.
pub(super) async fn ask_first(
    state: &AppState,
    team: &str,
    rec: &RunRecord,
    item: &Item,
    post: &HandedPost,
    branch: &str,
) -> Result<Option<(String, String)>, String> {
    let Some(kept) = key(item, team, rec) else {
        return Ok(None);
    };
    // The takeover it was asked in, and what about.
    let what = kept.rsplit('/').next().unwrap_or(kept);
    let mark = format!("{} {what}", text(item, "local_taken_over_at"));
    if text(item, KEPT_TOLD) == kept && post.answers.as_ref().is_none_or(|a| *a == mark) {
        return Ok(None);
    }
    let t = tables(state);
    let Some(work) = t.blob::<Accepted>(kept).await? else {
        return Ok(None);
    };
    if work.commits.is_empty() || in_the_copy(rec, item, kept, post) {
        return Ok(None);
    }
    let mut files: Vec<&str> = Vec::new();
    for f in work.commits.iter().flat_map(|c| &c.files) {
        if !files.contains(&f.path.as_str()) {
            files.push(&f.path);
        }
    }
    // A branch of its own, so it is there to read and to merge.
    let aside = format!("{branch}-half-done");
    let there = plain_ref(&aside) && put(state, team, &rec.run_id, kept, &aside, false).await;
    t.set_run(team, &rec.run_id, &[(KEPT_TOLD, s(kept))])
        .await?;
    let sure = text(item, KEPT_LEFT_OUT) == kept || post.from_branch == Some(true);
    let ask = question(&files, there.then_some(aside.as_str()), sure);
    Ok(Some((ask, mark)))
}

/// `sure`: the copy was made without the work; else it may have been.
fn question(files: &[&str], aside: Option<&str>, sure: bool) -> String {
    let named: Vec<String> = files.iter().take(NAMED).map(|f| format!("`{f}`")).collect();
    let more = match files.len().saturating_sub(NAMED) {
        0 => String::new(),
        1 => " and 1 more file".into(),
        n => format!(" and {n} more files"),
    };
    let named = named.join(", ");
    let on = aside.map_or(String::new(), |b| {
        format!(" It is on the branch `{b}` on GitHub now: merge it into your copy if you want it.")
    });
    let made = if sure {
        "was made without"
    } else {
        "may not have"
    };
    format!("CoderHelm keeps half-done work of this run that your copy {made}, in {named}{more}.{on} To go on without it, give the run back again.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_question_names_a_few_files_and_the_way_on() {
        let q = question(&["a.ts"], None, true);
        assert_eq!(q, "CoderHelm keeps half-done work of this run that your copy was made without, in `a.ts`. To go on without it, give the run back again.");
        let q = question(&["a", "b", "c", "d", "e"], Some("shop-1-half-done"), false);
        assert!(q.contains("your copy may not have, in `a`, `b`, `c` and 2 more files. It is on the branch `shop-1-half-done` on GitHub now"), "{q}");
    }
}
