//! The mark that a person's machine wrote some of a run's work.
//!
//! Nothing a machine made gets on a branch without a [`Marked`], and only
//! [`mark`] makes one, so the mark is on the run before the work is there.

use common::local_runs::store::{RunRecord, Tables};
use common::local_runs::wrote;

use crate::WorkerState;

/// The run says whose work this is.
pub(crate) struct Marked(());

type Mark = (&'static str, aws_sdk_dynamodb::types::AttributeValue);

/// Marks the run with `person`, whose machine made the work that goes on a
/// branch next. It is tried a few times; the work waits when it can't be
/// written.
pub(crate) async fn mark(t: &Tables, on: (&str, &str), person: &str) -> Result<Marked, String> {
    if person.trim().is_empty() {
        return Err("the work doesn't say whose it is".into());
    }
    let mut done = add(t, on, person).await;
    for secs in super::land::TRY_AGAIN_SECS {
        if done.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
        done = add(t, on, person).await;
    }
    done.map(|()| Marked(()))
        .map_err(|e| format!("the run wasn't marked with whose work this is ({e})"))
}

async fn add(t: &Tables, (team, run): (&str, &str), person: &str) -> Result<(), String> {
    let rec = t.run_local(team, run).await?;
    let rec = rec.ok_or_else(|| format!("there is no run {run}"))?;
    let mark: Vec<Mark> = wrote::marks(&rec, &[person]).into_iter().collect();
    t.set_run(team, run, &mark).await
}

/// The same for work that doesn't say whose it is: a mark that is there
/// already is enough, and otherwise the run says that nobody can tell.
pub(crate) async fn mark_unnamed(t: &Tables, on: (&str, &str)) -> Result<Marked, String> {
    let rec = t.run_local(on.0, on.1).await?;
    if rec.is_some_and(|r| !r.wrote.people.is_empty()) {
        return Ok(Marked(()));
    }
    mark(t, on, wrote::NOT_KNOWN).await
}

#[cfg(test)]
impl Marked {
    /// For a test of what is done with a branch alone, without a run.
    pub(crate) fn without_a_run() -> Marked {
        Marked(())
    }
}

/// The run `run` goes on from the branch of `earlier`: whose work was in that
/// is in this one too.
pub(crate) async fn goes_on_from(
    t: &Tables,
    (team, run): (&str, &str),
    earlier: &str,
) -> Result<(), String> {
    let Some(rec) = t.run_local(team, earlier).await? else {
        return Ok(());
    };
    t.set_run(team, run, &marks_of(&rec)).await
}

fn marks_of(rec: &RunRecord) -> Vec<Mark> {
    let all = [wrote::all_of(rec), wrote::built_as(rec)];
    all.into_iter().flatten().collect()
}

/// The work of `run` goes on the branch of pull request `number` of `repo`
/// next: the runs of that one say whose it is, before it is there.
pub(crate) async fn joins(
    state: &WorkerState,
    (team, run): (&str, &str),
    (repo, number): (&str, u64),
) -> Result<(), String> {
    let t = super::tables(state);
    let rec = t.run_local(team, run).await?;
    let marks = marks_of(&rec.ok_or_else(|| format!("there is no run {run}"))?);
    if marks.is_empty() {
        return Ok(());
    }
    let on = crate::passes::pr_holder::every_run_on(state, team, repo, &[number], "").await?;
    if on.is_empty() {
        return Err(format!(
            "no run of {repo}#{number} was found to say whose work it is"
        ));
    }
    for r in &on {
        t.set_run(team, &r.run_id, &marks).await?;
    }
    Ok(())
}

/// The run's branch starts from pull request `number` of `repo`, which isn't
/// its own: should that never merge, what it has comes with this run's.
pub(crate) async fn builds_on(
    state: &WorkerState,
    (team, run): (&str, &str),
    (repo, number): (&str, u64),
) -> Result<(), String> {
    let on = [wrote::built_on(repo, number)];
    super::tables(state).set_run(team, run, &on).await
}
