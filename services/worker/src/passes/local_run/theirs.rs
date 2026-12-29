//! The mark that a person's machine wrote some of a run's work.
//!
//! Nothing a machine made gets on a branch without a [`Marked`], and only
//! [`mark`] makes one, so the mark is on the run before the work is there.

use common::local_runs::store::Tables;
use common::local_runs::wrote;

/// The run says whose work this is.
pub(crate) struct Marked(());

/// Marks the run with `person`, whose machine made the work that goes on a
/// branch next. It is tried a few times; the work waits when it can't be
/// written.
pub(crate) async fn mark(
    t: &Tables,
    (team, run): (&str, &str),
    person: &str,
) -> Result<Marked, String> {
    if person.trim().is_empty() {
        return Err("the work doesn't say whose it is".into());
    }
    let mark = [wrote::by(person)];
    let mut done = t.set_run(team, run, &mark).await;
    for secs in super::land::TRY_AGAIN_SECS {
        if done.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
        done = t.set_run(team, run, &mark).await;
    }
    done.map(|()| Marked(()))
        .map_err(|e| format!("the run wasn't marked with whose work this is ({e})"))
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
    for person in rec.writers() {
        mark(t, (team, run), &person).await?;
    }
    Ok(())
}
