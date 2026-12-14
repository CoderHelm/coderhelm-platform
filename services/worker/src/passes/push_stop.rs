//! A push the gate stopped because the change holds a secret
//! (`common::push_gate::outgoing`) ends a step the same way wherever it
//! came from: the run waits on a person, with the file, the line and the
//! kind of secret, never the value. Nothing is retried and no draft pull
//! request is opened for it.
//!
//! A ticket run's step reaches this through `recover::after_error` (the
//! classifier reads the stop as a person's step); a feedback or resume
//! round, whose error otherwise ends the round as unfinished, calls
//! [`wait_on_person`].

use crate::WorkerState;

/// Whether `reason` (an error's text, `run_fail::error_text`) is a stop by
/// the push gate.
pub fn is_push_stop(reason: &str) -> bool {
    common::push_gate::outgoing::stopped_in(reason).is_some()
}

/// Ends the run as waiting on a person when `reason` is a push stop.
/// `true` when it was one (the run is written, or had already ended
/// another way); `false` for any other error.
pub async fn wait_on_person(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    reason: &str,
    pass: &str,
) -> bool {
    if !is_push_stop(reason) {
        return false;
    }
    let failure = common::run_fail::RunFailure {
        // The classifier turns the stop into a person's step
        // (`run_recovery::classify`).
        cause: common::run_fail::Cause::Error(reason),
        pass: Some(pass),
        ..Default::default()
    };
    match common::run_fail::fail_run(
        &state.dynamo,
        &state.config.runs_table_name,
        team_id,
        run_id,
        &failure,
    )
    .await
    {
        Ok(true) => {
            super::webhooks::emit_run(state, team_id, run_id, "needs_input").await;
        }
        Ok(false) => {}
        Err(e) => tracing::warn!(run_id, error = %e, "Could not stop the run for the push gate"),
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::push_gate::outgoing::{secret_hits, Stopped};
    use common::run_recovery::{self as rr, Kind};

    fn stop() -> Stopped {
        let token = format!("{}_{}", "ghp", "R8kq2ZxV7mWb4Lt9Nc3Yf6Hd1Ps5Jg0Ae8Uo");
        Stopped {
            hits: secret_hits("src/client.ts", &format!("const t = \"{token}\";\n")),
        }
    }

    #[test]
    fn a_push_stop_waits_on_a_person_and_never_says_the_value() {
        let s = stop();
        assert_eq!(s.hits.len(), 1);
        let wrapped = format!("Implement failed: {s}");
        assert!(is_push_stop(&wrapped));
        assert!(!is_push_stop("write_file failed: 422 Unprocessable"));

        let c = rr::classify(&wrapped);
        assert_eq!(c.kind, Kind::NeedsPerson);
        assert!(c.plain.contains("`src/client.ts` line 1 (a GitHub token)"));
        assert!(!c.plain.contains("R8kq2ZxV7m"));
        // Never retried or parked for the self-heal sweep.
        assert!(!c.kind.resumable());
        assert!(!c.kind.parks());
        match rr::next(&c, &rr::Ledger::default(), "implement") {
            rr::Next::NeedsYou(n) => {
                assert!(n.action.contains("rotate it"), "{}", n.action);
                assert!(n.detail.contains("nothing was pushed"));
                assert!(!n.detail.contains("R8kq2ZxV7m"));
            }
            other => panic!("expected a person's step, got {other:?}"),
        }
    }

    /// Every commit path asks the gate, after the person-lines hold and
    /// before anything is written.
    #[test]
    fn every_write_to_github_passes_the_gate() {
        let gh = include_str!("../clients/github.rs");
        for f in ["pub async fn write_file(", "pub async fn batch_write_from("] {
            let at = gh.find(f).unwrap();
            let body = &gh[at..];
            let gate = body.find("self.check_outgoing(").expect(f);
            assert!(body.find(".hold_for_people(").unwrap() < gate, "{f}");
            for write in [".put(&url)", "self.put_text_blobs("] {
                if let Some(w) = body.find(write) {
                    assert!(gate < w, "{f}: {write}");
                }
            }
        }
        // A tool error that carries the stop ends the agent loop.
        let agent = include_str!("../agent/anthropic.rs");
        assert!(agent.contains("push_gate::outgoing::stopped_in(&e.to_string())"));
        // Feedback and resume rounds wait on a person for it.
        let main = include_str!("../main.rs");
        assert_eq!(
            main.matches("passes::push_stop::wait_on_person(").count(),
            2
        );
    }

    #[test]
    fn the_run_ending_for_it_is_a_wait_on_a_person() {
        let reason = stop().to_string();
        let f = common::run_fail::RunFailure {
            cause: common::run_fail::Cause::Error(&reason),
            pass: Some("feedback"),
            ..Default::default()
        };
        assert_eq!(common::run_fail::status_of(&f), "needs_input");
        let u = common::run_fail::update("run-1", &f, "2026-12-14T00:00:00Z");
        let written = format!("{:?}", u.values);
        assert!(!written.contains("R8kq2ZxV7m"), "{written}");
    }
}
