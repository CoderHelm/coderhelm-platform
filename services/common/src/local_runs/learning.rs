//! Learning for local runs: code a person's machine wrote is its own pool.
//!
//! A local unit is the coder agent with the `local` executor: its
//! outcomes (merged, reverted, review rounds, CI) are the ones the server
//! observes on the pull request, scored under the agent's name with
//! [`LOCAL_SUFFIX`], never mixed with the cloud coder's. What the machine
//! reports about itself (tokens, steps) is never a score, and a machine
//! that could not go on (asleep, signed out, a plan limit) is never the
//! run's fault: those rounds went to the cloud, which is scored as itself.

/// Added to an agent's name for the pool of work written on machines.
pub const LOCAL_SUFFIX: &str = "@local";

/// The pool an outcome is scored in: the agent's own, or its local one.
pub fn pool(agent: &str, written_locally: bool) -> String {
    if written_locally && !agent.ends_with(LOCAL_SUFFIX) {
        format!("{agent}{LOCAL_SUFFIX}")
    } else {
        agent.to_string()
    }
}

/// Whether an agent name is a local pool's.
pub fn is_local(agent: &str) -> bool {
    agent.ends_with(LOCAL_SUFFIX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_work_scores_in_its_own_pool() {
        assert_eq!(pool("coder", true), "coder@local");
        assert_eq!(pool("coder@local", true), "coder@local");
        assert_eq!(pool("coder", false), "coder");
        assert!(is_local("coder@local") && !is_local("coder"));
    }
}
