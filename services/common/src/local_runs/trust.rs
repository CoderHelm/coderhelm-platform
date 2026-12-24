//! How far a round's landed work was checked (`local_trust` on the run), and
//! the words of it the dashboard gets.

/// CoderHelm's own checks passed on it.
pub const VERIFIED: &str = "verified_on_coderhelm";
/// CoderHelm couldn't run the checks: they ran only on the machine.
pub const MACHINE_ONLY: &str = "checked_on_machine_only";
/// Its machine ran the checks again in a fresh copy; the repository's CI
/// decides.
pub const FRESH_COPY: &str = "checked_in_fresh_copy";
/// It was merged with somebody's commits, and the checks couldn't run on the
/// two together.
pub const NOT_TOGETHER: &str = "not_checked_together";

/// What the run's `trust` field says of `trust`. A dashboard shows a word it
/// doesn't know there as verified, so the field keeps to the words every
/// version knows, and only [`VERIFIED`] is ever shown as that. The exact word
/// is in `trust_detail`.
pub fn known(trust: &str) -> &'static str {
    match trust {
        "" => "",
        VERIFIED => VERIFIED,
        _ => MACHINE_ONLY,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_verified_work_is_ever_called_verified() {
        assert_eq!(known(VERIFIED), VERIFIED);
        assert_eq!(known(""), "");
        for other in [MACHINE_ONLY, FRESH_COPY, NOT_TOGETHER, "a_later_word"] {
            assert_eq!(known(other), MACHINE_ONLY, "{other}");
        }
    }
}
