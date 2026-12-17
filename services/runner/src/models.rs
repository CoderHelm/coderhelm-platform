//! The model a round runs on, and the fall back when the person's Claude
//! plan can't use it.
//!
//! The server names the model (`Limits::model`: the team's planning model
//! for a plan round, its coding model otherwise, or the person's own
//! choice) and the ones to try after it (`Limits::fallback_models`). When
//! Claude Code refuses the model before any work (the plan doesn't include
//! it, or it doesn't exist for this account), the round starts again on the
//! next one, and last on no `--model` at all: the plan's own default. The
//! run page says which model ran and why (`Summary::Started`).

/// The models to try, in order: the one asked, each fall back not already
/// tried, then `""` (no `--model`: the plan's default). Never empty.
pub fn ladder(asked: &str, fallbacks: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for m in std::iter::once(asked).chain(fallbacks.iter().map(String::as_str)) {
        let m = m.trim();
        if !m.is_empty() && !out.iter().any(|x| x == m) {
            out.push(m.to_string());
        }
    }
    out.push(String::new());
    out
}

/// Words Claude Code and the API use when an account can't use a model.
const REFUSALS: &[&str] = &[
    "issue with the selected model",
    "may not exist or you may not have access",
    "does not have access to this model",
    "do not have access to this model",
    "don't have access to this model",
    "not available on your plan",
    "not available with your",
    "is not available with the claude",
    "model not available",
    "model is not available",
    "invalid model",
    "unknown model",
    "model_not_found",
];

/// Whether Claude's words (a result's text and errors, or its stderr) say
/// the account can't use the model it was started on.
pub fn refused(text: &str) -> bool {
    let low = text.to_ascii_lowercase();
    if REFUSALS.iter().any(|w| low.contains(w)) {
        return true;
    }
    // The API's own answer: a 404 `not_found_error` that names a model.
    low.contains("not_found_error") && low.contains("model")
}

/// Why the round runs on `used` and not `asked`, in the run page's words
/// (empty when it runs on the one asked).
pub fn note(asked: &str, used: &str) -> String {
    runner_api::plan_here::model_note(asked, used, "")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ladder_is_the_asked_model_then_the_fallbacks_then_the_plans_own() {
        assert_eq!(
            ladder(
                "claude-opus-5-5",
                &["claude-sonnet-5-5".into(), "claude-opus-5-5".into()]
            ),
            vec!["claude-opus-5-5", "claude-sonnet-5-5", ""]
        );
        assert_eq!(ladder("", &[]), vec![""]);
        assert_eq!(
            ladder(" ", &["claude-sonnet-5-5".into()]),
            vec!["claude-sonnet-5-5", ""]
        );
    }

    #[test]
    fn a_model_the_plan_lacks_is_read_as_a_refusal() {
        for t in [
            "There's an issue with the selected model (claude-opus-5-5). It may not exist or you may not have access to it. Run /model to pick a different model.",
            r#"API Error: 404 {"type":"error","error":{"type":"not_found_error","message":"model: claude-fable-5-1"}}"#,
            "API Error: 403 permission_error: This organization does not have access to this model.",
            "Claude Opus is not available with the Claude Pro plan. If you have updated your subscription plan recently, run /logout and /login.",
            "Error: invalid model: opus-9",
        ] {
            assert!(refused(t), "{t}");
        }
        for t in [
            "You've hit your limit · resets 3pm",
            "API Error: 404 page not found",
            "Invalid API key · Please run /login",
            "",
        ] {
            assert!(!refused(t), "{t}");
        }
    }

    #[test]
    fn the_note_says_what_ran_and_why() {
        assert_eq!(
            note("claude-opus-5-5", "claude-sonnet-5-5"),
            "Sonnet 5.5: your Claude plan doesn't include Opus 5.5"
        );
        assert_eq!(note("claude-opus-5-5", "claude-opus-5-5"), "");
    }
}
