//! The planning model: its own team setting, apart from the coding model.
//!
//! Settings, AI models has a "Planning" row (`plan_model` on the team's
//! `SETTINGS#MODEL_PROVIDER`). Unset, the plan runs on [`BEST`], the
//! strongest model a team's key can use today. Every pass that writes or
//! revises a plan runs on it, in CoderHelm's cloud and (as the team's
//! default) on a person's machine.
//!
//! Nothing else picks the planning model: the earned budget's strategies
//! choose a model only for the steps that have a model choice
//! (`rewards::models::has_model_choice`, never the planner), and the
//! planner's token budget never changes which model plans.
//!
//! When the key refuses the chosen model (the model isn't on the account,
//! or it isn't available), the plan goes on with the next model of
//! [`ladder`] and the run says so ([`refused_note`]); it never fails
//! silently.

/// The strongest model a team's key can use today: the planning model when
/// the team hasn't chosen one.
pub const BEST: &str = "claude-opus-5-6";

/// The last model a plan falls back to.
const STEADY: &str = "claude-sonnet-5-6";

/// The planning model for a team's saved choice: the saved id (a retired
/// one as its replacement) when it is one a team may pick, else [`BEST`].
pub fn chosen(saved: Option<&str>) -> String {
    match saved.map(str::trim).filter(|m| !m.is_empty()) {
        Some(m) => {
            let m = crate::model_ids::current(m);
            if crate::model_ids::is_selectable(m) {
                m.to_string()
            } else {
                BEST.to_string()
            }
        }
        None => BEST.to_string(),
    }
}

/// The models a plan tries, in order: the chosen one, then [`BEST`], the
/// team's coding model, and the steady model. Each once, each one a team
/// may pick.
pub fn ladder(chosen: &str, coding: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for m in [chosen, BEST, coding, STEADY] {
        let m = crate::model_ids::current(m.trim());
        if !m.is_empty() && crate::model_ids::is_selectable(m) && !out.iter().any(|o| o == m) {
            out.push(m.to_string());
        }
    }
    out
}

/// Whether a failed model call's words say the key can't use that model
/// (rather than the key itself, credit or a busy service): a 404, or a
/// 400/403 that names the model. Those move the plan to the next model;
/// anything else is handled as before.
pub fn refuses_model(text: &str) -> bool {
    const LEAD: &str = "Anthropic API error (";
    let Some(at) = text.find(LEAD) else {
        return false;
    };
    let rest = &text[at + LEAD.len()..];
    let Some(close) = rest.find(')') else {
        return false;
    };
    let Ok(status) = rest[..close].trim().parse::<u16>() else {
        return false;
    };
    let low = rest[close..].to_ascii_lowercase();
    match status {
        404 => true,
        400 | 403 => {
            low.contains("model")
                && !["credit balance", "billing", "purchase credits", "x-api-key"]
                    .iter()
                    .any(|w| low.contains(w))
        }
        _ => false,
    }
}

/// The team's models a person's machine runs on, from the team's
/// `SETTINGS#MODEL_PROVIDER` record: `(planning, coding)`. Coding is the
/// "Writing code" model (the heavy one). A role nobody picked follows the
/// recommended model (`crate::team_models`).
pub fn team_local_models(
    item: Option<&std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>>,
) -> (String, String) {
    use crate::team_models as tm;
    (
        tm::resolve(item, tm::PLAN).model,
        tm::resolve(item, tm::HEAVY).model,
    )
}

/// What a person's machine tries after `asked` when their Claude plan
/// can't use it: the strongest model, then the steady one; after those
/// the runner lets their plan pick.
pub fn local_fallbacks(asked: &str) -> Vec<String> {
    [BEST, STEADY]
        .into_iter()
        .filter(|m| *m != asked)
        .map(str::to_string)
        .collect()
}

/// The run page's words for a plan that moved to `used` because the key
/// refused `asked`: "Planned with Opus 5.6: the team's key can't use
/// Fable 5.1".
pub fn refused_note(asked: &str, used: &str) -> String {
    use crate::local_runs::api::plan_here::short_name;
    format!(
        "Planned with {}: the team's key can't use {}",
        short_name(used),
        short_name(asked)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_team_setting_is_the_planning_model_and_unset_is_the_best() {
        assert_eq!(chosen(None), BEST);
        assert_eq!(chosen(Some("")), BEST);
        assert_eq!(chosen(Some("claude-fable-5-1")), "claude-fable-5-1");
        // A retired id plans on its replacement; an unknown id on the best.
        assert_eq!(chosen(Some("claude-opus-4-20250514")), "claude-opus-5-6");
        assert_eq!(chosen(Some("gpt-9")), BEST);
    }

    #[test]
    fn a_refused_model_falls_to_the_next_best_never_to_nothing() {
        assert_eq!(
            ladder("claude-fable-5-1", "claude-opus-5-6"),
            vec!["claude-fable-5-1", "claude-opus-5-6", "claude-sonnet-5-6"]
        );
        assert_eq!(
            ladder("claude-opus-5-6", "claude-opus-4-8"),
            vec!["claude-opus-5-6", "claude-opus-4-8", "claude-sonnet-5-6"]
        );
        assert_eq!(ladder(BEST, BEST), vec![BEST, STEADY]);
    }

    #[test]
    fn only_a_model_the_key_cant_use_moves_the_plan() {
        assert!(refuses_model(
            r#"Plan failed: Anthropic API error (404): {"type":"error","error":{"type":"not_found_error","message":"model: claude-fable-5-1"}}"#
        ));
        assert!(refuses_model(
            "Anthropic API error (403): permission_error: This organization does not have access to this model. [model claude-fable-5-1]"
        ));
        // The key, credit and a busy service are not the model.
        assert!(!refuses_model(
            r#"Anthropic API error (401): {"error":{"message":"invalid x-api-key"}}"#
        ));
        assert!(!refuses_model(
            r#"Anthropic API error (400): {"error":{"message":"Your credit balance is too low"}}"#
        ));
        assert!(!refuses_model("Anthropic API error (529): Overloaded"));
        assert!(!refuses_model("GitHub said 404"));
    }

    #[test]
    fn a_machine_runs_on_the_teams_models_by_default() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        assert_eq!(
            team_local_models(None),
            (BEST.to_string(), BEST.to_string())
        );
        let item: std::collections::HashMap<String, A> = [
            ("plan_model".to_string(), A::S("claude-fable-5-1".into())),
            ("heavy_model".to_string(), A::S("claude-opus-5-5".into())),
            (
                "updated_at".to_string(),
                A::S("2026-08-15T12:00:00Z".into()),
            ),
        ]
        .into_iter()
        .collect();
        // Opus 5.5 was not the default in August, so it was a pick and stays.
        assert_eq!(
            team_local_models(Some(&item)),
            (
                "claude-fable-5-1".to_string(),
                "claude-opus-5-5".to_string()
            )
        );
        // An old default saved by the form follows today's default.
        let mut follows = item.clone();
        follows.insert("heavy_model".to_string(), A::S("claude-opus-4-8".into()));
        assert_eq!(
            team_local_models(Some(&follows)).1,
            crate::team_models::default_of(crate::team_models::HEAVY)
        );
        assert_eq!(local_fallbacks(BEST), vec![STEADY.to_string()]);
        assert_eq!(
            local_fallbacks("claude-fable-5-1"),
            vec![BEST.to_string(), STEADY.to_string()]
        );
    }

    #[test]
    fn the_fallback_is_said_in_plain_words() {
        assert_eq!(
            refused_note("claude-fable-5-1", "claude-opus-5-6"),
            "Planned with Opus 5.6: the team's key can't use Fable 5.1"
        );
    }
}
