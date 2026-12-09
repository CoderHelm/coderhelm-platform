//! Model choice as a strategy dimension.
//!
//! Where a cheaper and a stronger model are both allowed for a step (the
//! coder's implement step, the reviewer's writing), the allocator may pick
//! between them per strategy, by settled value per dollar like any other
//! strategy. The set a team allows is read from its own settings
//! ([`TeamModels`]) and [`allowed_models`] is the only place that says what
//! may run: a model outside it is never picked ([`guard`]), and a team with a
//! single allowed model gets no model strategies at all ([`model_variants`]).

use super::event::{
    AGENT_ALERT_FIX, AGENT_CODER, AGENT_FEEDBACK, AGENT_REVIEWER, AGENT_SECURITY_FIX,
};
use super::strategies::Strategy;
use std::collections::HashMap;

/// The model medium tickets and reviews were measured to hold their quality
/// on (`worker passes/model_route_eval.rs`); the same id the worker's
/// provider calls `MEASURED_LIGHT_MODEL`.
pub const MEASURED_LIGHT_MODEL: &str = "claude-sonnet-5-5";

/// The strategy that runs a step on the cheapest model the team allows.
pub const LIGHTER: &str = "model_lighter";
/// The strategy that runs a step on the strongest model the team allows.
pub const STRONGER: &str = "model_stronger";

/// What a team's model settings say (`SETTINGS#MODEL_PROVIDER`).
#[derive(Debug, Clone, PartialEq)]
pub struct TeamModels {
    pub primary: String,
    pub heavy: String,
    /// The team chose its heavy model: every heavy route runs on it.
    pub heavy_chosen: bool,
    /// The team set the review route to `strongest`.
    pub review_strongest: bool,
}

impl Default for TeamModels {
    fn default() -> Self {
        Self {
            primary: "claude-sonnet-5-5".into(),
            heavy: "claude-opus-5-5".into(),
            heavy_chosen: false,
            review_strongest: false,
        }
    }
}

impl TeamModels {
    pub fn from_item(
        item: Option<&HashMap<String, aws_sdk_dynamodb::types::AttributeValue>>,
    ) -> Self {
        let mut t = Self::default();
        let Some(i) = item else { return t };
        let s = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_s().ok())
                .map(|m| m.trim().to_string())
                .filter(|m| !m.is_empty())
        };
        if let Some(p) = s("primary_model") {
            t.primary = crate::model_ids::current(&p).to_string();
        }
        if let Some(h) = s("heavy_model") {
            t.heavy = crate::model_ids::current(&h).to_string();
            t.heavy_chosen = true;
        }
        t.review_strongest = s("review_model_route").as_deref() == Some("strongest");
        t
    }
}

/// Whether the strategy model dimension applies to this agent's step.
pub fn has_model_choice(agent: &str) -> bool {
    matches!(
        agent,
        AGENT_CODER | AGENT_FEEDBACK | AGENT_ALERT_FIX | AGENT_SECURITY_FIX | AGENT_REVIEWER
    )
}

/// The models the team allows for `agent`'s step, cheapest first. The
/// implement step may use the team's primary and heavy models, and the
/// measured lighter model unless the team chose its own heavy model (then
/// every heavy route stays on it). The review step may use the heavy model
/// and the measured lighter one, unless the team set the strongest route.
/// Only models the release lists as selectable are ever allowed.
pub fn allowed_models(agent: &str, t: &TeamModels) -> Vec<String> {
    if !has_model_choice(agent) {
        return vec![];
    }
    let mut v: Vec<String> = if agent == AGENT_REVIEWER {
        if t.review_strongest {
            vec![t.heavy.clone()]
        } else {
            vec![t.heavy.clone(), MEASURED_LIGHT_MODEL.to_string()]
        }
    } else {
        let mut v = vec![t.primary.clone(), t.heavy.clone()];
        if !t.heavy_chosen {
            v.push(MEASURED_LIGHT_MODEL.to_string());
        }
        v
    };
    v.retain(|m| crate::model_ids::is_selectable(m));
    v.sort_by(|a, b| {
        crate::usage::list_usd_per_token(a)
            .partial_cmp(&crate::usage::list_usd_per_token(b))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.cmp(b))
    });
    v.dedup();
    v
}

/// The model strategies a team has for `agent`: none unless two or more
/// models are allowed.
pub fn model_variants(agent: &str, allowed: &[String]) -> Vec<Strategy> {
    if !has_model_choice(agent) || allowed.len() < 2 {
        return vec![];
    }
    let mk = |key: &str, label: &str| Strategy {
        key: key.into(),
        label: label.into(),
        addendum: String::new(),
        dimension: "model".into(),
        proposed: false,
    };
    vec![mk(LIGHTER, "Lighter model"), mk(STRONGER, "Stronger model")]
}

/// The model a strategy runs on, within `allowed`; `None` for a strategy
/// that does not choose the model (the step's own route runs).
pub fn resolve(strategy: &str, allowed: &[String]) -> Option<String> {
    if allowed.len() < 2 {
        return None;
    }
    match strategy {
        LIGHTER => allowed.first().cloned(),
        STRONGER => allowed.last().cloned(),
        _ => None,
    }
}

/// Whether `model` may run: it is in the allowed set.
pub fn guard(model: &str, allowed: &[String]) -> bool {
    allowed.iter().any(|m| m == model)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_default_team_may_choose_for_the_coder_and_the_reviewer() {
        let t = TeamModels::default();
        let c = allowed_models(AGENT_CODER, &t);
        assert_eq!(c.first().map(String::as_str), Some("claude-sonnet-5-5"));
        assert_eq!(c.last().map(String::as_str), Some("claude-opus-5-5"));
        let r = allowed_models(AGENT_REVIEWER, &t);
        assert_eq!(r, vec!["claude-sonnet-5-5", "claude-opus-5-5"]);
        assert_eq!(model_variants(AGENT_CODER, &c).len(), 2);
        assert_eq!(model_variants(AGENT_REVIEWER, &r).len(), 2);
    }

    #[test]
    fn a_team_with_one_allowed_model_gets_no_model_strategies() {
        let strongest = TeamModels {
            review_strongest: true,
            ..Default::default()
        };
        let r = allowed_models(AGENT_REVIEWER, &strongest);
        assert_eq!(r, vec!["claude-opus-5-5"]);
        assert!(model_variants(AGENT_REVIEWER, &r).is_empty());
        let one = TeamModels {
            primary: "claude-opus-5-5".into(),
            heavy: "claude-opus-5-5".into(),
            heavy_chosen: true,
            review_strongest: false,
        };
        let c = allowed_models(AGENT_CODER, &one);
        assert_eq!(c, vec!["claude-opus-5-5"]);
        assert!(model_variants(AGENT_CODER, &c).is_empty());
        assert_eq!(resolve(LIGHTER, &c), None);
    }

    #[test]
    fn a_model_the_team_did_not_allow_is_never_picked() {
        // The team chose its heavy model: the measured lighter model is not
        // allowed for the coder, whatever the strategy says.
        let t = TeamModels {
            primary: "claude-haiku-4-5".into(),
            heavy: "claude-opus-4-8".into(),
            heavy_chosen: true,
            review_strongest: false,
        };
        let a = allowed_models(AGENT_CODER, &t);
        assert!(!a.contains(&MEASURED_LIGHT_MODEL.to_string()));
        for key in [LIGHTER, STRONGER, "standard", "smallest_change"] {
            if let Some(m) = resolve(key, &a) {
                assert!(guard(&m, &a), "{key}: {m}");
            }
        }
        assert_eq!(resolve(LIGHTER, &a).as_deref(), Some("claude-haiku-4-5"));
        assert_eq!(resolve(STRONGER, &a).as_deref(), Some("claude-opus-4-8"));
        assert!(!guard("claude-sonnet-5-5", &a));
        // A model that is not selectable in this release is dropped.
        let odd = TeamModels {
            primary: "mystery-9".into(),
            ..Default::default()
        };
        assert!(!allowed_models(AGENT_CODER, &odd).contains(&"mystery-9".to_string()));
    }

    #[test]
    fn agents_with_no_model_step_have_no_choice() {
        let t = TeamModels::default();
        for a in ["planner", "chat"] {
            assert!(allowed_models(a, &t).is_empty());
            assert!(model_variants(a, &["x".into(), "y".into()]).is_empty());
        }
        assert_eq!(resolve("standard", &allowed_models(AGENT_CODER, &t)), None);
    }
}
