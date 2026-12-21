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

/// The lighter model medium tickets run on (measured on Sonnet 5.5 in
/// `worker passes/model_route_eval.rs`, now its successor Sonnet 5.6); the
/// same id the worker's provider calls `MEASURED_LIGHT_MODEL`.
pub const MEASURED_LIGHT_MODEL: &str = "claude-sonnet-5-6";

/// No strategy picks a model: the team's settings do. Kept as one switch
/// so the rule is read in one place and its test names it.
pub const MODEL_STRATEGIES_OFF: bool = true;

/// The strategy that ran a step on the cheapest model the team allows
/// (retired: [`MODEL_STRATEGIES_OFF`]).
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
            primary: "claude-sonnet-5-6".into(),
            heavy: "claude-opus-5-6".into(),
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

/// The model strategies a team has for `agent`: none. The team's model
/// settings decide which model every step runs on; the earned budget may
/// change a step's tokens and passes, never its model (the coder, the
/// reviewer and the fix rounds stay on the models the team set).
pub fn model_variants(agent: &str, allowed: &[String]) -> Vec<Strategy> {
    if MODEL_STRATEGIES_OFF {
        return vec![];
    }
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

/// The model strategies worth trying beside a step whose own route runs
/// `route`: a model strategy that would run the route's own model is the
/// standard way again and teaches nothing, so it is left out (every other
/// experiment then gets its tries sooner). `None` keeps both.
pub fn model_variants_beside(
    agent: &str,
    allowed: &[String],
    route: Option<&str>,
) -> Vec<Strategy> {
    model_variants(agent, allowed)
        .into_iter()
        .filter(|s| match (route, resolve(&s.key, allowed)) {
            (Some(r), Some(m)) => m != r,
            _ => true,
        })
        .collect()
}

/// The model a step's own route gives `agent`'s `work` (`small`, `medium`,
/// `complex`): what its standard way runs on. Mirrors the worker's provider
/// (`review_model_id`, `implement_model_id`).
pub fn route_model(agent: &str, t: &TeamModels, work: &str) -> String {
    match agent {
        AGENT_REVIEWER => {
            if t.review_strongest {
                t.heavy.clone()
            } else {
                MEASURED_LIGHT_MODEL.to_string()
            }
        }
        AGENT_CODER | AGENT_FEEDBACK | AGENT_ALERT_FIX | AGENT_SECURITY_FIX => match work {
            "small" => t.primary.clone(),
            "complex" => t.heavy.clone(),
            _ if t.heavy_chosen => t.heavy.clone(),
            _ => MEASURED_LIGHT_MODEL.to_string(),
        },
        _ => t.primary.clone(),
    }
}

/// The kinds of work a step is compared within, for the coder family.
pub const WORK_KINDS: &[&str] = &["small", "medium", "complex"];

/// A model id as people say it: `claude-sonnet-5-6` is "Sonnet 5.6",
/// `claude-haiku-4-5-20251001` is "Haiku 4.5". An id of another shape is
/// shown as it is.
pub fn model_name(id: &str) -> String {
    let rest = id.strip_prefix("claude-").unwrap_or(id);
    let mut parts = rest.split('-');
    let Some(family) = parts.next().filter(|f| !f.is_empty()) else {
        return id.to_string();
    };
    let nums: Vec<&str> = parts
        .take_while(|p| p.len() <= 2 && p.chars().all(|c| c.is_ascii_digit()))
        .collect();
    if nums.is_empty() || !id.starts_with("claude-") {
        return id.to_string();
    }
    let mut f = family.to_string();
    f[..1].make_ascii_uppercase();
    format!("{f} {}", nums.join("."))
}

/// The model a strategy runs on: none, ever (see [`model_variants`]); a
/// strategy recorded before model strategies were turned off runs on the
/// step's own route too.
pub fn resolve(strategy: &str, allowed: &[String]) -> Option<String> {
    if MODEL_STRATEGIES_OFF || allowed.len() < 2 {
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
    fn a_team_with_one_allowed_model_gets_no_model_strategies() {
        let strongest = TeamModels {
            review_strongest: true,
            ..Default::default()
        };
        let r = allowed_models(AGENT_REVIEWER, &strongest);
        assert_eq!(r, vec!["claude-opus-5-6"]);
        assert!(model_variants(AGENT_REVIEWER, &r).is_empty());
        let one = TeamModels {
            primary: "claude-opus-5-6".into(),
            heavy: "claude-opus-5-6".into(),
            heavy_chosen: true,
            review_strongest: false,
        };
        let c = allowed_models(AGENT_CODER, &one);
        assert_eq!(c, vec!["claude-opus-5-6"]);
        assert!(model_variants(AGENT_CODER, &c).is_empty());
        assert_eq!(resolve(LIGHTER, &c), None);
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

    #[test]
    fn models_are_named_as_people_say_them() {
        assert_eq!(model_name("claude-sonnet-5-6"), "Sonnet 5.6");
        assert_eq!(model_name("claude-opus-5-6"), "Opus 5.6");
        assert_eq!(model_name("claude-haiku-4-5-20251001"), "Haiku 4.5");
        assert_eq!(model_name("claude-opus-4-8"), "Opus 4.8");
        assert_eq!(model_name("mystery-9"), "mystery-9");
    }

    #[test]
    fn no_strategy_ever_picks_a_model_for_coding_reviews_or_fixes() {
        const { assert!(MODEL_STRATEGIES_OFF) };
        let t = TeamModels::default();
        for agent in [
            AGENT_CODER,
            AGENT_REVIEWER,
            AGENT_FEEDBACK,
            AGENT_ALERT_FIX,
            AGENT_SECURITY_FIX,
        ] {
            let allowed = allowed_models(agent, &t);
            assert!(model_variants(agent, &allowed).is_empty(), "{agent}");
            for work in WORK_KINDS {
                let route = route_model(agent, &t, work);
                assert!(
                    model_variants_beside(agent, &allowed, Some(route.as_str())).is_empty(),
                    "{agent} {work}"
                );
            }
            for key in [LIGHTER, STRONGER] {
                assert_eq!(resolve(key, &allowed), None, "{agent} {key}");
            }
        }
    }
}
