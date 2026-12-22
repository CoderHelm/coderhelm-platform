//! The team's model for each role on Settings, AI models (`SETTINGS#MODEL_PROVIDER`):
//! a model someone picked, or CoderHelm's recommended model for the role.
//!
//! The settings form sends every role on each save, so a row saved before
//! choices were recorded holds the recommended model of its time as if a
//! person had picked it, and a newer default never reached that team. Now
//! each save records which roles a person changed (`models_chosen`, with who
//! and when) and marks the row with [`VERSION`]. A role nobody picked follows
//! the current default. In rows saved before, a value counts as picked only
//! when it differs from the default of its time (`updated_at`). Rows are
//! read this way as they are; no data is rewritten.
//!
//! A role that follows the default keeps the model it ran on before as its
//! fall back ([`Role::fallback`]): when the team's key (or the install's
//! Bedrock account) refuses the new default, calls run on the previous one
//! and Settings says so.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;

pub use crate::review_config::{Chosen, How};

pub type Item = HashMap<String, AttributeValue>;

/// The roles, as their fields.
pub const PRIMARY: &str = "primary_model";
pub const HEAVY: &str = "heavy_model";
pub const PLAN: &str = "plan_model";
pub const ROLES: [&str; 3] = [PLAN, HEAVY, PRIMARY];

/// Marks a row whose `models_chosen` records every pick.
pub const VERSION: u64 = 2;
const VERSION_FIELD: &str = "models_v";
const CHOSEN_FIELD: &str = "models_chosen";
/// The recommended models the team's key refused when last checked
/// (`{"claude-opus-5-6": "<when>"}`): roles that follow the default run on
/// the previous one until the key can use it.
const REFUSED_FIELD: &str = "models_refused";

/// The recommended model of each role over time, newest first: from the
/// day (`since`, an RFC 3339 date) the release that set it shipped.
struct Defaults {
    since: &'static str,
    primary: &'static str,
    heavy: &'static str,
    plan: &'static str,
}

const HISTORY: &[Defaults] = &[
    Defaults {
        since: "2026-12-21",
        primary: "claude-sonnet-5-6",
        heavy: "claude-opus-5-6",
        plan: crate::plan_model::BEST,
    },
    Defaults {
        since: "2026-09-29",
        primary: "claude-sonnet-5-5",
        heavy: "claude-opus-5-5",
        plan: "claude-opus-5-5",
    },
    Defaults {
        since: "2026-07-03",
        primary: "claude-sonnet-4-6",
        heavy: "claude-opus-4-8",
        plan: "claude-opus-4-8",
    },
    Defaults {
        since: "",
        primary: "claude-sonnet-4-20250514",
        heavy: "claude-opus-4-20250514",
        plan: "claude-opus-4-20250514",
    },
];

fn of(d: &Defaults, role: &str) -> &'static str {
    match role {
        PRIMARY => d.primary,
        HEAVY => d.heavy,
        _ => d.plan,
    }
}

/// The role's recommended model now.
pub fn default_of(role: &str) -> &'static str {
    of(&HISTORY[0], role)
}

/// The role's recommended model before the current one: what a role that
/// follows the default runs on when the new one is refused.
pub fn previous_default(role: &str) -> &'static str {
    of(&HISTORY[1], role)
}

/// The role's recommended model on `at` (a timestamp; empty: unknown).
fn default_at(role: &str, at: &str) -> Option<&'static str> {
    if at.is_empty() {
        return None;
    }
    HISTORY.iter().find(|d| at >= d.since).map(|d| of(d, role))
}

fn get<'a>(item: &'a Item, k: &str) -> Option<&'a str> {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
}

fn recorded(item: &Item) -> bool {
    item.get(VERSION_FIELD)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .is_some_and(|n| n >= VERSION)
}

/// The roles someone picked in this row, by field.
pub fn choices(item: &Item) -> BTreeMap<String, Chosen> {
    if recorded(item) {
        return get(item, CHOSEN_FIELD)
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
    }
    // Saved whole before picks were recorded: a value counts only when it
    // differs from the recommended model of its time (any of them, when the
    // row doesn't say when it was saved).
    let at = get(item, "updated_at").unwrap_or("");
    let mut out = BTreeMap::new();
    for role in ROLES {
        let Some(v) = get(item, role) else { continue };
        let v = crate::model_ids::current(v);
        let was_default = match default_at(role, at) {
            Some(d) => crate::model_ids::current(d) == v,
            None => HISTORY
                .iter()
                .any(|d| crate::model_ids::current(of(d, role)) == v),
        };
        if !was_default {
            out.insert(
                role.to_string(),
                Chosen {
                    by: String::new(),
                    at: at.to_string(),
                    how: How::Earlier,
                },
            );
        }
    }
    out
}

/// The recommended models the key refused when last checked, with when.
pub fn refused(item: &Item) -> BTreeMap<String, String> {
    get(item, REFUSED_FIELD)
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default()
}

/// Sets what the last check found for `model` (refused or not) in `item`.
pub fn set_refused(item: &mut Item, model: &str, is_refused: bool, now: &str) {
    let mut r = refused(item);
    if is_refused {
        r.entry(model.to_string())
            .or_insert_with(|| now.to_string());
    } else {
        r.remove(model);
    }
    item.insert(
        REFUSED_FIELD.into(),
        AttributeValue::S(serde_json::to_string(&r).unwrap_or_else(|_| "{}".into())),
    );
}

/// One role as it runs now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Role {
    /// The model calls run on.
    pub model: String,
    /// Who picked it and when; `None`: it follows the recommended model.
    pub chosen: Option<Chosen>,
    /// The recommended model the key refused, when [`Role::model`] is the
    /// previous one in its place.
    pub refused: Option<String>,
}

impl Role {
    /// The model to run when `model` is refused: the previous recommended
    /// model, for a role that follows the default and only then (a person's
    /// pick is never swapped for another model).
    pub fn fallback(&self, role: &str) -> Option<&'static str> {
        let prev = previous_default(role);
        (self.chosen.is_none() && self.model != prev).then_some(prev)
    }

    /// Whether nobody picked it: it follows the recommended model.
    pub fn follows_default(&self) -> bool {
        self.chosen.is_none()
    }
}

/// The model `role` runs on for this row (none: no settings saved).
pub fn resolve(item: Option<&Item>, role: &str) -> Role {
    let empty = Item::new();
    let item = item.unwrap_or(&empty);
    let picked = choices(item).remove(role);
    match (picked, get(item, role)) {
        (Some(c), Some(v)) => {
            let v = crate::model_ids::current(v);
            let model = if role == PLAN {
                crate::plan_model::chosen(Some(v))
            } else {
                v.to_string()
            };
            Role {
                model,
                chosen: Some(c),
                refused: None,
            }
        }
        _ => {
            let d = default_of(role);
            if refused(item).contains_key(d) {
                Role {
                    model: previous_default(role).to_string(),
                    chosen: None,
                    refused: Some(d.to_string()),
                }
            } else {
                Role {
                    model: d.to_string(),
                    chosen: None,
                    refused: None,
                }
            }
        }
    }
}

/// Records, in the row a save writes (`item`, with the roles as the form
/// sent them), which roles a person picked: a role whose model differs from
/// what ran before the save is picked by `by` now; one set to the
/// recommended model follows it again; an earlier pick of an unchanged role
/// is kept.
pub fn record(item: &mut Item, prior: Option<&Item>, by: &str, now: &str) {
    let mut ch = prior.map(choices).unwrap_or_default();
    for role in ROLES {
        let before = resolve(prior, role);
        let Some(after) = get(item, role).map(|v| crate::model_ids::current(v).to_string()) else {
            // Left out (or the planning model unset): follows the default.
            if role == PLAN && item.contains_key(role) {
                ch.remove(role);
            }
            continue;
        };
        if after == default_of(role) {
            ch.remove(role);
        } else if after != before.model || before.chosen.is_none() {
            ch.insert(
                role.to_string(),
                Chosen {
                    by: by.to_string(),
                    at: now.to_string(),
                    how: How::Person,
                },
            );
        }
    }
    item.insert(VERSION_FIELD.into(), AttributeValue::N(VERSION.to_string()));
    item.insert(
        CHOSEN_FIELD.into(),
        AttributeValue::S(serde_json::to_string(&ch).unwrap_or_else(|_| "{}".into())),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(fields: &[(&str, &str)]) -> Item {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), AttributeValue::S(v.to_string())))
            .collect()
    }

    #[test]
    fn defaults_saved_by_the_form_follow_the_new_default() {
        // The form wrote Sonnet 5.5 and Opus 5.5 when they were recommended.
        let r = row(&[
            (PRIMARY, "claude-sonnet-5-5"),
            (HEAVY, "claude-opus-5-5"),
            (PLAN, "claude-opus-5-5"),
            ("updated_at", "2026-11-02T10:00:00Z"),
        ]);
        assert!(choices(&r).is_empty());
        assert_eq!(resolve(Some(&r), PRIMARY).model, "claude-sonnet-5-6");
        assert_eq!(resolve(Some(&r), HEAVY).model, "claude-opus-5-6");
        assert_eq!(resolve(Some(&r), PLAN).model, "claude-opus-5-6");
        // Refused, they run on what they ran on before.
        let h = resolve(Some(&r), HEAVY);
        assert_eq!(h.fallback(HEAVY), Some("claude-opus-5-5"));
        // No settings at all: the defaults, with the same fall back.
        assert_eq!(resolve(None, PRIMARY).model, "claude-sonnet-5-6");
        assert_eq!(
            resolve(None, PRIMARY).fallback(PRIMARY),
            Some("claude-sonnet-5-5")
        );
    }

    #[test]
    fn an_explicit_older_pick_is_kept() {
        // Opus 5.5 saved while Opus 4.8 was recommended: a person picked it.
        let r = row(&[
            (PRIMARY, "claude-sonnet-4-6"),
            (HEAVY, "claude-opus-5-5"),
            ("updated_at", "2026-08-15T10:00:00Z"),
        ]);
        let h = resolve(Some(&r), HEAVY);
        assert_eq!(h.model, "claude-opus-5-5");
        assert_eq!(h.chosen.as_ref().unwrap().how, How::Earlier);
        assert_eq!(h.fallback(HEAVY), None);
        // Sonnet 4.6 was the recommended model then: it follows now.
        assert_eq!(resolve(Some(&r), PRIMARY).model, "claude-sonnet-5-6");
    }

    #[test]
    fn an_unusual_pick_is_kept() {
        let r = row(&[
            (PRIMARY, "claude-haiku-4-5"),
            (HEAVY, "claude-fable-5-1"),
            ("updated_at", "2026-11-02T10:00:00Z"),
        ]);
        assert_eq!(resolve(Some(&r), PRIMARY).model, "claude-haiku-4-5");
        assert_eq!(resolve(Some(&r), HEAVY).model, "claude-fable-5-1");
        assert_eq!(resolve(Some(&r), HEAVY).fallback(HEAVY), None);
    }

    #[test]
    fn a_save_records_who_picked_what_and_the_default_follows_again() {
        let prior = row(&[
            (PRIMARY, "claude-sonnet-5-5"),
            (HEAVY, "claude-opus-5-5"),
            ("updated_at", "2026-11-02T10:00:00Z"),
        ]);
        // The form shows the defaults; the person changes only the heavy one.
        let mut next = row(&[
            (PRIMARY, "claude-sonnet-5-6"),
            (HEAVY, "claude-opus-5-5"),
            (PLAN, ""),
        ]);
        record(
            &mut next,
            Some(&prior),
            "dana@fernway.example",
            "2026-12-22T15:00:00Z",
        );
        let h = resolve(Some(&next), HEAVY);
        assert_eq!(h.model, "claude-opus-5-5");
        let c = h.chosen.unwrap();
        assert_eq!(
            (c.by.as_str(), c.how),
            ("dana@fernway.example", How::Person)
        );
        assert!(resolve(Some(&next), PRIMARY).chosen.is_none());
        assert!(resolve(Some(&next), PLAN).chosen.is_none());
        // A later save that leaves it as it is keeps who picked it.
        let mut again = next.clone();
        record(
            &mut again,
            Some(&next),
            "lee@fernway.example",
            "2026-12-23T15:00:00Z",
        );
        assert_eq!(
            resolve(Some(&again), HEAVY).chosen.unwrap().by,
            "dana@fernway.example"
        );
        // Picking the recommended model follows it again.
        let mut back = again.clone();
        back.insert(HEAVY.into(), AttributeValue::S("claude-opus-5-6".into()));
        record(
            &mut back,
            Some(&again),
            "dana@fernway.example",
            "2026-12-24T15:00:00Z",
        );
        assert!(resolve(Some(&back), HEAVY).chosen.is_none());
    }

    #[test]
    fn a_key_that_refuses_the_new_default_keeps_the_previous_one() {
        let mut r = row(&[
            (PRIMARY, "claude-sonnet-5-5"),
            (HEAVY, "claude-opus-5-5"),
            ("updated_at", "2026-11-02T10:00:00Z"),
        ]);
        set_refused(&mut r, "claude-opus-5-6", true, "2026-12-22T15:00:00Z");
        let h = resolve(Some(&r), HEAVY);
        assert_eq!(h.model, "claude-opus-5-5");
        assert_eq!(h.refused.as_deref(), Some("claude-opus-5-6"));
        assert!(h.follows_default());
        // The planning role follows the same default and keeps Opus 5.5 too.
        assert_eq!(resolve(Some(&r), PLAN).model, "claude-opus-5-5");
        // Sonnet 5.6 answered: it runs.
        assert_eq!(resolve(Some(&r), PRIMARY).model, "claude-sonnet-5-6");
        // A person's pick is never swapped.
        let mut picked = row(&[
            (HEAVY, "claude-opus-5-6"),
            ("updated_at", "2026-11-02T10:00:00Z"),
        ]);
        set_refused(&mut picked, "claude-opus-5-6", true, "2026-12-22T15:00:00Z");
        assert_eq!(resolve(Some(&picked), HEAVY).model, "claude-opus-5-6");
        // Once the key can use it, the new default runs again.
        set_refused(&mut r, "claude-opus-5-6", false, "2026-12-23T15:00:00Z");
        assert_eq!(resolve(Some(&r), HEAVY).model, "claude-opus-5-6");
    }

    #[test]
    fn the_history_starts_with_the_defaults_in_force() {
        assert_eq!(default_of(PLAN), crate::plan_model::BEST);
        for role in ROLES {
            assert!(crate::model_ids::is_selectable(default_of(role)), "{role}");
            assert!(
                crate::model_ids::is_selectable(previous_default(role)),
                "{role}"
            );
        }
    }
}
