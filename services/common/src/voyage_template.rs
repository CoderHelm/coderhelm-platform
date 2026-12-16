//! Voyage templates: the shapes a voyage can start from.
//!
//! A template is milestones in order (each with its end check), checks every
//! item carries, and gates (settings the voyage starts with). A voyage made
//! from one keeps its id ([`crate::voyage::Voyage::template`]); when it is
//! read, the drafter is told the shape and [`shape_draft`] makes the draft
//! keep it, so the template's milestones and checks reach the breakdown
//! whatever the drafter wrote.
//!
//! Only these built-in templates are voyage templates. A plan template (Plans,
//! Save as template) is a list of tasks for one plan, not a voyage shape, and
//! never lists here.

use serde::{Deserialize, Serialize};
#[allow(unused_imports)]
use serde_json::json;
use utoipa::ToSchema;

use crate::voyage::{EndCheckKind, PlanApproval, Settings};
use crate::voyage_intake::breakdown::{similar, Draft, DraftCheck, DraftMilestone};

/// One milestone of a template.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TemplateMilestone {
    /// Title.
    #[schema(example = json!("The endpoint, behind a flag"))]
    pub title: String,
    /// How the milestone is checked when its items are merged.
    pub end_check: EndCheckKind,
    /// What the end check runs or who looks.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[schema(example = json!("requests suite on staging"))]
    pub end_check_detail: String,
}

/// A template, with everything it applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    pub id: &'static str,
    pub title: &'static str,
    pub text: &'static str,
    pub milestones: Vec<TemplateMilestone>,
    /// Checks every item carries.
    pub checks: Vec<&'static str>,
    /// Gate: whose plans are approved before they run.
    pub plan_approval: PlanApproval,
    /// Gate: hold the next milestone until a person looks at the last one.
    pub stop_between_milestones: bool,
}

fn ms(title: &str, end_check: EndCheckKind, detail: &str) -> TemplateMilestone {
    TemplateMilestone {
        title: title.into(),
        end_check,
        end_check_detail: detail.into(),
    }
}

/// The built-in templates, in the order they are shown.
pub fn builtin() -> Vec<Template> {
    use EndCheckKind::*;
    vec![
        Template {
            id: "new-endpoint-plus-ui",
            title: "New endpoint plus UI",
            text: "API, client, screen, e2e, docs: 5 to 8 items",
            milestones: vec![
                ms(
                    "The endpoint, behind a flag",
                    RequestsStaging,
                    "requests suite on staging",
                ),
                ms(
                    "The screen that uses it",
                    E2ePreview,
                    "e2e suite on the preview",
                ),
                ms(
                    "Docs and the flag on",
                    Person,
                    "a person reads the docs page",
                ),
            ],
            checks: vec![
                "Tests cover the change",
                "The API reference lists any new field",
            ],
            plan_approval: PlanApproval::MilestoneFirst,
            stop_between_milestones: true,
        },
        Template {
            id: "move-page-to-new-design",
            title: "Move a page to the new design",
            text: "Tokens, components, states, screenshots",
            milestones: vec![
                ms(
                    "Tokens and shared components",
                    E2ePreview,
                    "e2e suite on the preview",
                ),
                ms(
                    "The page in the new design, every state",
                    Person,
                    "a person compares light and dark screenshots",
                ),
            ],
            checks: vec!["Screenshots in light and dark are attached"],
            plan_approval: PlanApproval::MilestoneFirst,
            stop_between_milestones: true,
        },
        Template {
            id: "upgrade-dependency-across-repos",
            title: "Upgrade a dependency across repos",
            text: "One item per repo, in order",
            milestones: vec![
                ms(
                    "The shared library first",
                    RequestsStaging,
                    "requests suite on staging",
                ),
                ms(
                    "Every repo that uses it",
                    E2ePreview,
                    "e2e suite on the preview",
                ),
            ],
            checks: vec!["The build and tests pass on the new version"],
            plan_approval: PlanApproval::Every,
            stop_between_milestones: true,
        },
    ]
}

/// The built-in template with this id.
pub fn find(id: &str) -> Option<Template> {
    builtin().into_iter().find(|t| t.id == id)
}

fn end_check_word(k: EndCheckKind) -> &'static str {
    match k {
        EndCheckKind::E2ePreview => "e2e_preview",
        EndCheckKind::RequestsStaging => "requests_staging",
        EndCheckKind::Person => "person",
        EndCheckKind::None => "none",
    }
}

/// The template's gates, as a person reads them.
pub fn gates(t: &Template) -> Vec<String> {
    let mut out = vec![match t.plan_approval {
        PlanApproval::Every => "Every item's plan is approved before it runs",
        PlanApproval::MilestoneFirst => "Each milestone's first plan is approved before it runs",
        PlanApproval::None => "Plans run without an approval",
    }
    .to_string()];
    if t.stop_between_milestones {
        out.push("A person looks at each milestone's end check before the next starts".into());
    }
    out
}

/// The settings a voyage made from the template starts with: its gates.
pub fn apply_settings(t: &Template, s: &mut Settings) {
    s.plan_approval = t.plan_approval;
    s.stop_between_milestones = t.stop_between_milestones;
}

/// What the drafter is told about the template.
pub fn prompt(t: &Template) -> String {
    let mut out = format!(
        "Template \"{}\": use these milestones, in this order, and put each item in one of them:\n",
        t.title
    );
    for (k, m) in t.milestones.iter().enumerate() {
        out.push_str(&format!(
            "{}. {} (end check: {})\n",
            k + 1,
            m.title,
            end_check_word(m.end_check)
        ));
    }
    if !t.checks.is_empty() {
        out.push_str(&format!(
            "Every item also carries these checks: {}.\n",
            t.checks.join("; ")
        ));
    }
    out
}

/// Makes the draft keep the template's shape: its milestones, in order, with
/// their end checks (more after them stay), and its checks on every item.
pub fn shape_draft(t: &Template, d: &mut Draft) {
    for (k, m) in t.milestones.iter().enumerate() {
        let shaped = DraftMilestone {
            title: m.title.clone(),
            end_check: end_check_word(m.end_check).into(),
            end_check_detail: m.end_check_detail.clone(),
        };
        match d.milestones.get_mut(k) {
            Some(slot) => *slot = shaped,
            None => d.milestones.push(shaped),
        }
    }
    let source = format!("Template: {}", t.title);
    for it in &mut d.items {
        for c in &t.checks {
            if it.checks.iter().any(|x| similar(&x.text, c) >= 0.6) {
                continue;
            }
            it.checks.push(DraftCheck {
                text: (*c).to_string(),
                source: source.clone(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voyage_intake::breakdown::{build, Context, DraftItem};

    #[test]
    fn ids_are_unique_and_every_template_has_a_shape() {
        let all = builtin();
        let mut ids: Vec<&str> = all.iter().map(|t| t.id).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), all.len());
        for t in &all {
            assert!(!t.milestones.is_empty(), "{}", t.id);
            assert!(!t.checks.is_empty(), "{}", t.id);
            assert!(!gates(t).is_empty(), "{}", t.id);
        }
        assert!(find("new-endpoint-plus-ui").is_some());
        assert!(find("T1").is_none());
    }

    #[test]
    fn the_templates_milestones_and_checks_reach_the_breakdown() {
        let t = find("new-endpoint-plus-ui").unwrap();
        // The drafter wrote its own milestone names and one of the checks.
        let mut d = Draft {
            milestones: vec![DraftMilestone {
                title: "Backend".into(),
                end_check: "none".into(),
                end_check_detail: String::new(),
            }],
            items: vec![DraftItem {
                reference: "2.1".into(),
                milestone: 2,
                title: "Show the report on the account page".into(),
                checks: vec![DraftCheck {
                    text: "Tests cover the change".into(),
                    source: "idea".into(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        shape_draft(&t, &mut d);
        let bd = build(d, &Context::default());
        let titles: Vec<&str> = bd.milestones.iter().map(|m| m.title.as_str()).collect();
        assert_eq!(
            titles,
            [
                "The endpoint, behind a flag",
                "The screen that uses it",
                "Docs and the flag on"
            ]
        );
        assert_eq!(
            bd.milestones[0].end_check.kind,
            EndCheckKind::RequestsStaging
        );
        assert_eq!(bd.milestones[1].end_check.kind, EndCheckKind::E2ePreview);
        let checks: Vec<&str> = bd.items[0]
            .done_when
            .iter()
            .map(|c| c.text.as_str())
            .collect();
        // The check it already had is not repeated; the other is added.
        assert_eq!(
            checks,
            [
                "Tests cover the change",
                "The API reference lists any new field"
            ]
        );
        assert_eq!(
            bd.items[0].done_when[1].source,
            "Template: New endpoint plus UI"
        );
    }

    #[test]
    fn the_prompt_names_each_milestone_and_the_gates_set_settings() {
        let t = find("move-page-to-new-design").unwrap();
        let p = prompt(&t);
        assert!(p.contains("1. Tokens and shared components (end check: e2e_preview)"));
        assert!(p.contains("Screenshots in light and dark"));
        let up = find("upgrade-dependency-across-repos").unwrap();
        let mut s = Settings {
            stop_between_milestones: false,
            ..Settings::default()
        };
        apply_settings(&up, &mut s);
        assert!(s.stop_between_milestones);
        assert_eq!(s.plan_approval, PlanApproval::Every);
        assert_eq!(
            gates(&up)[0],
            "Every item's plan is approved before it runs"
        );
    }
}
