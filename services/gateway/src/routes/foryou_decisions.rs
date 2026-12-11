//! The team's plans waiting on a person and the security findings only a
//! person can settle, as rows of For you's "CoderHelm asks you". They are in
//! the page's first answer, so nothing is added to the list after it paints.
//!
//! Both come from the team's own tables. Each is read on its own and within
//! [`BUDGET`]: one that is slow or fails is left out of [`Decisions::read`],
//! and the dashboard then reads it from its own endpoint.

use std::sync::Arc;
use std::time::Duration;

use common::security_fixes::{Finding, Status, Tier};
use serde_json::{json, Value};

use super::plans::Plan;
use crate::AppState;

/// The longest the page waits on either read.
const BUDGET: Duration = Duration::from_millis(2_500);
/// The newest plans looked at (as many as the Plans page lists first).
const PLANS: usize = 20;

/// What was read, as rows, and which of the two it was read from.
#[derive(Debug, Clone, Default)]
pub struct Decisions {
    pub rows: Vec<Value>,
    pub plans: bool,
    pub security: bool,
}

impl Decisions {
    /// For the page: which lists are already in it.
    pub fn read(&self) -> Value {
        json!({"plans": self.plans, "security": self.security})
    }
}

/// The team's plans and findings that wait on a person.
pub async fn read(state: &Arc<AppState>, team: &str) -> Decisions {
    let (plans, findings) = tokio::join!(
        tokio::time::timeout(BUDGET, super::plans::newest(state, team, PLANS)),
        tokio::time::timeout(BUDGET, super::security::load_findings(state, team)),
    );
    let mut out = Decisions::default();
    if let Ok(Ok(list)) = plans {
        out.plans = true;
        out.rows.extend(list.iter().filter_map(plan_row));
    }
    if let Ok(Ok(list)) = findings {
        out.security = true;
        out.rows
            .extend(list.iter().filter_map(|(f, _)| finding_row(f)));
    }
    out
}

/// Someone approved, started or deleted a plan, or settled a finding: their
/// own page is made again now, everyone else's at their next look.
pub async fn decided(state: &Arc<AppState>, claims: &crate::models::Claims) {
    use super::foryou_cache as store;
    store::touch(state, &claims.team_id, &[store::KIND_PAGE], None, false).await;
    super::foryou::person_changed(state, claims).await;
}

/// One line of text, without the punctuation it ended with.
fn clean(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(['.', ';', ':', ' '])
        .to_string()
}

#[allow(clippy::too_many_arguments)]
fn row(
    key: String,
    kind: &str,
    label: &str,
    place: &str,
    title: String,
    since: &str,
    action: &str,
    href: String,
) -> Value {
    json!({
        "key": key,
        "group": "asks",
        "kind": kind,
        "label": label,
        "where": place,
        "title": title,
        "why": "",
        "since": since,
        "who": Value::Null,
        "by_coderhelm": kind == "plan",
        "action": {"label": action, "href": href},
        "href": href,
    })
}

/// A plan whose tasks wait on a person, or one written and not started.
pub fn plan_row(p: &Plan) -> Option<Value> {
    let id = p.plan_id.as_deref()?;
    let state = match p.state.as_deref() {
        Some(s) => s,
        None if p.status.as_deref() == Some("draft") => "drafting",
        None => "",
    };
    let title = clean(p.title.as_deref().unwrap_or("A plan"));
    let (label, title) = match state {
        "needs_you" => {
            let waits = match p.needs_count {
                0 => String::new(),
                1 => ": 1 task waits on you".to_string(),
                n => format!(": {n} tasks wait on you"),
            };
            ("Plan needs you", format!("{title}{waits}"))
        }
        "drafting" if p.task_count > 0 => {
            let steps = match p.task_count {
                1 => "1 step".to_string(),
                n => format!("{n} steps"),
            };
            ("Approve plan", format!("{title} ({steps})"))
        }
        _ => return None,
    };
    let since = p
        .last_activity_at
        .as_deref()
        .or(p.updated_at.as_deref())
        .unwrap_or("");
    Some(row(
        format!("plan:{id}"),
        "plan",
        label,
        p.repo.as_deref().unwrap_or(""),
        title,
        since,
        "Open plan",
        format!("/plans/detail?id={}", urlencoding::encode(id)),
    ))
}

/// A finding nothing CoderHelm can do settles (no fixed version, so fixing
/// or dismissing it is a person's call), or an urgent one with no fix begun.
pub fn finding_row(f: &Finding) -> Option<Value> {
    let has_fix = f.fixed_version.is_some() || f.next_build.is_some();
    let urgent = matches!(f.tier, Some(Tier::P0 | Tier::P1));
    let waits = match f.status {
        Status::NoFix => true,
        // A fix asked for and held by the day's limit starts by itself.
        Status::Open => f.pr.is_none() && f.waiting.is_none() && (!has_fix || urgent),
        _ => false,
    };
    if !waits {
        return None;
    }
    let no_fix = f.status == Status::NoFix || !has_fix;
    let what = [&f.advisory.title, &f.advisory.summary, &f.advisory.primary]
        .into_iter()
        .map(|s| clean(s))
        .find(|s| !s.is_empty())
        .unwrap_or_default();
    let tier = match f.tier {
        Some(Tier::P0) => "P0 ",
        Some(Tier::P1) => "P1 ",
        Some(Tier::P2) => "P2 ",
        Some(Tier::P3) => "P3 ",
        None => "",
    };
    let end = match f.fixed_version.as_ref().or(f.next_build.as_ref()) {
        Some(v) if !no_fix => format!("Fixed in {v}"),
        _ => "No fixed version yet".to_string(),
    };
    Some(row(
        format!("security:{}", f.id),
        "security",
        "Security",
        &f.repo,
        format!("{tier}{} {}: {what}. {end}", f.package, f.version),
        &f.first_seen_at,
        if no_fix {
            "Fix or dismiss"
        } else {
            "Start a fix"
        },
        format!("/security/detail?id={}", urlencoding::encode(&f.id)),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(state: Option<&str>, status: &str, tasks: u64, needs: u64) -> Plan {
        Plan {
            plan_id: Some("01PLAN".into()),
            title: Some("Rate limit the login form. ".into()),
            repo: Some("acme/web".into()),
            state: state.map(Into::into),
            status: Some(status.into()),
            task_count: tasks,
            needs_count: needs,
            updated_at: Some("2026-12-08T10:00:00Z".into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_plan_is_listed_only_while_it_waits_on_a_person() {
        let r = plan_row(&plan(Some("needs_you"), "executing", 5, 2)).unwrap();
        assert_eq!(r["title"], "Rate limit the login form: 2 tasks wait on you");
        assert_eq!(r["key"], "plan:01PLAN");
        assert_eq!(r["action"]["href"], "/plans/detail?id=01PLAN");
        // Not derived yet: a draft with steps waits for its OK.
        let r = plan_row(&plan(None, "draft", 1, 0)).unwrap();
        assert_eq!(r["label"], "Approve plan");
        assert_eq!(r["title"], "Rate limit the login form (1 step)");
        for p in [
            plan(Some("running"), "executing", 5, 0),
            plan(Some("drafting"), "draft", 0, 0),
            plan(None, "done", 3, 0),
        ] {
            assert!(plan_row(&p).is_none());
        }
    }

    fn finding(status: Status, tier: Tier, fixed: Option<&str>) -> Finding {
        Finding {
            id: "f1".into(),
            repo: "acme/api".into(),
            package: "left-pad".into(),
            version: "1.0.0".into(),
            fixed_version: fixed.map(Into::into),
            tier: Some(tier),
            status,
            advisory: common::security_fixes::Advisory {
                title: "Padding reads past the end.".into(),
                ..Default::default()
            },
            first_seen_at: "2026-12-01T10:00:00Z".into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_finding_is_listed_only_when_a_person_has_to_decide() {
        let r = finding_row(&finding(Status::NoFix, Tier::P3, None)).unwrap();
        assert_eq!(
            r["title"],
            "P3 left-pad 1.0.0: Padding reads past the end. No fixed version yet"
        );
        assert_eq!(r["action"]["label"], "Fix or dismiss");
        let r = finding_row(&finding(Status::Open, Tier::P0, Some("1.0.1"))).unwrap();
        assert_eq!(r["action"]["label"], "Start a fix");
        assert!(r["title"].as_str().unwrap().ends_with("Fixed in 1.0.1"));
        // CoderHelm fixes these on its own schedule, or already is.
        assert!(finding_row(&finding(Status::Open, Tier::P2, Some("1.0.1"))).is_none());
        assert!(finding_row(&finding(Status::Fixing, Tier::P0, Some("1.0.1"))).is_none());
        let mut held = finding(Status::Open, Tier::P0, Some("1.0.1"));
        held.waiting = Some("Starts tomorrow".into());
        assert!(finding_row(&held).is_none());
        assert!(finding_row(&finding(Status::Dismissed, Tier::P0, None)).is_none());
    }
}
