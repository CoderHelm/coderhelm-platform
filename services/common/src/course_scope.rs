//! Which tickets the Navigator page is about.
//!
//! The Jira app answers `sprint in openSprints()`: the active sprints and the
//! future ones of every enabled project, so a project shared by several teams
//! sends every team's sprint, the next sprint's planning and every ticket
//! carried over from sprint to sprint. The page is about one sprint: the active
//! sprint that holds the team's own work. A project without sprints (kanban)
//! is about the work in its in-progress columns, never every open ticket.
//!
//! Everything here is pure, so each case is a test.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

/// One sprint seen among the read tickets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SprintOption {
    pub id: String,
    pub name: String,
    /// Jira's own word: `active` or `future`.
    pub state: String,
    /// Tickets of the read that are in it.
    pub tickets: usize,
    /// Of those, tickets the team's runs or pull requests touch.
    pub worked: usize,
}

/// What a read of the board becomes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Scope {
    /// The chosen sprint's id, when one was chosen.
    pub chosen: Option<String>,
    /// The tickets that stay, by key.
    pub keep: BTreeSet<String>,
    /// The active sprints found, the chosen one first.
    pub options: Vec<SprintOption>,
    /// Tickets of future sprints or of no sprint that were left out.
    pub left_out: usize,
    /// The read carried no sprint on any ticket, so none can be told apart.
    pub sprint_unreadable: bool,
}

fn sprint_of(issue: &Value) -> Option<(String, String, String)> {
    let s = issue.get("sprint").filter(|s| s.is_object())?;
    let id = match &s["id"] {
        Value::String(x) => x.clone(),
        Value::Number(n) => n.to_string(),
        _ => return None,
    };
    Some((
        id,
        s["name"].as_str().unwrap_or("").to_string(),
        s["state"].as_str().unwrap_or("").to_string(),
    ))
}

/// The page's sprint among `issues` (the Jira app's tickets): the active sprint
/// with the most tickets the team's runs and pull requests touch (`worked`),
/// then the most tickets of the viewer (`mine`), then the most tickets, then
/// the newest id. A sprint named by id (`wanted`) is the whole read.
pub fn choose(
    issues: &[Value],
    worked: &BTreeSet<String>,
    mine: &BTreeSet<String>,
    wanted: Option<&str>,
) -> Scope {
    let key_of = |i: &Value| i["key"].as_str().unwrap_or("").to_string();
    if wanted.is_some() {
        return Scope {
            chosen: wanted.map(str::to_string),
            keep: issues
                .iter()
                .map(key_of)
                .filter(|k| !k.is_empty())
                .collect(),
            ..Scope::default()
        };
    }
    let mut by: BTreeMap<String, (SprintOption, usize)> = BTreeMap::new();
    let mut any_sprint = false;
    for i in issues {
        let key = key_of(i);
        let Some((id, name, state)) = sprint_of(i) else {
            continue;
        };
        any_sprint = true;
        if state != "active" {
            continue;
        }
        let e = by.entry(id.clone()).or_insert_with(|| {
            (
                SprintOption {
                    id,
                    name,
                    state,
                    tickets: 0,
                    worked: 0,
                },
                0,
            )
        });
        e.0.tickets += 1;
        if worked.contains(&key) {
            e.0.worked += 1;
        }
        if mine.contains(&key) {
            e.1 += 1;
        }
    }
    if !any_sprint && !issues.is_empty() {
        return Scope {
            sprint_unreadable: true,
            left_out: issues.len(),
            ..Scope::default()
        };
    }
    let mut ranked: Vec<(SprintOption, usize)> = by.into_values().collect();
    let id_num = |s: &SprintOption| s.id.parse::<u64>().unwrap_or(0);
    ranked.sort_by(|a, b| {
        b.0.worked
            .cmp(&a.0.worked)
            .then(b.1.cmp(&a.1))
            .then(b.0.tickets.cmp(&a.0.tickets))
            .then(id_num(&b.0).cmp(&id_num(&a.0)))
    });
    let chosen = ranked.first().map(|r| r.0.id.clone());
    let keep: BTreeSet<String> = issues
        .iter()
        .filter(|i| sprint_of(i).is_some_and(|(id, _, _)| Some(&id) == chosen.as_ref()))
        .map(key_of)
        .filter(|k| !k.is_empty())
        .collect();
    Scope {
        left_out: issues.len() - keep.len(),
        chosen,
        keep,
        options: ranked.into_iter().map(|r| r.0).collect(),
        sprint_unreadable: false,
    }
}

/// A kanban board is its in-progress columns: the tickets Jira puts in the
/// "In Progress" status category.
pub fn in_progress(category: &str) -> bool {
    category == "indeterminate"
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn t(key: &str, sprint: Option<(u32, &str)>) -> Value {
        json!({"key": key, "sprint": sprint.map(|(id, st)| json!({"id": id, "name": format!("Sprint {id}"), "state": st}))})
    }
    fn set(k: &[&str]) -> BTreeSet<String> {
        k.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_shared_project_keeps_only_the_active_sprint_with_the_teams_work() {
        // Another team's active sprint is bigger; the next sprint is planned.
        let mut issues = vec![];
        for n in 0..30 {
            issues.push(t(&format!("ACME-{n}"), Some((12, "active"))));
        }
        for n in 100..108 {
            issues.push(t(&format!("ACME-{n}"), Some((15, "active"))));
        }
        for n in 200..230 {
            issues.push(t(&format!("ACME-{n}"), Some((16, "future"))));
        }
        let s = choose(&issues, &set(&["ACME-101", "ACME-102"]), &set(&[]), None);
        assert_eq!(s.chosen.as_deref(), Some("15"));
        assert_eq!(s.keep.len(), 8);
        assert_eq!(s.left_out, 60);
        assert_eq!(s.options.len(), 2);
        assert_eq!(s.options[0].id, "15");
    }

    #[test]
    fn future_sprints_are_never_the_page() {
        let issues = vec![
            t("ACME-1", Some((9, "future"))),
            t("ACME-2", Some((9, "future"))),
        ];
        let s = choose(&issues, &set(&["ACME-1"]), &set(&[]), None);
        assert!(s.chosen.is_none() && s.keep.is_empty());
        assert!(!s.sprint_unreadable);
        assert_eq!(s.left_out, 2);
    }

    #[test]
    fn with_no_work_of_the_teams_the_viewers_tickets_then_size_decide() {
        let issues = vec![
            t("ACME-1", Some((3, "active"))),
            t("ACME-2", Some((3, "active"))),
            t("ACME-3", Some((4, "active"))),
        ];
        assert_eq!(
            choose(&issues, &set(&[]), &set(&["ACME-3"]), None)
                .chosen
                .as_deref(),
            Some("4")
        );
        assert_eq!(
            choose(&issues, &set(&[]), &set(&[]), None)
                .chosen
                .as_deref(),
            Some("3")
        );
    }

    #[test]
    fn tickets_with_no_sprint_among_sprint_tickets_are_left_out() {
        let issues = vec![t("ACME-1", Some((3, "active"))), t("ACME-2", None)];
        let s = choose(&issues, &set(&[]), &set(&[]), None);
        assert_eq!(s.keep, set(&["ACME-1"]));
        assert_eq!(s.left_out, 1);
    }

    #[test]
    fn a_read_with_no_sprint_on_any_ticket_is_unreadable_not_everything() {
        let issues = vec![t("ACME-1", None), t("ACME-2", None)];
        let s = choose(&issues, &set(&[]), &set(&[]), None);
        assert!(s.sprint_unreadable && s.keep.is_empty());
    }

    #[test]
    fn a_sprint_asked_for_by_id_is_the_whole_read() {
        let issues = vec![
            t("ACME-1", Some((3, "closed"))),
            t("ACME-2", Some((3, "closed"))),
        ];
        let s = choose(&issues, &set(&[]), &set(&[]), Some("3"));
        assert_eq!(s.keep.len(), 2);
    }

    #[test]
    fn an_empty_read_is_an_empty_sprint() {
        let s = choose(&[], &set(&[]), &set(&[]), None);
        assert!(s.keep.is_empty() && !s.sprint_unreadable);
    }

    #[test]
    fn only_the_in_progress_category_is_a_kanban_column_of_work() {
        assert!(in_progress("indeterminate"));
        assert!(!in_progress("new") && !in_progress("done"));
    }
}
