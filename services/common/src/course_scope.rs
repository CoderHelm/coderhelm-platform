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
    /// The team's own sprint: what the page opens on with no sprint named.
    pub team: Option<String>,
}

impl Scope {
    /// Counts `n` more tickets in the sprint `id` of the list (the finished
    /// ones its own read adds).
    pub fn count_more(&mut self, id: &str, n: usize) {
        if let Some(o) = self.options.iter_mut().find(|o| o.id == id) {
            o.tickets += n;
        }
    }
}

/// Adds the finished tickets of `whole` (the same sprint, read by its id) that
/// `open` (its unfinished ones) lacks, and says how many. A ticket both hold
/// stays as `open` has it.
pub fn add_finished(open: &mut Vec<Value>, whole: &[Value]) -> usize {
    let have: BTreeSet<String> = open
        .iter()
        .filter_map(|i| i["key"].as_str().map(str::to_string))
        .collect();
    let before = open.len();
    open.extend(
        whole
            .iter()
            .filter(|i| i["status_category"].as_str() == Some("done"))
            .filter(|i| i["key"].as_str().is_some_and(|k| !have.contains(k)))
            .cloned(),
    );
    open.len() - before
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
        team: chosen.clone(),
        chosen,
        keep,
        options: ranked.into_iter().map(|r| r.0).collect(),
        sprint_unreadable: false,
    }
}

/// A sprint named by id reads only its own tickets, so the list of sprints is
/// the team's own read's (`team`, from `choose` with no sprint named), the same
/// whichever sprint is chosen. A chosen sprint the team's list lacks (a future
/// one) is added from its own tickets (`chosen_issues`), and the team's own
/// sprint stays marked.
pub fn with_team_list(mut chosen: Scope, team: &Scope, chosen_issues: &[Value]) -> Scope {
    let mut options = team.options.clone();
    if let Some(id) = &chosen.chosen {
        if !options.iter().any(|o| &o.id == id) {
            let found = chosen_issues.iter().find_map(sprint_of);
            options.push(SprintOption {
                id: id.clone(),
                name: found.as_ref().map(|f| f.1.clone()).unwrap_or_default(),
                state: found.map(|f| f.2).unwrap_or_default(),
                tickets: chosen_issues.len(),
                worked: 0,
            });
        }
        // The count of the chosen sprint is the read of it, never the list's.
        if let Some(o) = options.iter_mut().find(|o| &o.id == id) {
            o.tickets = chosen_issues.len();
        }
    }
    chosen.options = options;
    chosen.team = team.team.clone();
    chosen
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
    fn the_finished_tickets_join_the_open_ones_and_the_sprints_count() {
        let done = |k: &str| serde_json::json!({"key": k, "status_category": "done"});
        let mut open = vec![
            t("A-1", Some((41, "active"))),
            t("A-2", Some((41, "active"))),
        ];
        // A-2 was reopened after the sprint's own read: the open read stands.
        let n = add_finished(
            &mut open,
            &[t("A-1", Some((41, "active"))), done("A-2"), done("A-3")],
        );
        assert_eq!(n, 1);
        let keys: Vec<&str> = open.iter().filter_map(|i| i["key"].as_str()).collect();
        assert_eq!(keys, ["A-1", "A-2", "A-3"]);
        let mut scope = choose(&open[..2], &set(&[]), &set(&[]), None);
        scope.count_more("41", n);
        assert_eq!(scope.options[0].tickets, 3);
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
    fn the_list_of_sprints_is_the_same_whichever_sprint_is_chosen() {
        let team_read = vec![
            t("ACME-1", Some((3, "active"))),
            t("ACME-2", Some((3, "active"))),
            t("ACME-3", Some((4, "active"))),
        ];
        let team = choose(&team_read, &set(&["ACME-1"]), &set(&[]), None);
        assert_eq!(team.team.as_deref(), Some("3"));
        // Choosing sprint 4 reads only its tickets.
        let four = vec![t("ACME-3", Some((4, "active")))];
        let a = with_team_list(choose(&four, &set(&[]), &set(&[]), Some("4")), &team, &four);
        let b = with_team_list(choose(&[], &set(&[]), &set(&[]), None), &team, &[]);
        let ids = |s: &Scope| s.options.iter().map(|o| o.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&a), ids(&team));
        assert_eq!(a.chosen.as_deref(), Some("4"));
        assert_eq!(a.team.as_deref(), Some("3"));
        assert_eq!(b.team.as_deref(), Some("3"));
    }

    #[test]
    fn a_future_sprint_chosen_is_added_to_the_list() {
        let team_read = vec![t("ACME-1", Some((3, "active")))];
        let team = choose(&team_read, &set(&[]), &set(&[]), None);
        let five = vec![t("ACME-9", Some((5, "future")))];
        let s = with_team_list(choose(&five, &set(&[]), &set(&[]), Some("5")), &team, &five);
        assert_eq!(s.options.len(), 2);
        assert_eq!(s.team.as_deref(), Some("3"));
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
