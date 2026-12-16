//! What Create makes, worked out before anything is asked of a tracker
//! (pure): which ticket each item gets and where, the order links, the
//! sentence above the Create button, the text each ticket carries, and the
//! warnings (public repositories, titles that exist already).

use std::collections::{BTreeMap, BTreeSet};

use crate::voyage::{Item, ItemState, Tracker, Voyage};

use super::{GITHUB, JIRA};

/// One ticket to make: an item in a tracker, in a Jira project or a repo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub item_id: String,
    /// [`JIRA`] or [`GITHUB`].
    pub tracker: &'static str,
    /// The Jira project key, or the repository (`acme/web`).
    pub place: String,
}

/// The items Create covers: `only` when given (a retry of the ones that
/// failed), else every item not dropped. Merged items only when
/// `include_merged` (switching trackers "for the record").
pub fn included<'a>(v: &'a Voyage, only: &[String], include_merged: bool) -> Vec<&'a Item> {
    v.items
        .iter()
        .filter(|i| only.is_empty() || only.iter().any(|o| o == &i.id))
        .filter(|i| i.state != ItemState::Dropped)
        .filter(|i| include_merged || i.state != ItemState::Merged)
        .collect()
}

/// Where an item's GitHub issue lives: its own repository when it shares
/// the parent's owner (sub-issues may cross repositories of one owner),
/// else the parent's repository.
pub fn issue_repo(item: &Item, t: &Tracker) -> Option<String> {
    let parent = t
        .github_repo
        .as_deref()
        .map(|r| r.trim().to_ascii_lowercase());
    let own = Some(item.repo.trim().to_ascii_lowercase()).filter(|r| r.contains('/'));
    match (own, parent) {
        (Some(o), Some(p)) if o.split('/').next() == p.split('/').next() => Some(o),
        (_, Some(p)) => Some(p),
        (Some(o), None) => Some(o),
        (None, None) => None,
    }
}

/// The tickets to make for `items`, item by item, Jira before GitHub.
pub fn targets(v: &Voyage, items: &[&Item]) -> Vec<Target> {
    let mut out = Vec::new();
    for i in items {
        let t = i.tracker(&v.settings);
        if t.jira {
            if let Some(p) = t.jira_project.as_deref().filter(|p| !p.trim().is_empty()) {
                out.push(Target {
                    item_id: i.id.clone(),
                    tracker: JIRA,
                    place: p.trim().to_ascii_uppercase(),
                });
            }
        }
        if t.github {
            if let Some(r) = issue_repo(i, t) {
                out.push(Target {
                    item_id: i.id.clone(),
                    tracker: GITHUB,
                    place: r,
                });
            }
        }
    }
    out
}

/// The order links for one tracker: `(blocker item, blocked item)` for every
/// dependency whose two items both get a ticket there.
pub fn order_links(targets: &[Target], v: &Voyage, tracker: &str) -> Vec<(String, String)> {
    let have: BTreeSet<&str> = targets
        .iter()
        .filter(|t| t.tracker == tracker)
        .map(|t| t.item_id.as_str())
        .collect();
    let mut out = Vec::new();
    for i in &v.items {
        if !have.contains(i.id.as_str()) {
            continue;
        }
        for d in &i.depends_on {
            if have.contains(d.item.as_str()) && d.item != i.id {
                out.push((d.item.clone(), i.id.clone()));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn places(targets: &[Target], tracker: &str) -> Vec<String> {
    let set: BTreeSet<&str> = targets
        .iter()
        .filter(|t| t.tracker == tracker)
        .map(|t| t.place.as_str())
        .collect();
    set.into_iter().map(str::to_string).collect()
}

fn and_list(xs: &[String]) -> String {
    match xs {
        [] => String::new(),
        [a] => a.clone(),
        [a, b] => format!("{a} and {b}"),
        _ => format!("{} and {}", xs[..xs.len() - 1].join(", "), xs[xs.len() - 1]),
    }
}

/// The sentence above Create: "12 items become an epic and 12 stories in
/// ACME, with 14 "blocks" links for the order."
pub fn summary(v: &Voyage, items: usize, targets: &[Target], issue_type: &str) -> String {
    let jira = targets.iter().filter(|t| t.tracker == JIRA).count();
    let github = targets.iter().filter(|t| t.tracker == GITHUB).count();
    let mut parts = Vec::new();
    if jira > 0 {
        let epic = if v.settings.tracker.jira_epic.is_some() {
            "stories under the epic"
        } else {
            "an epic and"
        };
        let links = order_links(targets, v, JIRA).len();
        let ty = issue_type.trim().to_lowercase();
        let ty = if ty.is_empty() {
            "story".to_string()
        } else {
            ty
        };
        let tys = if ty.ends_with('y') && !ty.ends_with("ey") {
            format!("{}ies", &ty[..ty.len() - 1])
        } else {
            format!("{ty}s")
        };
        let what = if epic.starts_with("stories") {
            format!("{} under the epic", plural(jira, &ty, &tys))
        } else {
            format!("an epic and {}", plural(jira, &ty, &tys))
        };
        let mut s = format!("{what} in {}", and_list(&places(targets, JIRA)));
        if links > 0 {
            s.push_str(&format!(
                ", with {} for the order",
                plural(links, "\"blocks\" link", "\"blocks\" links")
            ));
        }
        parts.push(s);
    }
    if github > 0 {
        let parent = if v.settings.tracker.github_parent.is_some() {
            format!(
                "{} under the parent issue",
                plural(github, "sub-issue", "sub-issues")
            )
        } else {
            format!(
                "a parent issue and {}",
                plural(github, "sub-issue", "sub-issues")
            )
        };
        let links = order_links(targets, v, GITHUB).len();
        let mut s = format!("{parent} in {}", and_list(&places(targets, GITHUB)));
        if links > 0 {
            s.push_str(&format!(
                ", with {} for the order",
                plural(links, "\"blocked by\" link", "\"blocked by\" links")
            ));
        }
        parts.push(s);
    }
    let lead = plural(items, "item becomes", "items become");
    if parts.is_empty() {
        let n = plural(items, "item stays", "items stay");
        return format!("{n} in CoderHelm only, with CoderHelm keys.");
    }
    let kept = items.saturating_sub(
        targets
            .iter()
            .map(|t| t.item_id.as_str())
            .collect::<BTreeSet<_>>()
            .len(),
    );
    let mut s = format!("{lead} {}.", parts.join("; and "));
    if kept > 0 {
        s.push_str(&format!(
            " {} in CoderHelm only.",
            plural(kept, "stays", "stay")
        ));
    }
    s
}

/// The heading CoderHelm writes above the item's checks in a ticket.
pub const DONE_WHEN: &str = "Done when";
/// The heading above what the item leaves to its neighbours.
pub const NOT_IN_ITEM: &str = "Not in this item";
/// The last line of every ticket CoderHelm makes.
pub const FOOTER: &str =
    "Made by CoderHelm. Its order, checks and where it runs are kept in CoderHelm.";

/// The text of an item's ticket: the brief, the checks and what neighbours
/// do. Never the word "voyage" (in Jira the epic is just an epic).
pub fn ticket_text(item: &Item) -> String {
    let mut s = item.brief.trim().to_string();
    if !item.done_when.is_empty() {
        s.push_str(&format!("\n\n{DONE_WHEN}:\n"));
        for c in &item.done_when {
            s.push_str(&format!("- {}\n", c.text.trim()));
        }
        s = s.trim_end().to_string();
    }
    if !item.not_in_item.trim().is_empty() {
        s.push_str(&format!("\n\n{NOT_IN_ITEM}: {}", item.not_in_item.trim()));
    }
    s.push_str(&format!("\n\n{FOOTER}"));
    s.trim().to_string()
}

/// A GitHub issue's body: the ticket text and the hidden marker line.
pub fn github_body(item: &Item, marker: &str) -> String {
    format!("{}\n\n<!-- {marker} -->", ticket_text(item))
}

/// The parts of a ticket's text CoderHelm wrote: the brief, the check
/// lines, and what neighbours do. Text a person added in the tracker stays
/// in the brief part (or the checks part, when they added a check).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Parts {
    pub brief: String,
    pub checks: Vec<String>,
    pub not_in_item: String,
}

/// Reads a ticket's text back into its parts.
pub fn parts(text: &str) -> Parts {
    let mut p = Parts::default();
    let mut at = 0; // 0 brief, 1 checks
    let mut brief = Vec::new();
    for line in text.lines() {
        let t = line.trim();
        if t.starts_with("<!--") || t == FOOTER {
            continue;
        }
        let low = t.to_ascii_lowercase();
        if low.starts_with(&DONE_WHEN.to_ascii_lowercase()) && t.ends_with(':') {
            at = 1;
            continue;
        }
        if let Some(rest) = t.strip_prefix(&format!("{NOT_IN_ITEM}:")) {
            p.not_in_item = rest.trim().to_string();
            at = 2;
            continue;
        }
        match at {
            1 if t.starts_with("- ") || t.starts_with("* ") => {
                p.checks.push(t[2..].trim().to_string())
            }
            1 if t.is_empty() => {}
            1 => {
                // Not a list line: the checks ended.
                at = 0;
                brief.push(line.to_string());
            }
            2 if !t.is_empty() => {
                p.not_in_item.push(' ');
                p.not_in_item.push_str(t);
            }
            2 => at = 0,
            _ => brief.push(line.to_string()),
        }
    }
    p.brief = brief.join("\n").trim().to_string();
    p
}

/// "These 12 issues will be public in acme/web.", per public repository.
pub fn public_warnings(targets: &[Target], private: &BTreeMap<String, bool>) -> Vec<String> {
    let mut per: BTreeMap<&str, usize> = BTreeMap::new();
    for t in targets.iter().filter(|t| t.tracker == GITHUB) {
        *per.entry(t.place.as_str()).or_default() += 1;
    }
    per.into_iter()
        .filter(|(r, _)| private.get(*r) == Some(&false))
        .map(|(r, n)| {
            if n == 1 {
                format!("This issue will be public in {r}.")
            } else {
                format!("These {n} issues will be public in {r}.")
            }
        })
        .collect()
}

/// Items whose title a ticket in the tracker already has: `(item id, key)`.
pub fn same_titles(items: &[&Item], found: &[(String, String)]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for i in items {
        let t = super::loose(&i.title);
        if let Some((k, _)) = found.iter().find(|(_, title)| super::loose(title) == t) {
            out.push((i.id.clone(), k.clone()));
        }
    }
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::voyage::{Check, Dep, Settings};
    use serde_json::json;

    pub fn item(id: &str, n: &str, title: &str, repo: &str, deps: &[&str]) -> Item {
        let mut i: Item = serde_json::from_value(json!({
            "id": id, "n": n, "key": format!("HELM-{}", n.replace('.', "")), "milestone_id": "m1",
            "title": title, "repo": repo, "state": "draft",
        }))
        .unwrap();
        i.brief = format!("Do {title}.");
        i.done_when = vec![Check {
            text: format!("{title} works"),
            source: String::new(),
            met: false,
        }];
        i.depends_on = deps
            .iter()
            .map(|d| Dep {
                item: d.to_string(),
                condition: crate::course_model::Condition::Merged,
                why: String::new(),
            })
            .collect();
        i
    }

    pub fn voyage(items: Vec<Item>, tracker: Tracker) -> Voyage {
        let mut v: Voyage = serde_json::from_value(json!({
            "id": "v1", "title": "Saved addresses at checkout", "state": "breakdown",
            "owner": "USER#dana", "owner_name": "Dana Ortiz", "settings": {}, "created_at": "2026-12-07T14:02:11Z",
        }))
        .unwrap();
        v.settings = Settings {
            tracker,
            ..Settings::default()
        };
        v.items = items;
        v
    }

    fn jira() -> Tracker {
        Tracker {
            jira: true,
            jira_project: Some("acme".into()),
            ..Tracker::default()
        }
    }

    #[test]
    fn targets_follow_the_voyage_and_each_item() {
        let mut docs = item("c", "3.5", "Help article", "acme/web", &[]);
        docs.tracker = Some(Tracker::default()); // kept in CoderHelm only
        let mut other = item("d", "3.6", "Ops runbook", "acme/web", &[]);
        other.tracker = Some(Tracker {
            jira: true,
            jira_project: Some("DOCS".into()),
            ..Tracker::default()
        });
        let v = voyage(
            vec![
                item("a", "1.1", "Table", "acme/api", &[]),
                item("b", "1.2", "API", "acme/api", &["a"]),
                docs,
                other,
            ],
            jira(),
        );
        let items = included(&v, &[], false);
        let t = targets(&v, &items);
        let got: Vec<(&str, &str)> = t
            .iter()
            .map(|t| (t.item_id.as_str(), t.place.as_str()))
            .collect();
        assert_eq!(got, vec![("a", "ACME"), ("b", "ACME"), ("d", "DOCS")]);
        assert_eq!(order_links(&t, &v, JIRA), vec![("a".into(), "b".into())]);
        assert_eq!(
            summary(&v, items.len(), &t, "Story"),
            "4 items become an epic and 3 stories in ACME and DOCS, with 1 \"blocks\" link for the order. 1 stays in CoderHelm only."
        );
    }

    #[test]
    fn summary_for_github_both_and_neither() {
        let gh = Tracker {
            github: true,
            github_repo: Some("acme/web".into()),
            ..Tracker::default()
        };
        let v = voyage(
            vec![
                item("a", "1.1", "Table", "acme/api", &[]),
                item("b", "1.2", "Pick", "other/x", &["a"]),
            ],
            gh.clone(),
        );
        let items = included(&v, &[], false);
        let t = targets(&v, &items);
        // Same owner: its own repo; another owner: the parent's repo.
        assert_eq!(t[0].place, "acme/api");
        assert_eq!(t[1].place, "acme/web");
        assert_eq!(
            summary(&v, 2, &t, ""),
            "2 items become a parent issue and 2 sub-issues in acme/api and acme/web, with 1 \"blocked by\" link for the order."
        );
        let both = Tracker {
            jira: true,
            jira_project: Some("ACME".into()),
            ..gh
        };
        let v = voyage(vec![item("a", "1.1", "Table", "acme/web", &[])], both);
        let t = targets(&v, &included(&v, &[], false));
        assert_eq!(t.len(), 2);
        assert_eq!(
            summary(&v, 1, &t, "Story"),
            "1 item becomes an epic and 1 story in ACME; and a parent issue and 1 sub-issue in acme/web."
        );
        let v = voyage(
            vec![item("a", "1.1", "Table", "acme/web", &[])],
            Tracker::default(),
        );
        let t = targets(&v, &included(&v, &[], false));
        assert!(t.is_empty());
        assert_eq!(
            summary(&v, 1, &t, ""),
            "1 item stays in CoderHelm only, with CoderHelm keys."
        );
    }

    #[test]
    fn retries_and_merged_items() {
        let mut m = item("a", "1.1", "Table", "acme/api", &[]);
        m.state = ItemState::Merged;
        let mut d = item("b", "1.2", "API", "acme/api", &[]);
        d.state = ItemState::Dropped;
        let v = voyage(
            vec![m, d, item("c", "1.3", "Pick", "acme/web", &[])],
            jira(),
        );
        assert_eq!(included(&v, &[], false).len(), 1);
        assert_eq!(included(&v, &[], true).len(), 2);
        assert_eq!(included(&v, &["c".into()], true).len(), 1);
    }

    #[test]
    fn ticket_text_reads_back_into_its_parts() {
        let mut i = item("a", "1.1", "Table", "acme/api", &[]);
        i.not_in_item = "Saving a new address (2.2).".into();
        let text = github_body(&i, "ch-item-0123456789ab");
        assert!(!text.to_lowercase().contains("voyage"));
        let p = parts(&text);
        assert_eq!(p.brief, "Do Table.");
        assert_eq!(p.checks, vec!["Table works".to_string()]);
        assert_eq!(p.not_in_item, "Saving a new address (2.2).");
        let edited = text.replace("Do Table.", "Do Table.\nAlso handle PO boxes.");
        assert_eq!(parts(&edited).brief, "Do Table.\nAlso handle PO boxes.");
    }

    #[test]
    fn public_repos_are_warned_about() {
        let t: Vec<Target> = (0..12)
            .map(|n| Target {
                item_id: n.to_string(),
                tracker: GITHUB,
                place: "acme/web".into(),
            })
            .chain([Target {
                item_id: "x".into(),
                tracker: GITHUB,
                place: "acme/api".into(),
            }])
            .collect();
        let private = BTreeMap::from([
            ("acme/web".to_string(), false),
            ("acme/api".to_string(), true),
        ]);
        assert_eq!(
            public_warnings(&t, &private),
            vec!["These 12 issues will be public in acme/web."]
        );
    }

    #[test]
    fn same_titles_are_found_loosely() {
        let a = item("a", "1.1", "Addresses API: list, add", "acme/api", &[]);
        let b = item("b", "1.2", "Pick an address", "acme/web", &[]);
        let found = vec![(
            "ACME-498".to_string(),
            "addresses api  list add".to_string(),
        )];
        assert_eq!(
            same_titles(&[&a, &b], &found),
            vec![("a".to_string(), "ACME-498".to_string())]
        );
    }
}
