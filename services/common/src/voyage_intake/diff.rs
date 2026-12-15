//! A new version of a spec, read against the old one: requirements added,
//! changed and removed, and the item changes they propose. Nothing is
//! applied without a person's yes ([`apply`] takes the accepted ones only);
//! running items finish their round first.

use serde::{Deserialize, Serialize};

use super::require::overlap;
use crate::voyage::{Item, ItemState, Requirement};

/// What a proposal does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Add,
    Change,
    Remove,
}

/// One proposed change to the breakdown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    pub id: String,
    pub change: Change,
    /// The item it changes or removes; empty for an addition.
    pub item_id: String,
    /// The requirement behind it (the new one, or the removed one).
    pub requirement: String,
    /// In plain words: "Add an item for: ...", "2.3 changes: ...".
    pub text: String,
    /// The old and new quotes, for a change.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub before: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub after: String,
    /// The item is running: the change waits for its round to finish.
    #[serde(default)]
    pub after_round: bool,
}

/// The spec update read against the old version.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SpecDiff {
    pub added: Vec<Requirement>,
    /// (old, new).
    pub changed: Vec<(Requirement, Requirement)>,
    pub removed: Vec<Requirement>,
    pub proposals: Vec<Proposal>,
}

impl SpecDiff {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.changed.is_empty() && self.removed.is_empty()
    }
}

fn same_text(a: &str, b: &str) -> bool {
    let n = |s: &str| {
        s.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase()
    };
    n(a) == n(b)
}

/// Diffs the old requirements of a source against the new version's, and
/// proposes item changes for `items`. A requirement is matched by its text,
/// then by its anchor with a close subject; anything else is added or
/// removed.
pub fn spec_diff(old: &[Requirement], new: &[Requirement], items: &[Item]) -> SpecDiff {
    let mut d = SpecDiff::default();
    let mut used_new = vec![false; new.len()];
    let mut matched_old = vec![false; old.len()];
    // Unchanged: same words.
    for (i, o) in old.iter().enumerate() {
        if let Some(j) = new
            .iter()
            .enumerate()
            .position(|(j, n)| !used_new[j] && same_text(&o.text, &n.text))
        {
            used_new[j] = true;
            matched_old[i] = true;
        }
    }
    // Changed: the same place, or the same subject.
    for (i, o) in old.iter().enumerate() {
        if matched_old[i] {
            continue;
        }
        let best = new
            .iter()
            .enumerate()
            .filter(|(j, _)| !used_new[*j])
            .map(|(j, n)| {
                let s = overlap(&o.text, &n.text)
                    + if !o.anchor.is_empty() && o.anchor == n.anchor {
                        0.25
                    } else {
                        0.0
                    };
                (j, s)
            })
            .filter(|(_, s)| *s >= 0.6)
            .max_by(|a, b| a.1.total_cmp(&b.1));
        if let Some((j, _)) = best {
            used_new[j] = true;
            matched_old[i] = true;
            d.changed.push((o.clone(), new[j].clone()));
        }
    }
    for (i, o) in old.iter().enumerate() {
        if !matched_old[i] {
            d.removed.push(o.clone());
        }
    }
    for (j, n) in new.iter().enumerate() {
        if !used_new[j] {
            d.added.push(n.clone());
        }
    }

    // A change concerns merged items too (a follow-up brings them in line);
    // a removal only items not finished.
    let changing = |rid: &str| -> Vec<&Item> {
        items
            .iter()
            .filter(|i| i.state != ItemState::Dropped && i.covers.iter().any(|c| c == rid))
            .collect()
    };
    let covering = |rid: &str| -> Vec<&Item> {
        items
            .iter()
            .filter(|i| !i.state.is_finished() && i.covers.iter().any(|c| c == rid))
            .collect()
    };
    let mut n = 0;
    let mut next = || {
        n += 1;
        format!("p{n}")
    };
    for (o, nw) in &d.changed {
        for it in changing(&o.id) {
            d.proposals.push(Proposal {
                id: next(),
                change: Change::Change,
                item_id: it.id.clone(),
                requirement: nw.id.clone(),
                text: format!(
                    "{} changes: the spec now says \u{201c}{}\u{201d}",
                    it.n, nw.text
                ),
                before: o.text.clone(),
                after: nw.text.clone(),
                after_round: it.state == ItemState::Running,
            });
        }
    }
    for o in &d.removed {
        for it in covering(&o.id) {
            // An item is removed only when every requirement it covers is gone.
            let all_gone = it
                .covers
                .iter()
                .all(|c| d.removed.iter().any(|r| r.id == *c));
            d.proposals.push(Proposal {
                id: next(),
                change: if all_gone {
                    Change::Remove
                } else {
                    Change::Change
                },
                item_id: it.id.clone(),
                requirement: o.id.clone(),
                text: if all_gone {
                    format!(
                        "Remove {}: the spec no longer asks for \u{201c}{}\u{201d}",
                        it.n, o.text
                    )
                } else {
                    format!(
                        "{} changes: the spec no longer asks for \u{201c}{}\u{201d}",
                        it.n, o.text
                    )
                },
                before: o.text.clone(),
                after: String::new(),
                after_round: it.state == ItemState::Running,
            });
        }
    }
    for a in &d.added {
        d.proposals.push(Proposal {
            id: next(),
            change: Change::Add,
            item_id: String::new(),
            requirement: a.id.clone(),
            text: format!("Add an item for: \u{201c}{}\u{201d}", a.text),
            before: String::new(),
            after: a.text.clone(),
            after_round: false,
        });
    }
    // One remove per item.
    let mut seen = std::collections::BTreeSet::new();
    d.proposals
        .retain(|p| p.change != Change::Remove || seen.insert(p.item_id.clone()));
    d
}

/// What applying the accepted proposals did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Applied {
    /// Items marked dropped.
    pub dropped: Vec<String>,
    /// Items whose checks were updated.
    pub changed: Vec<String>,
    /// Requirements that need a new item (the drafter writes it).
    pub to_add: Vec<String>,
    /// Proposals waiting for a running item's round.
    pub waiting: Vec<String>,
}

/// Applies only the proposals a person said yes to (`yes` holds their ids).
/// A running item's change waits for its round.
pub fn apply(diff: &SpecDiff, yes: &[String], items: &mut [Item]) -> Applied {
    let mut out = Applied::default();
    for p in diff.proposals.iter().filter(|p| yes.contains(&p.id)) {
        if p.after_round {
            out.waiting.push(p.id.clone());
            continue;
        }
        match p.change {
            Change::Add => out.to_add.push(p.requirement.clone()),
            Change::Remove => {
                if let Some(i) = items.iter_mut().find(|i| i.id == p.item_id) {
                    i.state = ItemState::Dropped;
                    out.dropped.push(i.id.clone());
                }
            }
            Change::Change => {
                if let Some(i) = items.iter_mut().find(|i| i.id == p.item_id) {
                    for c in i.done_when.iter_mut() {
                        if !p.before.is_empty() && same_text(&c.text, &p.before) {
                            c.text = p.after.clone();
                        }
                    }
                    if p.after.is_empty() {
                        i.covers.retain(|c| *c != p.requirement);
                    } else if !i.covers.contains(&p.requirement) {
                        i.covers.push(p.requirement.clone());
                    }
                    out.changed.push(i.id.clone());
                }
            }
        }
    }
    out
}

/// What a spec update proposed on a running voyage.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Proposed {
    /// New items, in the `draft` state with origin `spec_update`: each waits
    /// for a yes (the act route's `accept_scope` or `reject_scope`).
    pub items: Vec<String>,
    /// Items the spec no longer asks for: a risk with the edit that drops
    /// them, never dropped by itself.
    pub removals: Vec<String>,
    /// One line for "scope" ("3 proposed from the spec update").
    pub line: String,
}

/// Reads a new version of one source against the old on a voyage past its
/// breakdown, and writes the proposals onto it: an added requirement becomes
/// a new item to approve; a changed one becomes a follow-up item after the
/// one it changes (running items finish their round first); a removed one
/// becomes a risk that offers to drop the item. The voyage's requirements of
/// that source become the new ones. Nothing is applied: `scope.proposal_waiting`
/// is set and the project manager shows a `scope_proposal` card.
pub fn propose(
    v: &mut crate::voyage::Voyage,
    source_id: &str,
    mut new: Vec<Requirement>,
    now: &str,
) -> Proposed {
    use crate::voyage::{Check, Dep, QuestionOption, Readiness, Risk};
    let old: Vec<Requirement> = v
        .requirements
        .iter()
        .filter(|r| r.source_id == source_id)
        .cloned()
        .collect();
    // New ids continue after the voyage's highest, so nothing collides.
    let mut next = v
        .requirements
        .iter()
        .filter_map(|r| r.id.trim_start_matches('R').parse::<u64>().ok())
        .max()
        .unwrap_or(0);
    for r in new.iter_mut() {
        // An unchanged requirement keeps its id (items cover it).
        if let Some(o) = old.iter().find(|o| same_text(&o.text, &r.text)) {
            r.id = o.id.clone();
            r.covered_by = o.covered_by.clone();
        } else {
            next += 1;
            r.id = format!("R{next}");
        }
    }
    let d = spec_diff(&old, &new, &v.items);
    let mut out = Proposed::default();
    let ms = v
        .milestones
        .iter()
        .max_by_key(|m| m.n)
        .map(|m| (m.id.clone(), m.n));
    let mut order = v
        .items
        .iter()
        .filter(|i| ms.as_ref().is_some_and(|(id, _)| *id == i.milestone_id))
        .map(|i| i.order)
        .max()
        .unwrap_or(0);
    let mut make = |title: String,
                    brief: String,
                    covers: Vec<String>,
                    repo: String,
                    deps: Vec<Dep>,
                    check: String| {
        order += 1;
        let (mid, mn) = ms.clone().unwrap_or_default();
        let mut it: crate::voyage::Item = serde_json::from_value(serde_json::json!({
            "id": ulid::Ulid::new().to_string(),
            "n": format!("{mn}.{order}"),
            "key": "",
            "milestone_id": mid,
            "title": crate::truncate_str(&title, 120),
            "repo": repo,
        }))
        .expect("an item");
        it.brief = brief;
        it.covers = covers;
        it.depends_on = deps;
        it.done_when = vec![Check {
            text: check,
            source: "spec update".into(),
            met: false,
        }];
        it.origin = "spec_update".into();
        it.added_at = now.to_string();
        it.order = order;
        it.readiness = Readiness::Ready;
        it
    };
    let default_repo = v.repos.first().cloned().unwrap_or_default();
    for p in &d.proposals {
        match p.change {
            Change::Add => {
                let it = make(
                    p.after.clone(),
                    format!("The updated spec asks for: {}", p.after),
                    vec![p.requirement.clone()],
                    default_repo.clone(),
                    Vec::new(),
                    p.after.clone(),
                );
                out.items.push(it.id.clone());
                v.items.push(it);
            }
            Change::Change => {
                let Some(target) = v.items.iter().find(|i| i.id == p.item_id).cloned() else {
                    continue;
                };
                let after = if p.after.is_empty() {
                    format!("{} no longer needs: {}", target.n, p.before)
                } else {
                    p.after.clone()
                };
                let it = make(
                    format!("Bring {} in line with the updated spec", target.title),
                    format!(
                        "The spec changed. Before: \u{201c}{}\u{201d}. Now: \u{201c}{}\u{201d}.",
                        p.before, after
                    ),
                    vec![p.requirement.clone()],
                    target.repo.clone(),
                    vec![Dep {
                        item: target.id.clone(),
                        condition: crate::course_model::Condition::Merged,
                        why: format!("It changes what {} built.", target.n),
                    }],
                    after,
                );
                out.items.push(it.id.clone());
                v.items.push(it);
            }
            Change::Remove => {
                let Some(target) = v.items.iter().find(|i| i.id == p.item_id) else {
                    continue;
                };
                out.removals.push(target.id.clone());
                v.risks.push(Risk {
                    kind: "spec_removed".into(),
                    title: format!("{} may no longer be needed", target.n),
                    text: p.text.clone(),
                    tone: "warn".into(),
                    action: Some(QuestionOption {
                        // The breakdown edit that drops it, when a person says yes.
                        id: serde_json::json!({"op": "remove", "item": target.id}).to_string(),
                        label: format!("Drop {}", target.n),
                    }),
                });
            }
        }
    }
    v.requirements.retain(|r| r.source_id != source_id);
    v.requirements.extend(new);
    let n = out.items.len() + out.removals.len();
    if n > 0 {
        out.line = format!(
            "{n} proposed from the spec update on {}",
            now.get(..10).unwrap_or(now)
        );
        v.scope.proposal_waiting = true;
        v.scope.changes.push(out.line.clone());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(id: &str, anchor: &str, text: &str) -> Requirement {
        Requirement {
            id: id.into(),
            text: text.into(),
            source_id: "s".into(),
            anchor: anchor.into(),
            covered_by: vec![],
        }
    }

    fn it(id: &str, n: &str, covers: &[&str], state: ItemState) -> Item {
        let mut i: Item = serde_json::from_value(serde_json::json!({
            "id": id, "n": n, "key": "", "milestone_id": "m", "title": n, "repo": "acme/web",
            "done_when": [{"text": "Shoppers can save up to 5 addresses."}],
        }))
        .unwrap();
        i.covers = covers.iter().map(|c| c.to_string()).collect();
        i.state = state;
        i
    }

    #[test]
    fn a_new_version_proposes_and_never_applies() {
        let old = vec![
            r("R1", "§2", "Shoppers can save up to 5 addresses."),
            r("R2", "§3", "Preselect the default address."),
            r("R3", "§4", "Copy addresses from past orders."),
        ];
        let new = vec![
            r("R1", "§2", "Shoppers can save up to 10 addresses."),
            r("R2", "§3", "Preselect the default address."),
            r("R4", "§5", "Shoppers can name an address."),
        ];
        let items = vec![
            it("a", "1.2", &["R1"], ItemState::Draft),
            it("b", "2.3", &["R2"], ItemState::Running),
            it("c", "3.3", &["R3"], ItemState::Draft),
        ];
        let d = spec_diff(&old, &new, &items);
        assert_eq!(d.changed.len(), 1);
        assert_eq!(d.changed[0].1.text, "Shoppers can save up to 10 addresses.");
        assert_eq!(d.removed.len(), 1);
        assert_eq!(d.removed[0].id, "R3");
        assert_eq!(d.added.len(), 1);
        let kinds: Vec<Change> = d.proposals.iter().map(|p| p.change).collect();
        assert_eq!(kinds, vec![Change::Change, Change::Remove, Change::Add]);
        assert!(d.proposals[1].text.starts_with("Remove 3.3"));

        // Nothing happens without a yes.
        let mut items2 = items.clone();
        let none = apply(&d, &[], &mut items2);
        assert_eq!(none, Applied::default());
        assert_eq!(items2, items);
        // With a yes for two of them.
        let yes = vec![d.proposals[0].id.clone(), d.proposals[1].id.clone()];
        let done = apply(&d, &yes, &mut items2);
        assert_eq!(done.changed, vec!["a".to_string()]);
        assert_eq!(done.dropped, vec!["c".to_string()]);
        assert_eq!(
            items2[0].done_when[0].text,
            "Shoppers can save up to 10 addresses."
        );
        assert_eq!(items2[2].state, ItemState::Dropped);
        assert!(done.to_add.is_empty());
    }

    #[test]
    fn a_running_item_finishes_its_round_first() {
        let old = vec![r("R1", "§2", "Preselect the default address.")];
        let new = vec![r(
            "R1",
            "§2",
            "Preselect the default address unless it is a PO box.",
        )];
        let mut items = vec![it("b", "2.3", &["R1"], ItemState::Running)];
        let d = spec_diff(&old, &new, &items);
        assert!(d.proposals[0].after_round);
        let a = apply(&d, &[d.proposals[0].id.clone()], &mut items);
        assert_eq!(a.waiting, vec![d.proposals[0].id.clone()]);
        assert!(a.changed.is_empty());
        assert!(spec_diff(&old, &old, &items).is_empty());
    }

    #[test]
    fn a_spec_update_on_a_running_voyage_waits_for_a_yes() {
        let mut v: crate::voyage::Voyage = serde_json::from_value(serde_json::json!({
            "id": "v1", "title": "t", "state": "running", "owner": "o", "owner_name": "o",
            "repos": ["acme/web"], "settings": {}, "created_at": "2026-12-01T00:00:00Z",
            "milestones": [{"id": "m1", "n": 1, "title": "One"}],
        }))
        .unwrap();
        v.requirements = vec![
            r("R1", "§2", "Shoppers can save up to 5 addresses."),
            r("R2", "§3", "Preselect the default address."),
            r("R3", "§4", "Copy addresses from past orders."),
        ];
        let mut a = it("a", "1.1", &["R1"], ItemState::Merged);
        a.milestone_id = "m1".into();
        let mut c = it("c", "1.2", &["R3"], ItemState::Waiting);
        c.milestone_id = "m1".into();
        let mut b = it("b", "1.3", &["R2"], ItemState::Running);
        b.milestone_id = "m1".into();
        v.items = vec![a, b, c];
        let new = vec![
            r("x1", "§2", "Shoppers can save up to 10 addresses."),
            r("x2", "§3", "Preselect the default address."),
            r("x3", "§5", "Shoppers can name an address."),
        ];
        let before = v.items.len();
        let p = propose(&mut v, "s", new, "2026-12-14T09:00:00Z");
        assert_eq!(p.items.len(), 2);
        assert_eq!(p.removals, vec!["c".to_string()]);
        assert_eq!(v.items.len(), before + 2);
        // Proposed items wait as drafts from the spec update; nothing else moved.
        for id in &p.items {
            let i = v.items.iter().find(|i| i.id == *id).unwrap();
            assert_eq!(i.state, ItemState::Draft);
            assert_eq!(i.origin, "spec_update");
        }
        assert_eq!(
            v.items.iter().find(|i| i.id == "c").unwrap().state,
            ItemState::Waiting
        );
        let follow = v
            .items
            .iter()
            .find(|i| i.title.contains("in line with"))
            .unwrap();
        assert_eq!(follow.depends_on[0].item, "a");
        assert!(v.scope.proposal_waiting);
        assert_eq!(v.scope.changes.len(), 1);
        let risk = v.risks.iter().find(|r| r.kind == "spec_removed").unwrap();
        assert!(risk.action.as_ref().unwrap().id.contains("\"remove\""));
        // The unchanged requirement kept its id; new ones continue after R3.
        let ids: Vec<&str> = v.requirements.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, vec!["R4", "R2", "R5"]);
    }
}
