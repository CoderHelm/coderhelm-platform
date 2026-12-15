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
        for it in covering(&o.id) {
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
}
