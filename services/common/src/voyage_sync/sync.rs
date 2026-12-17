//! What a change in the tracker does to a voyage's item (pure).
//!
//! - A title or description edit updates the item; the running round goes
//!   on and the next round reads the new text.
//! - A scope change (a new requirement in the text, or a changed check)
//!   becomes a proposed change, never a silent one.
//! - Status, assignee and sprint follow the tracker. Checks, order and where
//!   items run stay CoderHelm's.
//! - A description edited on both sides since the last sync becomes a
//!   `conflict` needs-you entry; under "Ask each time" every clash does.
//! - A deleted ticket follows the voyage's `on_deleted`.
//! - The `coderhelm` label added early (the item's order not met) is held:
//!   the label comes off and a comment says why.

use crate::voyage::{ConflictRule, DeletedTicket, Item, ItemState, NeedsYou, QuestionOption};

use super::plan::{self, Parts};
use super::store::Snapshot;
use super::text_hash;

/// One change a tracker reported for a ticket, read from its webhook.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Change {
    /// [`super::JIRA`] or [`super::GITHUB`].
    pub tracker: String,
    /// `ACME-517` or `acme/web#12`.
    pub key: String,
    /// The ticket's title and description now, when the event carries them.
    pub title: Option<String>,
    pub text: Option<String>,
    /// The ticket's status (name) and its category (`new`,
    /// `indeterminate`, `done`; GitHub: `open` or `closed`).
    pub status: Option<String>,
    pub assignee: Option<String>,
    pub sprint: Option<String>,
    pub deleted: bool,
    /// A label added by this event.
    pub label_added: Option<String>,
    /// Who made the change (a name or login).
    pub by: String,
    /// CoderHelm itself made the change (its own edit coming back).
    pub by_coderhelm: bool,
}

/// What to do about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// The item's title becomes this.
    Title(String),
    /// The item's brief becomes this (the next round reads it).
    Brief(String),
    /// A proposed scope change, waiting for a person's yes.
    Propose(NeedsYou),
    /// Both sides changed: a person picks.
    Conflict(NeedsYou),
    /// The tracker's status, recorded ("Sam moved ACME-523 to Done").
    Status(String),
    /// The item's assignee follows the tracker.
    Assignee(String),
    /// The sprint, recorded.
    Sprint(String),
    /// The ticket was deleted: remove the item and tell the owner (merged
    /// code stays, its rules are dropped with a log line).
    RemoveAndTell(NeedsYou),
    /// The ticket was deleted: make it again.
    Recreate,
    /// The trigger label came early: take it off and say why.
    Hold { comment: String },
    /// Nothing to do, and why (for the log).
    Nothing(&'static str),
}

/// The item's text as CoderHelm writes it into its ticket.
pub fn item_text(item: &Item) -> String {
    plan::ticket_text(item)
}

/// The snapshot after a sync: the ticket and the item agree.
pub fn snapshot_of(item: &Item, key: &str, title: &str, text: &str) -> Snapshot {
    Snapshot {
        key: key.to_string(),
        tracker_title: text_hash(title),
        tracker_text: text_hash(text),
        item_title: text_hash(&item.title),
        item_text: text_hash(&item_text(item)),
        text: text.to_string(),
        ..Snapshot::default()
    }
}

fn sentences(s: &str) -> Vec<String> {
    s.split(['\n', '.', ';', '!', '?'])
        .map(super::loose)
        .filter(|x| !x.is_empty())
        .collect()
}

/// The sentences in `new` that say something `old` doesn't: most of their
/// words are new. A reworded or shortened sentence is not new scope.
pub fn added_sentences(old: &str, new: &str) -> Vec<String> {
    let old_words: std::collections::HashSet<String> =
        super::loose(old).split(' ').map(str::to_string).collect();
    let olds = sentences(old);
    new.split(['\n', '.', ';', '!', '?'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter(|s| {
            let l = super::loose(s);
            if l.is_empty() || olds.contains(&l) {
                return false;
            }
            let words: Vec<&str> = l.split(' ').collect();
            let fresh = words.iter().filter(|w| !old_words.contains(**w)).count();
            fresh * 2 > words.len()
        })
        .map(str::to_string)
        .collect()
}

fn needs(
    kind: &str,
    item: &Item,
    title: String,
    text: String,
    actions: &[(&str, &str)],
) -> NeedsYou {
    NeedsYou {
        kind: kind.to_string(),
        item_id: item.id.clone(),
        item_key: item.key.clone(),
        item_title: item.title.clone(),
        title,
        text,
        when: "just now".into(),
        actions: actions
            .iter()
            .map(|(id, label)| QuestionOption {
                id: id.to_string(),
                label: label.to_string(),
            })
            .collect(),
        question_id: String::new(),
        waits_on: String::new(),
    }
}

fn tracker_name(t: &str) -> &'static str {
    if t == super::GITHUB {
        "GitHub"
    } else {
        "Jira"
    }
}

/// Whether an item's order lets it start now. Waiting items, drafts and
/// items with an open question are held.
pub fn hold_reason(item: &Item) -> Option<&'static str> {
    match item.state {
        ItemState::Draft => Some("it isn't made yet"),
        ItemState::Waiting => Some("it waits on other items in its plan"),
        ItemState::NeedsAnswer => Some("it waits on an answer to a question"),
        _ => None,
    }
}

/// What a tracker's change does to `item`. `last` is the snapshot of the
/// last sync (`None` before the first).
pub fn decide(
    item: &Item,
    last: Option<&Snapshot>,
    c: &Change,
    rule: ConflictRule,
    on_deleted: DeletedTicket,
    trigger_label: &str,
) -> Vec<Action> {
    let mut out = Vec::new();
    let tn = tracker_name(&c.tracker);
    if c.deleted {
        return vec![match on_deleted {
            DeletedTicket::Recreate => Action::Recreate,
            DeletedTicket::RemoveAndTell => Action::RemoveAndTell(needs(
                "ticket_deleted",
                item,
                format!("{} was deleted in {tn}", c.key),
                if item.state == ItemState::Merged {
                    "The item is out of the plan. Its merged code stays.".into()
                } else {
                    "The item is out of the plan and its order rules are dropped. Nothing merged is undone.".into()
                },
                &[("ok", "OK"), ("recreate", "Make the ticket again")],
            )),
        }];
    }
    if let Some(l) = &c.label_added {
        if !c.by_coderhelm && crate::followup_tickets::is_trigger_label(l, trigger_label) {
            if let Some(why) = hold_reason(item) {
                return vec![Action::Hold {
                    comment: format!(
                        "CoderHelm took the `{l}` label off: {why}. CoderHelm starts this item itself as soon as its order is met."
                    ),
                }];
            }
        }
    }
    if c.by_coderhelm {
        return vec![Action::Nothing("CoderHelm's own change")];
    }
    // Status, assignee and sprint: the tracker wins (under Split).
    let ask = rule == ConflictRule::AskEachTime;
    if let Some(s) = c
        .status
        .as_ref()
        .filter(|s| last.is_none_or(|l| l.status != **s))
    {
        out.push(Action::Status(s.clone()));
    }
    if let Some(a) = c.assignee.as_ref().filter(|a| **a != item.assignee) {
        let ours_changed =
            last.is_some_and(|l| !l.assignee.is_empty() && l.assignee != item.assignee);
        if ask && ours_changed {
            out.push(Action::Conflict(needs(
                "conflict",
                item,
                format!(
                    "{} was assigned in {tn} and in CoderHelm. Keep which?",
                    c.key
                ),
                format!("{tn}: {a}. CoderHelm: {}.", item.assignee),
                &[
                    ("keep_tracker", &format!("Keep {tn}'s")),
                    ("keep_coderhelm", "Keep CoderHelm's"),
                ],
            )));
        } else {
            out.push(Action::Assignee(a.clone()));
        }
    }
    if let Some(s) = c
        .sprint
        .as_ref()
        .filter(|s| last.is_none_or(|l| l.sprint != **s))
    {
        out.push(Action::Sprint(s.clone()));
    }
    // Title.
    if let Some(t) = c.title.as_ref() {
        let tracker_changed = last.is_none_or(|l| l.tracker_title != text_hash(t));
        let ours_changed = last.is_some_and(|l| l.item_title != text_hash(&item.title));
        if tracker_changed && super::loose(t) != super::loose(&item.title) {
            if ours_changed {
                out.push(Action::Conflict(needs(
                    "conflict",
                    item,
                    format!(
                        "{} was renamed in {tn} and in CoderHelm. Keep which?",
                        c.key
                    ),
                    format!("{tn}: \"{t}\". CoderHelm: \"{}\".", item.title),
                    &[
                        ("keep_tracker", &format!("Keep {tn}'s")),
                        ("keep_coderhelm", "Keep CoderHelm's"),
                    ],
                )));
            } else {
                out.push(Action::Title(t.trim().to_string()));
            }
        }
    }
    // Description.
    if let Some(text) = c.text.as_ref() {
        let tracker_changed = last.is_none_or(|l| l.tracker_text != text_hash(text));
        let ours_changed = last.is_some_and(|l| l.item_text != text_hash(&item_text(item)));
        if tracker_changed && text_hash(text) != text_hash(&item_text(item)) {
            if ours_changed {
                out.push(Action::Conflict(needs(
                    "conflict",
                    item,
                    format!("{} was edited in {tn} and in CoderHelm. Keep which?", c.key),
                    "The description changed on both sides since they last matched.".into(),
                    &[
                        ("keep_tracker", &format!("Keep {tn}'s")),
                        ("keep_coderhelm", "Keep CoderHelm's"),
                    ],
                )));
            } else {
                out.extend(text_edit(item, last, text, &c.key, tn));
            }
        }
    }
    if out.is_empty() {
        out.push(Action::Nothing("nothing CoderHelm keeps changed"));
    }
    out
}

/// A description edited only in the tracker: the brief follows, unless the
/// edit adds scope or touches the checks, which CoderHelm keeps: then it is
/// proposed.
fn text_edit(item: &Item, last: Option<&Snapshot>, text: &str, key: &str, tn: &str) -> Vec<Action> {
    let base = last
        .map(|l| l.text.clone())
        .unwrap_or_else(|| item_text(item));
    text_edit_from(item, &base, text, key, tn)
}

/// [`text_edit`] against the text last synced (`base`).
pub fn text_edit_from(item: &Item, base: &str, text: &str, key: &str, tn: &str) -> Vec<Action> {
    let now: Parts = plan::parts(text);
    let before: Parts = plan::parts(base);
    let ours: Vec<String> = item
        .done_when
        .iter()
        .map(|c| super::loose(&c.text))
        .collect();
    let theirs: Vec<String> = now.checks.iter().map(|c| super::loose(c)).collect();
    let checks_changed = !now.checks.is_empty() && theirs != ours;
    let added = added_sentences(&before.brief, &now.brief);
    let mut out = Vec::new();
    if checks_changed || !added.is_empty() {
        let mut what: Vec<String> = added.iter().map(|s| format!("\"{s}\"")).collect();
        if checks_changed {
            what.push("a change to its checks".into());
        }
        out.push(Action::Propose(needs(
            "scope_proposal",
            item,
            format!("{key} was edited in {tn}: a change to what the item does"),
            format!(
                "Proposed from {tn}: {}. It changes nothing until you say yes.",
                what.join(", ")
            ),
            &[
                ("accept", "Add it to the item"),
                ("decline", "Keep the item as it is"),
            ],
        )));
    }
    if !now.brief.is_empty()
        && super::loose(&now.brief) != super::loose(&item.brief)
        && added.is_empty()
    {
        out.push(Action::Brief(now.brief));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voyage_sync::plan::tests::item;

    fn change(title: Option<&str>, text: Option<String>) -> Change {
        Change {
            tracker: "jira".into(),
            key: "ACME-517".into(),
            title: title.map(str::to_string),
            text,
            by: "Sam Lee".into(),
            ..Change::default()
        }
    }

    fn base() -> (Item, Snapshot) {
        let mut i = item("a", "1.1", "Preselect the default address", "acme/web", &[]);
        i.key = "ACME-517".into();
        i.assignee = "Sam Lee".into();
        let text = item_text(&i);
        let s = snapshot_of(&i, "ACME-517", &i.title, &text);
        (i, s)
    }

    #[test]
    fn an_edit_in_the_tracker_updates_the_item() {
        let (i, s) = base();
        let text = item_text(&i).replace(
            "Do Preselect the default address.",
            "Preselect the shopper's default address.",
        );
        let a = decide(
            &i,
            Some(&s),
            &change(Some("Preselect the saved default address"), Some(text)),
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        assert_eq!(
            a,
            vec![
                Action::Title("Preselect the saved default address".into()),
                Action::Brief("Preselect the shopper's default address.".into()),
            ]
        );
    }

    #[test]
    fn new_scope_is_proposed_not_applied() {
        let (i, s) = base();
        let text = item_text(&i).replace(
            "Do Preselect the default address.",
            "Do Preselect the default address. Also handle PO boxes.",
        );
        let a = decide(
            &i,
            Some(&s),
            &change(None, Some(text)),
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        assert_eq!(a.len(), 1, "{a:?}");
        let Action::Propose(n) = &a[0] else {
            panic!("{a:?}")
        };
        assert_eq!(n.kind, "scope_proposal");
        assert!(n.text.contains("\"Also handle PO boxes\""), "{}", n.text);
        // A changed check is CoderHelm's: proposed too.
        let text = item_text(&i).replace(
            "Preselect the default address works",
            "Works for guests too",
        );
        let a = decide(
            &i,
            Some(&s),
            &change(None, Some(text)),
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        assert!(
            matches!(&a[0], Action::Propose(n) if n.text.contains("checks")),
            "{a:?}"
        );
    }

    #[test]
    fn a_description_edited_on_both_sides_asks() {
        let (mut i, s) = base();
        i.brief = "Preselect the default, and remember the last pick.".into();
        let text = item_text(&base().0).replace("Do Preselect", "Please preselect");
        let a = decide(
            &i,
            Some(&s),
            &change(None, Some(text)),
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        let [Action::Conflict(n)] = a.as_slice() else {
            panic!("{a:?}")
        };
        assert_eq!(n.kind, "conflict");
        assert_eq!(
            n.title,
            "ACME-517 was edited in Jira and in CoderHelm. Keep which?"
        );
    }

    #[test]
    fn status_assignee_and_sprint_follow_the_tracker() {
        let (i, s) = base();
        let c = Change {
            status: Some("In Review".into()),
            assignee: Some("Dana Ortiz".into()),
            sprint: Some("Sprint 49".into()),
            ..change(None, None)
        };
        let a = decide(
            &i,
            Some(&s),
            &c,
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        assert_eq!(
            a,
            vec![
                Action::Status("In Review".into()),
                Action::Assignee("Dana Ortiz".into()),
                Action::Sprint("Sprint 49".into()),
            ]
        );
    }

    #[test]
    fn ask_each_time_asks_on_every_clash() {
        let (mut i, mut s) = base();
        s.assignee = "Sam Lee".into();
        i.assignee = "Dana Ortiz".into(); // changed in CoderHelm since the sync
        let c = Change {
            assignee: Some("Sam Lee".into()),
            ..change(None, None)
        };
        let split = decide(
            &i,
            Some(&s),
            &c,
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        assert_eq!(split, vec![Action::Assignee("Sam Lee".into())]);
        let ask = decide(
            &i,
            Some(&s),
            &c,
            ConflictRule::AskEachTime,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        assert!(
            matches!(&ask[0], Action::Conflict(n) if n.title.contains("assigned")),
            "{ask:?}"
        );
    }

    #[test]
    fn deletions_follow_the_setting() {
        let (i, s) = base();
        let c = Change {
            deleted: true,
            ..change(None, None)
        };
        let a = decide(
            &i,
            Some(&s),
            &c,
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        assert!(matches!(&a[0], Action::RemoveAndTell(n) if n.kind == "ticket_deleted"));
        let a = decide(
            &i,
            Some(&s),
            &c,
            ConflictRule::Split,
            DeletedTicket::Recreate,
            "coderhelm",
        );
        assert_eq!(a, vec![Action::Recreate]);
    }

    #[test]
    fn an_early_label_is_held_with_a_reason() {
        let (mut i, s) = base();
        i.state = ItemState::Waiting;
        let c = Change {
            tracker: "github".into(),
            label_added: Some("coderhelm".into()),
            ..change(None, None)
        };
        let a = decide(
            &i,
            Some(&s),
            &c,
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm",
        );
        let [Action::Hold { comment }] = a.as_slice() else {
            panic!("{a:?}")
        };
        assert!(comment.contains("waits on other items"));
        // Released by CoderHelm, or the order met: not held.
        let mine = Change {
            by_coderhelm: true,
            ..c.clone()
        };
        assert!(!decide(
            &i,
            Some(&s),
            &mine,
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm"
        )
        .iter()
        .any(|a| matches!(a, Action::Hold { .. })));
        i.state = ItemState::Ready;
        assert!(!decide(
            &i,
            Some(&s),
            &c,
            ConflictRule::Split,
            DeletedTicket::RemoveAndTell,
            "coderhelm"
        )
        .iter()
        .any(|a| matches!(a, Action::Hold { .. })));
    }

    #[test]
    fn coderhelm_own_edits_come_back_as_nothing() {
        let (i, s) = base();
        let c = Change {
            by_coderhelm: true,
            ..change(Some("Other"), None)
        };
        assert_eq!(
            decide(
                &i,
                Some(&s),
                &c,
                ConflictRule::Split,
                DeletedTicket::RemoveAndTell,
                "coderhelm"
            ),
            vec![Action::Nothing("CoderHelm's own change")]
        );
    }

    #[test]
    fn added_sentences_skip_rewording() {
        assert!(added_sentences(
            "Preselect the default address.",
            "Preselect the default shipping address."
        )
        .is_empty());
        assert_eq!(
            added_sentences(
                "Preselect the default address.",
                "Preselect the default address. Also handle PO boxes."
            ),
            vec!["Also handle PO boxes".to_string()]
        );
    }
}
