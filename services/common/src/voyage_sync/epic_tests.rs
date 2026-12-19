//! Every edge case of the epic sync, as decisions (no stores, no Jira).

use super::*;
use crate::voyage::{ConflictRule, Milestone, Tracker, VoyageState};
use serde_json::json;

const SITE: &str = "https://acme.atlassian.net";
const NOW: &str = "2026-12-16T14:05:00Z";
const EPIC: &str = "ACME-511";

fn kid(key: &str, summary: &str, rank: &str) -> Child {
    Child {
        key: key.into(),
        summary: summary.into(),
        description: format!("{summary}, for signed-in shoppers."),
        status: "To Do".into(),
        category: "new".into(),
        issue_type: "Story".into(),
        parent: EPIC.into(),
        rank: rank.into(),
        ..Child::default()
    }
}

fn epic_info() -> EpicInfo {
    EpicInfo {
        key: EPIC.into(),
        summary: "Saved addresses at checkout".into(),
        status: "In Progress".into(),
        category: "indeterminate".into(),
        project: "ACME".into(),
        style: "next-gen".into(),
        archived: false,
    }
}

fn view(children: Vec<Child>) -> EpicView {
    EpicView {
        epic: epic_info(),
        children,
        ..EpicView::default()
    }
}

fn blank(state: VoyageState) -> Voyage {
    let mut v = super::super::plan::tests::voyage(
        vec![],
        Tracker {
            jira: true,
            jira_project: Some("ACME".into()),
            jira_epic: Some(EPIC.into()),
            ..Tracker::default()
        },
    );
    v.state = state;
    v.repos = vec!["acme/web".into()];
    v.milestones = vec![serde_json::from_value::<Milestone>(json!({
        "id": "m1", "n": 1, "title": "Saved addresses", "state": "running"
    }))
    .unwrap_or_else(|_| {
        serde_json::from_value(json!({ "id": "m1", "title": "Saved addresses" })).unwrap()
    })];
    v
}

/// The outcome written to the voyage: items replaced or added, the sync
/// state and title taken, snapshots merged.
fn written(v: &mut Voyage, snaps: &mut BTreeMap<String, Snapshot>, o: &Outcome) {
    for i in &o.items {
        match v.items.iter_mut().find(|x| x.id == i.id) {
            Some(x) => *x = i.clone(),
            None => v.items.push(i.clone()),
        }
    }
    for (k, s) in &o.snaps {
        snaps.insert(k.clone(), s.clone());
    }
    v.sync = o.sync.clone();
    if let Some(t) = &o.title {
        v.title = t.clone();
    }
}

fn src(by: &str) -> Source {
    Source {
        by: by.into(),
        trigger: "webhook".into(),
    }
}

/// A running voyage linked to the epic with three children: 512 blocks 513.
fn linked() -> (Voyage, BTreeMap<String, Snapshot>) {
    let mut v = blank(VoyageState::Running);
    let mut snaps = BTreeMap::new();
    let mut b = kid("ACME-513", "Preselect the default address", "0|i0002:");
    b.blocked_by = vec!["ACME-512".into()];
    let kids = vec![
        kid("ACME-512", "Saved addresses API", "0|i0001:"),
        b,
        kid("ACME-514", "Remember the last pick", "0|i0003:"),
    ];
    let o = decide(&v, &view(kids), &snaps, &src(""), true, SITE, NOW);
    written(&mut v, &mut snaps, &o);
    (v, snaps)
}

fn item<'a>(v: &'a Voyage, key: &str) -> &'a Item {
    v.items
        .iter()
        .find(|i| i.ticket.as_ref().is_some_and(|t| t.key == key))
        .unwrap()
}

fn children_now(v: &Voyage) -> Vec<Child> {
    let mut b = kid("ACME-513", "Preselect the default address", "0|i0002:");
    b.blocked_by = vec!["ACME-512".into()];
    let _ = v;
    vec![
        kid("ACME-512", "Saved addresses API", "0|i0001:"),
        b,
        kid("ACME-514", "Remember the last pick", "0|i0003:"),
    ]
}

fn with(mut kids: Vec<Child>, key: &str, f: impl FnOnce(&mut Child)) -> Vec<Child> {
    f(kids.iter_mut().find(|c| c.key == key).unwrap());
    kids
}

fn set_state(v: &mut Voyage, key: &str, s: ItemState) {
    let id = item(v, key).id.clone();
    v.items.iter_mut().find(|i| i.id == id).unwrap().state = s;
}

// ── Linking and the first read ─────────────────────────────────────────────

#[test]
fn linking_imports_children_in_rank_order_with_links_status_people_and_points() {
    let v = blank(VoyageState::Breakdown);
    let mut a = kid("ACME-520", "Addresses table", "0|i0005:");
    a.points = Some(1.0);
    a.assignee = "Sam Lee".into();
    let mut b = kid("ACME-518", "Addresses API", "0|i0007:");
    b.blocked_by = vec!["ACME-520".into()];
    b.points = Some(8.0);
    let mut done = kid("ACME-517", "Spike: address formats", "0|i0001:");
    done.category = "done".into();
    done.status = "Done".into();
    done.resolution = "Done".into();
    let mut wont = kid("ACME-516", "Old address book", "0|i0002:");
    wont.category = "done".into();
    wont.status = "Closed".into();
    wont.resolution = "Won't Do".into();
    let o = decide(
        &v,
        &view(vec![a, b, done, wont]),
        &BTreeMap::new(),
        &src(""),
        true,
        SITE,
        NOW,
    );
    assert_eq!(
        o.items.len(),
        3,
        "a won't-do child isn't imported: {:?}",
        o.items
    );
    let by = |k: &str| o.items.iter().find(|i| i.key == k).unwrap();
    assert_eq!(by("ACME-520").assignee, "Sam Lee");
    assert_eq!(by("ACME-520").size, Size::Small);
    assert_eq!(by("ACME-518").size, Size::Large);
    assert_eq!(by("ACME-517").state, ItemState::Merged);
    assert_eq!(by("ACME-517").status_line, DONE_IN_JIRA);
    assert_eq!(by("ACME-520").state, ItemState::Waiting);
    assert!(by("ACME-520").ticket.as_ref().unwrap().linked);
    assert_eq!(by("ACME-520").origin, "jira");
    // Rank: 517 first, then 520, then 518.
    let mut ordered: Vec<&Item> = o.items.iter().collect();
    ordered.sort_by_key(|i| i.order);
    assert_eq!(
        ordered.iter().map(|i| i.key.as_str()).collect::<Vec<_>>(),
        vec!["ACME-517", "ACME-520", "ACME-518"]
    );
    // "520 blocks 518" became an order rule.
    assert_eq!(by("ACME-518").depends_on[0].item, by("ACME-520").id);
    assert_eq!(o.sync.children, 4);
    assert_eq!(o.sync.mode, "two_way");
    assert_eq!(o.sync.status, "in_sync");
    assert_eq!(o.sync.last_synced_at, NOW);
    assert_eq!(
        o.sync.parent_url,
        "https://acme.atlassian.net/browse/ACME-511"
    );
    assert!(o.needs.is_empty(), "linking proposes nothing");
}

#[test]
fn a_read_with_nothing_new_changes_nothing() {
    let (v, snaps) = linked();
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src(""),
        false,
        SITE,
        NOW,
    );
    assert!(o.items.is_empty(), "{:?}", o.items);
    assert!(o.writes.is_empty());
    assert!(o.needs.is_empty());
    assert!(o.decisions.is_empty(), "{:?}", o.decisions);
}

// ── Changes in Jira ────────────────────────────────────────────────────────

#[test]
fn a_child_added_while_the_voyage_runs_is_proposed() {
    let (v, snaps) = linked();
    let mut kids = children_now(&v);
    kids.push(kid("ACME-530", "Addresses on the receipt", "0|i0004:"));
    let o = decide(&v, &view(kids), &snaps, &src("Sam Lee"), false, SITE, NOW);
    let n = o.items.iter().find(|i| i.key == "ACME-530").unwrap();
    assert_eq!(n.state, ItemState::Draft);
    let card = o.needs.iter().find(|n| n.kind == "scope_proposal").unwrap();
    assert_eq!(card.actions[0].id, "accept_scope");
    assert!(card.text.contains("Sam Lee in Jira added"));
    assert!(o.decisions[0].0.contains("proposed"));
}

#[test]
fn a_child_taken_out_or_moved_to_another_epic_leaves_the_voyage() {
    let (v, snaps) = linked();
    let kids: Vec<Child> = children_now(&v)
        .into_iter()
        .filter(|c| c.key != "ACME-514")
        .collect();
    let mut vw = view(kids.clone());
    vw.gone = vec![Gone {
        key: "ACME-514".into(),
        parent: "ACME-600".into(),
        ..Gone::default()
    }];
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    let it = o.items.iter().find(|i| i.key == "ACME-514").unwrap();
    assert_eq!(it.state, ItemState::Dropped);
    assert!(it.status_line.contains("moved to the epic ACME-600"));
    // Taken out with no new epic.
    vw.gone[0].parent = String::new();
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    assert!(o
        .decisions
        .iter()
        .any(|d| d.0.contains("taken out of the epic ACME-511")));
    // An event naming a new parent says the same without a whole read.
    let mut moved = kid("ACME-514", "Remember the last pick", "");
    moved.parent = "ACME-600".into();
    let ev = EpicView {
        epic: EpicInfo {
            key: EPIC.into(),
            ..EpicInfo::default()
        },
        children: vec![moved],
        partial: true,
        ..EpicView::default()
    };
    let o = decide(&v, &ev, &snaps, &src("Sam Lee"), false, SITE, NOW);
    assert_eq!(o.items[0].state, ItemState::Dropped);
}

#[test]
fn a_running_child_that_leaves_the_epic_keeps_running_until_a_person_says() {
    let (mut v, snaps) = linked();
    set_state(&mut v, "ACME-512", ItemState::Running);
    let mut vw = view(
        children_now(&v)
            .into_iter()
            .filter(|c| c.key != "ACME-512")
            .collect(),
    );
    vw.gone = vec![Gone {
        key: "ACME-512".into(),
        parent: "ACME-600".into(),
        ..Gone::default()
    }];
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    assert!(
        o.items.iter().all(|i| i.key != "ACME-512"),
        "the running item isn't touched"
    );
    let c = o.sync.conflicts.iter().find(|c| c.field == "epic").unwrap();
    assert_eq!(c.kept, "coderhelm");
    assert!(o
        .needs
        .iter()
        .any(|n| n.title.contains("while CoderHelm works on it")));
}

#[test]
fn a_summary_edit_follows_jira_and_a_description_edit_waits_while_running() {
    let (mut v, snaps) = linked();
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.summary = "Remember the shopper's last pick".into()
    });
    let o = decide(&v, &view(kids), &snaps, &src("Sam Lee"), false, SITE, NOW);
    assert_eq!(o.items[0].title, "Remember the shopper's last pick");
    assert!(o.decisions[0]
        .0
        .starts_with("Sam Lee in Jira renamed ACME-514"));

    set_state(&mut v, "ACME-514", ItemState::Running);
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.description = "Remember the last pick across devices.".into()
    });
    let o = decide(&v, &view(kids), &snaps, &src("Sam Lee"), false, SITE, NOW);
    assert!(o.items.is_empty(), "a running item's text isn't changed");
    let c = o
        .sync
        .conflicts
        .iter()
        .find(|c| c.field == "description")
        .unwrap();
    assert_eq!(c.kept, "", "it waits for a person");
    assert_eq!(o.sync.status, "conflict");
    assert!(o
        .needs
        .iter()
        .any(|n| n.title == "ACME-514 was edited in Jira while it runs"));
}

#[test]
fn added_scope_in_a_description_is_proposed_not_applied() {
    let (v, snaps) = linked();
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.description =
            "Remember the last pick, for signed-in shoppers. Also sync it to the mobile app.".into()
    });
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    assert!(o
        .needs
        .iter()
        .any(|n| n.kind == "scope_proposal" && n.text.contains("mobile app")));
}

#[test]
fn status_moved_by_hand_in_jira() {
    let (mut v, snaps) = linked();
    // Done, not running: the item is done without a CoderHelm PR.
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.category = "done".into();
        c.status = "Done".into();
        c.resolution = "Done".into();
    });
    let o = decide(
        &v,
        &view(kids.clone()),
        &snaps,
        &src("Sam Lee"),
        false,
        SITE,
        NOW,
    );
    assert_eq!(o.items[0].state, ItemState::Merged);
    assert_eq!(o.items[0].status_line, DONE_IN_JIRA);
    // Won't do: dropped.
    let wont = with(children_now(&v), "ACME-514", |c| {
        c.category = "done".into();
        c.status = "Closed".into();
        c.resolution = "Won't Do".into();
    });
    let o2 = decide(&v, &view(wont), &snaps, &src(""), false, SITE, NOW);
    assert_eq!(o2.items[0].state, ItemState::Dropped);
    // Done while running: the run goes on, the clash is shown.
    set_state(&mut v, "ACME-514", ItemState::InReview);
    let o3 = decide(&v, &view(kids.clone()), &snaps, &src(""), false, SITE, NOW);
    assert!(o3.items.is_empty());
    assert_eq!(o3.sync.conflicts[0].field, "status");
    assert_eq!(o3.sync.conflicts[0].kept, "coderhelm");
    // Reopened after Jira closed it: back in the plan.
    set_state(&mut v, "ACME-514", ItemState::Waiting);
    let mut v2 = v.clone();
    let mut s2 = snaps.clone();
    written(&mut v2, &mut s2, &o);
    let o4 = decide(
        &v2,
        &view(children_now(&v2)),
        &s2,
        &src(""),
        false,
        SITE,
        NOW,
    );
    assert_eq!(o4.items[0].state, ItemState::Waiting);
    // Reopened after CoderHelm merged it: shown, kept merged.
    let id = item(&v2, "ACME-514").id.clone();
    let it = v2.items.iter_mut().find(|i| i.id == id).unwrap();
    it.status_line.clear();
    it.pr_url = "https://github.com/acme/web/pull/846".into();
    let o5 = decide(
        &v2,
        &view(children_now(&v2)),
        &s2,
        &src(""),
        false,
        SITE,
        NOW,
    );
    assert!(o5.items.is_empty());
    assert!(o5.needs.iter().any(|n| n
        .title
        .contains("reopened in Jira after its pull request merged")));
}

#[test]
fn a_reassignment_in_jira_clears_the_old_answer() {
    let (mut v, snaps) = linked();
    let id = item(&v, "ACME-512").id.clone();
    {
        let it = v.items.iter_mut().find(|i| i.id == id).unwrap();
        it.assignee = String::new();
        it.accept = crate::voyage::Accept::Accepted;
        it.accept_print = "5f1c2a9e0b7d3c44".into();
        it.assignee_id = "USER#dana".into();
    }
    let kids = with(children_now(&v), "ACME-512", |c| {
        c.assignee = "Priya Shah".into()
    });
    let o = decide(&v, &view(kids), &snaps, &src("Sam Lee"), false, SITE, NOW);
    let it = &o.items[0];
    assert_eq!(it.assignee, "Priya Shah");
    assert_eq!(it.accept, crate::voyage::Accept::None);
    assert!(it.accept_print.is_empty() && it.assignee_id.is_empty());
}

#[test]
fn a_rank_change_reorders_the_items() {
    let (v, snaps) = linked();
    let kids = with(children_now(&v), "ACME-514", |c| c.rank = "0|i0000:".into());
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    let first = o.items.iter().find(|i| i.order == 1).unwrap();
    assert_eq!(first.key, "ACME-514");
    assert!(o
        .decisions
        .iter()
        .any(|d| d.0.contains("follow the epic's rank")));
}

#[test]
fn rank_order_keeps_items_that_are_not_children_in_place() {
    let mut a = super::super::plan::tests::item("a", "1.1", "Ours", "acme/web", &[]);
    a.order = 1;
    let mut b = super::super::plan::tests::item("b", "1.2", "B", "acme/web", &[]);
    b.order = 2;
    b.key = "ACME-2".into();
    let mut c = super::super::plan::tests::item("c", "1.3", "C", "acme/web", &[]);
    c.order = 3;
    c.key = "ACME-3".into();
    let kids = vec![kid("ACME-2", "B", "0|b"), kid("ACME-3", "C", "0|a")];
    let r = rank_order(&[a, b, c], &kids);
    let order: BTreeMap<String, u32> = r.iter().map(|i| (i.id.clone(), i.order)).collect();
    assert_eq!(order.get("c"), Some(&2));
    assert_eq!(order.get("b"), Some(&3));
    assert!(!order.contains_key("a"), "a stays first");
}

#[test]
fn the_epic_renamed_closed_and_reopened() {
    let (v, snaps) = linked();
    let mut vw = view(children_now(&v));
    vw.epic.summary = "Saved and default addresses".into();
    let o = decide(&v, &vw, &snaps, &src("Sam Lee"), false, SITE, NOW);
    assert_eq!(o.title.as_deref(), Some("Saved and default addresses"));
    vw.epic.category = "done".into();
    vw.epic.status = "Done".into();
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    let c = o
        .sync
        .conflicts
        .iter()
        .find(|c| c.field == "epic_status")
        .unwrap();
    assert_eq!(c.kept, "coderhelm");
    assert!(o
        .needs
        .iter()
        .any(|n| n.title.contains("was closed in Jira with 3 items open")));
    let mut v2 = v.clone();
    let mut s2 = snaps.clone();
    written(&mut v2, &mut s2, &o);
    vw.epic.category = "indeterminate".into();
    let o = decide(&v2, &vw, &s2, &src(""), false, SITE, NOW);
    assert!(o.sync.conflicts.iter().all(|c| c.field != "epic_status"));
}

#[test]
fn an_issue_deleted_drops_its_item_and_tells() {
    let (v, snaps) = linked();
    let mut vw = view(
        children_now(&v)
            .into_iter()
            .filter(|c| c.key != "ACME-513")
            .collect(),
    );
    vw.gone = vec![Gone {
        key: "ACME-513".into(),
        deleted: true,
        ..Gone::default()
    }];
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    assert_eq!(
        o.items.iter().find(|i| i.key == "ACME-513").unwrap().state,
        ItemState::Dropped
    );
    assert!(o.needs.iter().any(|n| n.kind == "ticket_deleted"));
}

#[test]
fn issue_type_changes_and_sub_tasks() {
    let (v, snaps) = linked();
    // Turned into a sub-task of 512: it isn't a child any more.
    let mut vw = view(
        children_now(&v)
            .into_iter()
            .filter(|c| c.key != "ACME-514")
            .collect(),
    );
    vw.gone = vec![Gone {
        key: "ACME-514".into(),
        parent: "ACME-512".into(),
        issue_type: "Sub-task".into(),
        hierarchy: -1,
        ..Gone::default()
    }];
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    assert!(o
        .items
        .iter()
        .any(|i| i.status_line.contains("became a sub-task of ACME-512")));
    // A story turned into a bug stays an item, logged.
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.issue_type = "Bug".into()
    });
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    assert!(o
        .decisions
        .iter()
        .any(|d| d.0.contains("from a Story to a Bug")));
    // A sub-task never becomes an item; an issue made an epic leaves.
    let mut sub = kid("ACME-540", "Copy for the empty state", "");
    sub.hierarchy = -1;
    let mut kids = children_now(&v);
    kids.push(sub);
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    assert!(o.items.is_empty());
    let mut as_epic = kid("ACME-514", "Remember the last pick", "");
    as_epic.hierarchy = 1;
    as_epic.issue_type = "Epic".into();
    let ev = EpicView {
        epic: EpicInfo {
            key: EPIC.into(),
            ..EpicInfo::default()
        },
        children: vec![as_epic],
        partial: true,
        ..EpicView::default()
    };
    let o = decide(&v, &ev, &snaps, &src(""), false, SITE, NOW);
    assert!(o.items[0].status_line.contains("became an Epic"));
}

#[test]
fn hidden_issues_stay_and_large_epics_say_so() {
    let (v, snaps) = linked();
    let mut vw = view(
        children_now(&v)
            .into_iter()
            .filter(|c| c.key != "ACME-513")
            .collect(),
    );
    vw.gone = vec![Gone {
        key: "ACME-513".into(),
        hidden: true,
        ..Gone::default()
    }];
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    assert!(o.items.is_empty());
    assert!(o
        .sync
        .reason
        .contains("ACME-513 can't be seen by the CoderHelm app"));
    let mut vw = view(children_now(&v));
    vw.truncated = true;
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    assert!(o.sync.reason.contains("more than 1000"));
}

#[test]
fn links_added_in_jira_become_order_and_removed_ones_are_shown() {
    let (v, snaps) = linked();
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.blocked_by = vec!["ACME-513".into()]
    });
    let o = decide(&v, &view(kids), &snaps, &src("Sam Lee"), false, SITE, NOW);
    let it = o.items.iter().find(|i| i.key == "ACME-514").unwrap();
    assert_eq!(it.depends_on[0].item, item(&v, "ACME-513").id);
    let kids = with(children_now(&v), "ACME-513", |c| c.blocked_by.clear());
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    let c = o.sync.conflicts.iter().find(|c| c.field == "link").unwrap();
    assert_eq!(c.kept, "coderhelm");
    assert_eq!(link_blocker(c), "ACME-512");
    assert!(o.items.is_empty(), "the order isn't dropped silently");
}

// ── Conflicts ──────────────────────────────────────────────────────────────

#[test]
fn both_sides_renamed_jira_wins_and_the_clash_is_shown() {
    let (mut v, snaps) = linked();
    let id = item(&v, "ACME-514").id.clone();
    v.items.iter_mut().find(|i| i.id == id).unwrap().title = "Remember the pick".into();
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.summary = "Remember the last address".into()
    });
    let o = decide(&v, &view(kids.clone()), &snaps, &src(""), false, SITE, NOW);
    assert_eq!(o.items[0].title, "Remember the last address");
    let c = &o.sync.conflicts[0];
    assert_eq!((c.field.as_str(), c.kept.as_str()), ("summary", "jira"));
    assert_eq!(c.coderhelm, "Remember the pick");
    assert_eq!(
        o.sync.status, "in_sync",
        "a settled clash doesn't mark the sync"
    );
    // Ask each time: nothing applied until a person picks.
    v.settings.on_conflict = ConflictRule::AskEachTime;
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    assert!(o.items.is_empty());
    assert_eq!(o.sync.conflicts[0].kept, "");
    assert_eq!(o.sync.status, "conflict");
}

#[test]
fn coderhelm_edits_go_to_tickets_it_made_never_to_linked_ones() {
    let (mut v, mut snaps) = linked();
    // A linked child: a rename here isn't written to Jira.
    let id = item(&v, "ACME-514").id.clone();
    v.items.iter_mut().find(|i| i.id == id).unwrap().title = "Remember the pick".into();
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src(""),
        false,
        SITE,
        NOW,
    );
    assert!(o.writes.is_empty());
    // A story CoderHelm made: its rename is written.
    {
        let it = v.items.iter_mut().find(|i| i.id == id).unwrap();
        it.origin = "breakdown".into();
        it.ticket.as_mut().unwrap().linked = false;
    }
    // The snapshot as it was when CoderHelm last wrote this story.
    let made = v.items.iter().find(|i| i.id == id).unwrap().clone();
    let s = snaps.get_mut(&id).unwrap();
    s.item_title = text_hash("Remember the last pick");
    s.item_text = text_hash(&item_text_for(&made));
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src(""),
        false,
        SITE,
        NOW,
    );
    assert_eq!(
        o.writes,
        vec![Write::Edit {
            key: "ACME-514".into(),
            summary: Some("Remember the pick".into()),
            description: None
        }]
    );
}

#[test]
fn keeping_a_side_applies_it() {
    let (v, snaps) = linked();
    let it = item(&v, "ACME-514").clone();
    let c = |field: &str, jira: &str, ours: &str| SyncConflict {
        id: "c1".into(),
        item_id: it.id.clone(),
        key: "ACME-514".into(),
        field: field.into(),
        jira: jira.into(),
        coderhelm: ours.into(),
        kept: "jira".into(),
        ..SyncConflict::default()
    };
    let s = settle(
        &c("summary", "Theirs", "Ours"),
        "coderhelm",
        Some(&it),
        None,
    )
    .unwrap();
    assert_eq!(s.item.unwrap().title, "Ours");
    assert!(matches!(&s.writes[0], Write::Edit { summary: Some(t), .. } if t == "Ours"));
    let s = settle(&c("summary", "Theirs", "Ours"), "jira", Some(&it), None).unwrap();
    assert_eq!(s.item.unwrap().title, "Theirs");
    let snap = snaps.get(&it.id).cloned().map(|mut s| {
        s.text = "Remember it on every device.".into();
        s
    });
    let s = settle(
        &c("description", "x", "y"),
        "jira",
        Some(&it),
        snap.as_ref(),
    )
    .unwrap();
    assert_eq!(s.item.unwrap().brief, "Remember it on every device.");
    let s = settle(
        &c("assignee", "Priya Shah", "Dana Ortiz"),
        "jira",
        Some(&it),
        None,
    )
    .unwrap();
    assert_eq!(s.item.unwrap().assignee, "Priya Shah");
    let mut running_it = it.clone();
    running_it.state = ItemState::Running;
    running_it.run_id = "run-1".into();
    let s = settle(
        &c("status", "Done", "running"),
        "jira",
        Some(&running_it),
        None,
    )
    .unwrap();
    assert_eq!(s.stop_run.as_deref(), Some("run-1"));
    assert_eq!(s.item.unwrap().state, ItemState::Merged);
    let s = settle(
        &c("epic", "ACME-600", "here"),
        "jira",
        Some(&running_it),
        None,
    )
    .unwrap();
    assert_eq!(s.item.unwrap().state, ItemState::Dropped);
    let s = settle(
        &c(
            "link",
            "ACME-512 no longer blocks ACME-514",
            "ACME-514 waits on ACME-512",
        ),
        "coderhelm",
        Some(&it),
        None,
    )
    .unwrap();
    assert_eq!(
        s.writes,
        vec![Write::Link {
            blocker: "ACME-512".into(),
            blocked: "ACME-514".into()
        }]
    );
    let epic = SyncConflict {
        field: "epic_status".into(),
        item_id: String::new(),
        ..c("epic_status", "Closed", "Running")
    };
    assert!(settle(&epic, "jira", None, None).unwrap().pause);
    assert!(!settle(&epic, "coderhelm", None, None).unwrap().pause);
    assert!(settle(&c("summary", "a", "b"), "both", Some(&it), None).is_err());
}

// ── CoderHelm's run state out to Jira ──────────────────────────────────────

#[test]
fn run_state_moves_are_owed_once() {
    let (mut v, mut snaps) = linked();
    set_state(&mut v, "ACME-512", ItemState::Running);
    let m = state_moves(&v, &snaps);
    assert_eq!(m.len(), 1);
    assert!(matches!(&m[0].1, Write::Move { key, state: ItemState::Running } if key == "ACME-512"));
    let id = item(&v, "ACME-512").id.clone();
    snaps.get_mut(&id).unwrap().pushed_state = pushed_word(ItemState::Running).into();
    assert!(
        state_moves(&v, &snaps).is_empty(),
        "moved once; a person moving it back isn't fought"
    );
    // Merged without a pull request (closed in Jira) owes nothing.
    set_state(&mut v, "ACME-513", ItemState::Merged);
    assert!(state_moves(&v, &snaps).is_empty());
}

// ── Reading events ─────────────────────────────────────────────────────────

#[test]
fn events_from_both_project_kinds_ask_for_a_whole_read() {
    let team_managed = json!({ "changelog": { "items": [
        { "field": "IssueParentAssociation", "fieldId": "parent", "from": "10001", "fromString": "ACME-511", "to": "10050", "toString": "ACME-600" }
    ]}});
    let company_managed = json!({ "changelog": { "items": [
        { "field": "Epic Link", "fieldId": "customfield_10014", "fromString": "ACME-511", "toString": "ACME-600" }
    ]}});
    let rank =
        json!({ "changelog": { "items": [{ "field": "Rank", "toString": "Ranked higher" }] } });
    let edit = json!({ "changelog": { "items": [{ "field": "summary", "toString": "New" }] } });
    assert!(needs_whole_read(&team_managed));
    assert!(needs_whole_read(&company_managed));
    assert!(needs_whole_read(&rank));
    assert!(!needs_whole_read(&edit));
    assert_eq!(event_parent(&team_managed).as_deref(), Some("ACME-600"));
    assert_eq!(event_parent(&company_managed).as_deref(), Some("ACME-600"));
    let with_field = json!({ "issue": { "fields": { "parent": { "key": "ACME-511" } } } });
    assert_eq!(event_parent(&with_field).as_deref(), Some("ACME-511"));
}

#[test]
fn children_are_read_from_the_app_and_from_events_alike() {
    let adf = json!({ "type": "doc", "version": 1, "content": [{ "type": "paragraph", "content": [{ "type": "text", "text": "Preselect it." }] }] });
    let app = json!({ "key": "ACME-513", "summary": "Preselect", "description": adf, "status": "In Progress",
        "category": "indeterminate", "resolution": "", "assignee": { "displayName": "Sam Lee", "accountId": "acct-sam-0001" },
        "issue_type": "Story", "hierarchy": 0, "parent": "ACME-511", "rank": "0|i0002:", "points": 3.0, "blocked_by": ["ACME-512"] });
    let event = json!({ "key": "ACME-513", "fields": { "summary": "Preselect", "description": adf,
        "status": { "name": "In Progress", "statusCategory": { "key": "indeterminate" } },
        "assignee": { "displayName": "Sam Lee", "accountId": "acct-sam-0001" },
        "issuetype": { "name": "Story", "hierarchyLevel": 0 }, "parent": { "key": "ACME-511" },
        "issuelinks": [{ "type": { "name": "Blocks" }, "inwardIssue": { "key": "ACME-512" } }] } });
    let a = child_of(&app).unwrap();
    let e = child_of(&event).unwrap();
    assert_eq!(a.description, e.description, "one text conversion for both");
    assert_eq!(
        (a.summary.as_str(), a.category.as_str(), a.parent.as_str()),
        ("Preselect", "indeterminate", "ACME-511")
    );
    assert_eq!(e.status, "In Progress");
    assert_eq!(a.assignee, "Sam Lee");
    assert_eq!(e.assignee, "Sam Lee");
    assert_eq!(a.blocked_by, e.blocked_by);
    assert_eq!(a.points, Some(3.0));
    let sub = json!({ "key": "ACME-541", "fields": { "issuetype": { "name": "Sub-task", "subtask": true } } });
    assert!(child_of(&sub).unwrap().wrong_level());
}

#[test]
fn an_event_keeps_what_only_a_whole_read_knows() {
    let (v, snaps) = linked();
    // An event carries no rank, points or links: nothing is inferred.
    let mut ev_child = kid("ACME-513", "Preselect the default address", "");
    ev_child.blocked_by.clear();
    let ev = EpicView {
        epic: EpicInfo {
            key: EPIC.into(),
            ..EpicInfo::default()
        },
        children: vec![ev_child],
        partial: true,
        ..EpicView::default()
    };
    let o = decide(&v, &ev, &snaps, &src("Sam Lee"), false, SITE, NOW);
    assert!(o.items.is_empty(), "{:?}", o.items);
    assert!(o.sync.conflicts.is_empty());
    let id = item(&v, "ACME-513").id.clone();
    assert_eq!(o.snaps[&id].blocked_by, vec!["ACME-512".to_string()]);
    assert_eq!(o.snaps[&id].rank, "0|i0002:");
}

#[test]
fn an_order_rule_made_in_coderhelm_is_written_as_a_blocks_link() {
    let (mut v, snaps) = linked();
    let first = item(&v, "ACME-512").id.clone();
    let id = item(&v, "ACME-514").id.clone();
    v.items
        .iter_mut()
        .find(|i| i.id == id)
        .unwrap()
        .depends_on
        .push(Dep {
            item: first,
            condition: crate::course_model::Condition::Merged,
            why: String::new(),
        });
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src(""),
        false,
        SITE,
        NOW,
    );
    assert_eq!(
        o.writes,
        vec![Write::Link {
            blocker: "ACME-512".into(),
            blocked: "ACME-514".into()
        }]
    );
}

// ── An epic brought in with many children ──────────────────────────────────

#[test]
fn the_first_read_logs_one_line_for_the_children_not_one_each() {
    let v = blank(VoyageState::Breakdown);
    let mut kids: Vec<Child> = (0..40)
        .map(|n| {
            kid(
                &format!("ACME-{}", 600 + n),
                &format!("Report {n}"),
                &format!("0|i{n:04}:"),
            )
        })
        .collect();
    for k in kids.iter_mut().take(15) {
        k.category = "done".into();
        k.status = "Done".into();
        k.resolution = "Done".into();
    }
    let o = decide(&v, &view(kids), &BTreeMap::new(), &src(""), true, SITE, NOW);
    assert_eq!(o.items.len(), 40);
    assert_eq!(
        o.decisions.len(),
        1,
        "one line, not one per child: {:?}",
        o.decisions
    );
    let (text, affects) = &o.decisions[0];
    assert_eq!(
        text,
        "40 issues of the epic ACME-511 joined the voyage as items; 15 were already done in Jira."
    );
    assert!(
        !text.contains("Someone in Jira"),
        "CoderHelm read them in; no one in Jira did"
    );
    assert!(affects.is_empty());
}

#[test]
fn a_child_someone_works_on_in_jira_comes_in_marked_and_clears_when_it_moves_back() {
    let v = blank(VoyageState::Breakdown);
    let mut busy = kid("ACME-620", "Rebuild the export", "0|i0001:");
    busy.category = "indeterminate".into();
    busy.status = "In Progress".into();
    let o = decide(
        &v,
        &view(vec![
            busy.clone(),
            kid("ACME-621", "Export button", "0|i0002:"),
        ]),
        &BTreeMap::new(),
        &src(""),
        true,
        SITE,
        NOW,
    );
    let by = |k: &str| o.items.iter().find(|i| i.key == k).unwrap().clone();
    assert_eq!(by("ACME-620").state, ItemState::Waiting);
    assert_eq!(by("ACME-620").tracker_in_progress, "In Progress");
    assert_eq!(by("ACME-621").tracker_in_progress, "");

    // Moved back to To Do in Jira: CoderHelm may take it.
    let mut v = v;
    let mut snaps = BTreeMap::new();
    written(&mut v, &mut snaps, &o);
    let mut back = busy;
    back.category = "new".into();
    back.status = "To Do".into();
    let o = decide(
        &v,
        &view(vec![
            back.clone(),
            kid("ACME-621", "Export button", "0|i0002:"),
        ]),
        &snaps,
        &src("Sam Lee"),
        false,
        SITE,
        NOW,
    );
    written(&mut v, &mut snaps, &o);
    assert_eq!(item(&v, "ACME-620").tracker_in_progress, "");

    // Into QA (in progress) later: marked again, with Jira's word for it.
    let mut qa = back;
    qa.category = "indeterminate".into();
    qa.status = "QA".into();
    let o = decide(
        &v,
        &view(vec![qa, kid("ACME-621", "Export button", "0|i0002:")]),
        &snaps,
        &src("Sam Lee"),
        false,
        SITE,
        NOW,
    );
    written(&mut v, &mut snaps, &o);
    assert_eq!(item(&v, "ACME-620").tracker_in_progress, "QA");
}

#[test]
fn a_link_removed_in_jira_is_not_put_back_while_its_clash_is_open() {
    let (mut v, mut snaps) = linked();
    let kids = with(children_now(&v), "ACME-513", |c| c.blocked_by.clear());
    let o = decide(
        &v,
        &view(kids.clone()),
        &snaps,
        &src("Sam Lee"),
        false,
        SITE,
        NOW,
    );
    assert!(o.sync.conflicts.iter().any(|c| c.field == "link"));
    assert!(o.writes.is_empty(), "{:?}", o.writes);
    written(&mut v, &mut snaps, &o);
    // The next read: Jira still has no link, and no one has picked a side.
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    assert!(
        !o.writes.iter().any(|w| matches!(w, Write::Link { .. })),
        "the link isn't made again until a person keeps CoderHelm's: {:?}",
        o.writes
    );
    assert!(
        o.sync.conflicts.iter().any(|c| c.field == "link"),
        "the clash stays shown"
    );
}

#[test]
fn keeping_jiras_wont_do_close_of_a_running_item_drops_it() {
    let (mut v, snaps) = linked();
    set_state(&mut v, "ACME-512", ItemState::Running);
    let kids = with(children_now(&v), "ACME-512", |c| {
        c.category = "done".into();
        c.status = "Closed".into();
        c.resolution = "Won't Do".into();
    });
    let o = decide(&v, &view(kids), &snaps, &src("Sam Lee"), false, SITE, NOW);
    let c = o
        .sync
        .conflicts
        .iter()
        .find(|c| c.field == "status")
        .unwrap();
    let s = settle(c, "jira", Some(item(&v, "ACME-512")), None).unwrap();
    let it = s.item.unwrap();
    assert_eq!(it.state, ItemState::Dropped);
    assert_eq!(it.status_line, WONT_IN_JIRA);
}

#[test]
fn an_issue_moved_out_of_the_epic_and_back_rejoins_the_voyage() {
    let (mut v, mut snaps) = linked();
    let mut vw = view(
        children_now(&v)
            .into_iter()
            .filter(|c| c.key != "ACME-514")
            .collect(),
    );
    vw.gone = vec![Gone {
        key: "ACME-514".into(),
        parent: "ACME-600".into(),
        ..Gone::default()
    }];
    let o = decide(&v, &vw, &snaps, &src("Sam Lee"), false, SITE, NOW);
    written(&mut v, &mut snaps, &o);
    assert_eq!(item(&v, "ACME-514").state, ItemState::Dropped);
    // Moved back into the epic while the voyage runs: proposed again, as
    // the same item, so nothing new runs before someone says yes.
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src("Sam Lee"),
        false,
        SITE,
        NOW,
    );
    written(&mut v, &mut snaps, &o);
    assert_eq!(item(&v, "ACME-514").state, ItemState::Draft);
    assert_eq!(item(&v, "ACME-514").status_line, "");
    assert_eq!(o.needs.len(), 1);
    assert_eq!(o.needs[0].kind, "scope_proposal");
    assert!(
        o.sync.conflicts.is_empty(),
        "no clash from the blank snapshot: {:?}",
        o.sync.conflicts
    );
    assert_eq!(
        v.items.iter().filter(|i| i.key == "ACME-514").count(),
        1,
        "the same item, not a second one"
    );
    assert!(o.decisions.iter().any(|d| {
        d.0
        == "Sam Lee in Jira put ACME-514 back in the epic ACME-511: its item is back in the voyage."
    }));

    // Before the voyage starts it simply waits again.
    let (mut v, mut snaps) = linked();
    v.state = VoyageState::Breakdown;
    let mut vw = view(
        children_now(&v)
            .into_iter()
            .filter(|c| c.key != "ACME-514")
            .collect(),
    );
    vw.gone = vec![Gone {
        key: "ACME-514".into(),
        ..Gone::default()
    }];
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    written(&mut v, &mut snaps, &o);
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src(""),
        false,
        SITE,
        NOW,
    );
    written(&mut v, &mut snaps, &o);
    assert_eq!(item(&v, "ACME-514").state, ItemState::Waiting);
    assert!(o.needs.is_empty());
}

#[test]
fn a_voyage_whose_epic_is_closed_in_jira_does_not_start() {
    let mut v = blank(VoyageState::Breakdown);
    let mut snaps = BTreeMap::new();
    let mut vw = view(vec![kid("ACME-530", "Export button", "0|i0001:")]);
    vw.epic.category = "done".into();
    vw.epic.status = "Done".into();
    let o = decide(&v, &vw, &snaps, &src(""), true, SITE, NOW);
    written(&mut v, &mut snaps, &o);
    assert!(v.sync.epic_closed);
    let refused = crate::voyage_run::replan::start(&mut v, "", NOW);
    assert!(
        matches!(&refused, Err(crate::voyage_run::replan::Refused::Conflict(w)) if w.contains("ACME-511 is closed in Jira")),
        "{refused:?}"
    );
    assert_eq!(v.state, VoyageState::Breakdown);

    // Reopened in Jira: it starts.
    let mut vw = view(vec![kid("ACME-530", "Export button", "0|i0001:")]);
    vw.epic.category = "indeterminate".into();
    let o = decide(&v, &vw, &snaps, &src(""), false, SITE, NOW);
    written(&mut v, &mut snaps, &o);
    assert!(!v.sync.epic_closed);
    assert!(crate::voyage_run::replan::start(&mut v, "", NOW).is_ok());
}

#[test]
fn keeping_coderhelms_description_puts_its_whole_text_back() {
    let (mut v, snaps) = linked();
    let id = item(&v, "ACME-514").id.clone();
    let ours = format!(
        "Remember the shopper's last pick. {}",
        "Keep it per device. ".repeat(40)
    );
    v.items.iter_mut().find(|i| i.id == id).unwrap().brief = ours.clone();
    let kids = with(children_now(&v), "ACME-514", |c| {
        c.description = "Remember the last address for everyone.".into()
    });
    let o = decide(&v, &view(kids), &snaps, &src("Sam Lee"), false, SITE, NOW);
    let c = o
        .sync
        .conflicts
        .iter()
        .find(|c| c.field == "description")
        .unwrap()
        .clone();
    assert_eq!(c.kept, "jira");
    assert!(c.coderhelm.chars().count() <= 401, "shown cut");
    let now = o.items.iter().find(|i| i.id == id).unwrap().clone();
    assert_eq!(
        now.brief, "Remember the last address for everyone.",
        "Jira's stands at once"
    );
    let s = settle(&c, "coderhelm", Some(&now), None).unwrap();
    assert_eq!(
        s.item.unwrap().brief,
        ours,
        "the whole text, not the cut one"
    );
}

#[test]
fn a_rule_removed_here_whose_jira_link_was_deleted_is_not_added_back() {
    let (mut v, mut snaps) = linked();
    let me = item(&v, "ACME-513").id.clone();
    v.items
        .iter_mut()
        .find(|i| i.id == me)
        .unwrap()
        .depends_on
        .clear();
    // CoderHelm deleted the link too: the next read has none.
    let kids = with(children_now(&v), "ACME-513", |c| c.blocked_by.clear());
    let o = decide(&v, &view(kids), &snaps, &src(""), false, SITE, NOW);
    assert!(
        !o.sync.conflicts.iter().any(|c| c.field == "link"),
        "{:?}",
        o.sync.conflicts
    );
    assert!(!o.writes.iter().any(|w| matches!(w, Write::Link { .. })));
    written(&mut v, &mut snaps, &o);
    assert!(item(&v, "ACME-513").depends_on.is_empty());
}

#[test]
fn a_rule_removed_here_is_not_added_back_while_jira_still_has_the_link() {
    let (mut v, mut snaps) = linked();
    let me = item(&v, "ACME-513").id.clone();
    v.items
        .iter_mut()
        .find(|i| i.id == me)
        .unwrap()
        .depends_on
        .clear();
    // Jira didn't take the delete: the link is still there, as last read.
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src(""),
        false,
        SITE,
        NOW,
    );
    written(&mut v, &mut snaps, &o);
    assert!(item(&v, "ACME-513").depends_on.is_empty());
}

#[test]
fn a_rule_added_here_before_jira_has_it_stays_and_its_link_is_owed() {
    let (mut v, mut snaps) = linked();
    let blocker = item(&v, "ACME-513").id.clone();
    let me = item(&v, "ACME-514").id.clone();
    v.items
        .iter_mut()
        .find(|i| i.id == me)
        .unwrap()
        .depends_on
        .push(Dep {
            item: blocker.clone(),
            condition: crate::course_model::Condition::Merged,
            why: String::new(),
        });
    let o = decide(
        &v,
        &view(children_now(&v)),
        &snaps,
        &src(""),
        false,
        SITE,
        NOW,
    );
    assert!(!o.sync.conflicts.iter().any(|c| c.field == "link"));
    assert!(o.writes.contains(&Write::Link {
        blocker: "ACME-513".into(),
        blocked: "ACME-514".into()
    }));
    written(&mut v, &mut snaps, &o);
    assert!(item(&v, "ACME-514")
        .depends_on
        .iter()
        .any(|d| d.item == blocker));
}
