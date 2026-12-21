use super::*;
use crate::voyage::Check;
use serde_json::json;

const NOW: &str = "2026-12-15T09:00:00Z";

fn item(n: &str) -> Item {
    serde_json::from_value(json!({
        "id": format!("i{n}"), "n": n, "key": format!("HELM-{}", n.replace('.', "")),
        "milestone_id": "m1", "title": "Preselect the default address", "repo": "acme/web",
        "brief": "Preselect the shopper's default address.", "touches": ["src/checkout/ShippingStep.tsx"],
        "done_when": [{"text": "Signed-in shoppers see their default chosen"}], "state": "waiting"
    }))
    .unwrap()
}

fn voyage(items: Vec<Item>) -> Voyage {
    serde_json::from_value(json!({
        "id": "v1", "title": "Saved addresses at checkout", "state": "running",
        "owner": "USER#priya", "owner_name": "Priya Shah", "created_at": NOW, "settings": {},
        "items": items
    }))
    .unwrap()
}

fn priya() -> Actor {
    Actor {
        id: "USER#priya".into(),
        name: "Priya Shah".into(),
    }
}
fn dana_actor() -> Actor {
    Actor {
        id: "USER#dana".into(),
        name: "Dana Ortiz".into(),
    }
}
fn dana() -> Member {
    Member {
        id: "USER#dana".into(),
        name: "Dana Ortiz".into(),
        role_level: 1,
        github_linked: true,
    }
}
fn sam() -> Member {
    Member {
        id: "USER#sam".into(),
        name: "Sam Lee".into(),
        role_level: 1,
        github_linked: true,
    }
}

#[test]
fn someone_elses_assignment_is_a_request_and_yours_is_your_own() {
    let mut it = item("2.1");
    let a = assign(
        &mut it,
        Some(&dana()),
        Some(RunWhere::Machine),
        &priya(),
        NOW,
    )
    .unwrap();
    assert!(a.asks);
    assert_eq!(it.accept, Accept::Pending);
    assert_eq!(it.assignee_id, "USER#dana");
    assert_eq!(it.assigned_by_id, "USER#priya");
    assert_eq!(
        a.text,
        "2.1 to Dana Ortiz, CoderHelm on Dana's machine (waits for their yes)"
    );

    let mut mine = item("2.2");
    let a = assign(
        &mut mine,
        Some(&dana()),
        Some(RunWhere::Cloud),
        &dana_actor(),
        NOW,
    )
    .unwrap();
    assert!(!a.asks);
    assert_eq!(mine.accept, Accept::None);
    assert!(assignee_said_yes(&mine, "USER#dana", false));
}

#[test]
fn a_manager_never_reaches_a_laptop_without_the_assignees_yes() {
    let mut it = item("2.1");
    assign(
        &mut it,
        Some(&dana()),
        Some(RunWhere::Machine),
        &priya(),
        NOW,
    )
    .unwrap();
    let v = voyage(vec![it.clone()]);
    // Priya picked "her machine": that's Priya's pick, not Dana's.
    assert!(!machine_allowed(&v, &v.items[0], "USER#dana", false));

    answer(&mut it, &dana_actor(), true, "", NOW).unwrap();
    let v = voyage(vec![it.clone()]);
    assert!(machine_allowed(&v, &v.items[0], "USER#dana", false));

    // An edit after her yes asks again.
    it.done_when.push(Check {
        text: "Also handle PO boxes".into(),
        source: String::new(),
        met: false,
    });
    assert!(changed_since_yes(&it));
    assert_eq!(answer_now(&it), Accept::Pending);
    let v = voyage(vec![it.clone()]);
    assert!(!machine_allowed(&v, &v.items[0], "USER#dana", false));
}

#[test]
fn a_standing_yes_covers_requests_but_never_a_no() {
    let mut it = item("2.1");
    assign(&mut it, Some(&dana()), None, &priya(), NOW).unwrap();
    let v = voyage(vec![it.clone()]);
    assert!(machine_allowed(&v, &v.items[0], "USER#dana", true));
    answer(&mut it, &dana_actor(), false, "Too much on now", NOW).unwrap();
    let v = voyage(vec![it]);
    assert!(!machine_allowed(&v, &v.items[0], "USER#dana", true));
}

#[test]
fn only_the_assignee_answers_and_a_no_needs_a_reason() {
    let mut it = item("2.1");
    assign(
        &mut it,
        Some(&dana()),
        Some(RunWhere::Machine),
        &priya(),
        NOW,
    )
    .unwrap();
    assert!(answer(&mut it, &priya(), true, "", NOW).is_err());
    assert!(answer(&mut it, &dana_actor(), false, "  ", NOW).is_err());
    let t = answer(&mut it, &dana_actor(), false, "Not my area", NOW).unwrap();
    assert_eq!(t, "Dana Ortiz declined 2.1: Not my area");
    assert_eq!(it.accept, Accept::Declined);
    // Her machine was the plan only with her.
    assert_eq!(it.run_where, Some(RunWhere::Assignee));

    // Given to Sam: a new request, the old reason gone.
    let a = assign(&mut it, Some(&sam()), None, &priya(), NOW).unwrap();
    assert_eq!(a.moved_from.as_deref(), Some("Dana Ortiz"));
    assert_eq!(it.accept, Accept::Pending);
    assert!(it.decline_reason.is_empty());
}

#[test]
fn viewers_and_unlinked_machines_are_refused_with_why() {
    let mut it = item("2.1");
    let viewer = Member {
        role_level: 0,
        ..sam()
    };
    assert!(assign(&mut it, Some(&viewer), None, &priya(), NOW)
        .unwrap_err()
        .contains("can only read"));
    let unlinked = Member {
        github_linked: false,
        ..sam()
    };
    assert!(assign(
        &mut it,
        Some(&unlinked),
        Some(RunWhere::Machine),
        &priya(),
        NOW
    )
    .unwrap_err()
    .contains("hasn't linked GitHub"));
    // By hand is fine without GitHub.
    assert!(assign(
        &mut it,
        Some(&unlinked),
        Some(RunWhere::Person),
        &priya(),
        NOW
    )
    .is_ok());
    it.state = ItemState::Merged;
    assert!(assign(&mut it, Some(&dana()), None, &priya(), NOW).is_err());
}

#[test]
fn load_counts_every_open_item_a_person_answers_for() {
    let mut a = item("1.1");
    assign(&mut a, Some(&dana()), Some(RunWhere::Cloud), &priya(), NOW).unwrap();
    let mut b = item("1.2");
    assign(
        &mut b,
        Some(&dana()),
        Some(RunWhere::Machine),
        &priya(),
        NOW,
    )
    .unwrap();
    let mut c = item("1.3");
    assign(&mut c, Some(&dana()), None, &priya(), NOW).unwrap();
    c.state = ItemState::Merged;
    let mut d = item("1.4");
    assign(&mut d, Some(&sam()), None, &priya(), NOW).unwrap();
    let v = voyage(vec![a, b, c, d]);
    let load = load_by_person(&[&v]);
    assert_eq!(load.get("USER#dana"), Some(&2));
    assert_eq!(load.get("USER#sam"), Some(&1));
    assert_eq!(asks_for(&v, "USER#dana").len(), 2);
    assert_eq!(untold(&v).get("USER#dana").map(Vec::len), Some(2));
}

#[test]
fn working_days_skip_weekends() {
    // Friday 09:00 to Monday 10:00: one working day.
    assert_eq!(
        working_days_since("2026-12-11T09:00:00Z", "2026-12-14T10:00:00Z"),
        1
    );
    assert_eq!(
        working_days_since("2026-12-14T09:00:00Z", "2026-12-14T18:00:00Z"),
        0
    );
    assert_eq!(
        working_days_since("2026-12-14T09:00:00Z", "2026-12-16T09:30:00Z"),
        2
    );
}

// ── Changing hands mid-run, and the owner ─────────────────────────────────

fn running_on_machine(n: &str) -> Item {
    let mut i = item(n);
    i.state = ItemState::Running;
    i.run_id = "01JRUN".into();
    i.runner = Some(crate::voyage::Runner {
        kind: "machine".into(),
        label: "Sam's Mac Studio".into(),
        user: "USER#sam".into(),
        presence: "online".into(),
    });
    i
}

#[test]
fn an_item_not_running_just_goes_to_the_next_place() {
    let h = handover(&item("2.1"), "Dana Ortiz, CoderHelm in the cloud", true);
    assert!(!h.mid_run);
    assert!(!h.can_move_now);
    assert_eq!(
        h.text,
        "2.1 isn't running: its next run goes to Dana Ortiz, CoderHelm in the cloud."
    );
}

#[test]
fn a_run_on_a_machine_finishes_there_unless_it_moves_to_the_cloud_now() {
    let it = running_on_machine("2.1");
    let h = handover(&it, "Dana Ortiz, CoderHelm on her machine", false);
    assert!(h.mid_run);
    assert_eq!(h.running_on, "Sam's Mac Studio");
    assert!(h.text.contains("That run finishes there"), "{}", h.text);
    assert!(!h.can_move_now, "a machine to a machine can't move mid-run");

    let h = handover(&it, "CoderHelm cloud", true);
    assert!(h.can_move_now);
    assert!(
        h.move_text.contains("stops at its next step"),
        "{}",
        h.move_text
    );
}

#[test]
fn a_cloud_run_or_a_review_finishes_where_it_is() {
    let mut it = running_on_machine("2.1");
    it.runner = None;
    let h = handover(&it, "Dana Ortiz, by hand", false);
    assert_eq!(h.running_on, "CoderHelm cloud");
    assert!(!h.can_move_now);
    it.state = ItemState::InReview;
    let h = handover(&it, "CoderHelm cloud", true);
    assert!(h.text.contains("review rounds finish there"), "{}", h.text);
    assert!(!h.can_move_now);
}

#[test]
fn a_merged_item_says_nothing_changes() {
    let mut it = item("1.1");
    it.state = ItemState::Merged;
    let h = handover(&it, "CoderHelm cloud", true);
    assert!(!h.mid_run);
    assert_eq!(h.text, "1.1 has merged; nothing changes for it.");
}

#[test]
fn the_owner_changes_only_by_someone_who_may_and_to_a_member() {
    let mut v = voyage(vec![item("1.1")]);
    assert!(change_owner(&mut v, &dana(), &dana_actor(), false).is_err());
    assert_eq!(v.owner, "USER#priya");
    let text = change_owner(&mut v, &dana(), &priya(), true).unwrap();
    assert_eq!(text, "Owner: Priya Shah to Dana Ortiz (by Priya Shah)");
    assert_eq!(
        (v.owner.as_str(), v.owner_name.as_str()),
        ("USER#dana", "Dana Ortiz")
    );
    assert_eq!(
        change_owner(&mut v, &dana(), &priya(), true).unwrap_err(),
        "Dana Ortiz already owns it."
    );
    let viewer = Member {
        id: "USER#val".into(),
        name: "Val Reed".into(),
        role_level: 0,
        github_linked: false,
    };
    assert!(change_owner(&mut v, &viewer, &priya(), true)
        .unwrap_err()
        .contains("only read"));
    v.state = VoyageState::Done;
    let p = Member {
        id: "USER#priya".into(),
        name: "Priya Shah".into(),
        role_level: 2,
        github_linked: true,
    };
    assert!(change_owner(&mut v, &p, &priya(), true)
        .unwrap_err()
        .contains("finished"));
}

#[test]
fn a_member_with_no_words_is_still_someone_new_on_an_item_nobody_has() {
    // An item nobody has, and a member whose record had no name: the empty
    // names must not read as "the same person", or the pick saves nothing.
    let mut it = item("2.2");
    let nameless = Member {
        id: "USER#4242".into(),
        name: String::new(),
        role_level: 1,
        github_linked: true,
    };
    let a = assign(&mut it, Some(&nameless), None, &priya(), NOW).unwrap();
    assert_eq!(it.assignee_id, "USER#4242");
    assert!(a.asks);
    assert_eq!(a.moved_from, None);
}
