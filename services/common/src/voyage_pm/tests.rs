use super::*;
use crate::course_facts::{PrFacts, RunFacts};
use serde_json::json;

const NOW: i64 = 1_797_260_400; // Mon 14 Dec 2026 15:00 UTC

fn at(secs_ago: i64) -> String {
    iso(NOW - secs_ago)
}

fn it(id: &str, key: &str, state: &str, extra: Value) -> Value {
    let mut v = json!({
        "id": id, "n": "2.1", "key": key, "milestone_id": "m2",
        "title": format!("Title of {key}"), "repo": "acme/web", "state": state,
    });
    for (k, x) in extra.as_object().unwrap() {
        v[k] = x.clone();
    }
    v
}

/// The mockup's voyage: Saved addresses at checkout.
pub(super) fn voyage() -> Voyage {
    serde_json::from_value(json!({
        "id": "v1", "title": "Saved addresses at checkout", "state": "running",
        "owner": "USER#dana", "owner_name": "Dana Ortiz",
        "settings": {"parallel": 3},
        "created_at": "2026-12-07T09:00:00Z", "started_at": "2026-12-07T10:00:00Z",
        "milestones": [
            {"id": "m2", "n": 2, "title": "Pick an address at checkout", "state": "running",
             "end_check": {"kind": "e2e_preview", "detail": "the checkout e2e suite"}},
            {"id": "m3", "n": 3, "title": "Manage addresses", "state": "check_failed",
             "end_check": {"kind": "e2e_preview", "detail": "the account e2e suite", "status": "failed", "at": at(2 * HOUR)}}
        ],
        "items": [
            it("i15", "ACME-515", "merged", json!({})),
            it("i17", "ACME-517", "running", json!({"assignee": "Dana Ortiz",
                "runner": {"kind": "machine", "label": "Dana's MacBook", "user": "USER#dana"},
                "status_line": "Task 2 of 4 · 38 min", "touches": ["src/checkout/ShippingStep.tsx"]})),
            it("i18", "ACME-518", "stuck", json!({"assignee": "Sam Lee", "failed_checks": 3, "run_id": "r18",
                "runner": {"kind": "cloud", "label": "CoderHelm cloud"},
                "touches": ["src/checkout/ShippingStep.tsx"]})),
            it("i21", "ACME-521", "needs_answer", json!({"repo": "acme/api", "run_where": "cloud"})),
            it("i22", "ACME-522", "waiting", json!({"run_where": "cloud",
                "depends_on": [{"item": "i17"}, {"item": "i18"}]})),
            it("i23", "ACME-523", "not_started", json!({"repo": "docs", "assignee": "Sam Lee",
                "run_where": "person", "depends_on": [{"item": "i22"}]})),
        ],
        "questions": [{
            "id": "q2", "text": "How far back should addresses be copied?",
            "why": "The spec says \"recent orders\", the research PDF says \"all\".",
            "options": [{"id": "o1", "label": "The last 12 months"}, {"id": "o2", "label": "All orders"}],
            "affects": ["i21"], "default_option": "o1", "default_at": "2026-12-16T10:00:00Z",
            "asked_at": at(5 * HOUR)
        }],
        "tokens": 2_100_000u64
    }))
    .unwrap()
}

fn facts() -> Facts {
    let mut runs = BTreeMap::new();
    runs.insert(
        "i18".to_string(),
        ItemRun {
            run: Some(RunFacts {
                id: "r18".into(),
                state: "failed".into(),
                last_event_at: NOW - 26 * HOUR,
                ..RunFacts::default()
            }),
            prs: vec![PrFacts {
                repo: "acme/web".into(),
                number: 850,
                url: "https://github.com/acme/web/pull/850".into(),
                state: "open".into(),
                checks: "red".into(),
                failing: vec!["cart_totals.spec.ts".into()],
                red_since: NOW - 26 * HOUR,
                last_push_at: NOW - 27 * HOUR,
                ..PrFacts::default()
            }],
            failure: "Checks fail on cart_totals.spec.ts, a test this change doesn't touch".into(),
            fails_on_main: true,
        },
    );
    Facts {
        now: NOW,
        tz: "UTC".into(),
        machines: vec![
            Machine {
                device_id: "d1".into(),
                person_id: "USER#dana".into(),
                person_name: "Dana Ortiz".into(),
                label: "Dana's MacBook".into(),
                online: true,
                last_seen: NOW - 10,
                slots: 1,
                free_slots: 0,
                ..Machine::default()
            },
            Machine {
                device_id: "d2".into(),
                person_id: "USER#sam".into(),
                person_name: "Sam Lee".into(),
                label: "Sam's MacBook".into(),
                online: false,
                last_seen: NOW - 3 * HOUR,
                slots: 1,
                free_slots: 1,
                fell_back_week: 3,
                ..Machine::default()
            },
        ],
        runs,
        budget: 4_000_000,
        tokens_yesterday: 310_000,
        ..Facts::default()
    }
}

#[test]
fn a_stuck_item_gets_one_signal_and_a_way_on() {
    let v = voyage();
    let f = facts();
    let all = stuck(&v, &f);
    assert!(all.iter().any(|s| s.kind == "checks_red"), "{all:?}");
    let top = top_stuck(&all);
    assert_eq!(top.len(), 1);
    let s = &top[0];
    assert_eq!(s.key, "ACME-518");
    assert_eq!(s.kind, "failed_checks");
    assert!(s.reason.starts_with("Checks fail on cart_totals.spec.ts"));
    assert_eq!(s.actions[0].id, "mark_flaky");
    assert_eq!(s.actions[0].label, "Mark the test flaky and go on");
    assert_eq!(s.actions[1].label, "Give it to Sam");
    assert_eq!(s.actions[2].id, "open_run");
    let r = stuck_reasons(&top, &v);
    assert_eq!(
        r["i18"],
        "its checks failed 3 times on a test it doesn't touch"
    );
}

#[test]
fn needs_you_has_the_question_with_its_default_and_the_stuck_item() {
    let v = voyage();
    let f = facts();
    let top = top_stuck(&stuck(&v, &f));
    let n = needs_you(&v, &f, &top);
    let kinds: Vec<&str> = n.iter().map(|x| x.kind.as_str()).collect();
    assert_eq!(kinds, vec!["question", "stuck", "end_check"]);
    let q = &n[0];
    assert_eq!(q.item_key, "ACME-521");
    assert_eq!(q.when, "asked 5 h ago");
    assert!(q
        .text
        .ends_with("If nobody answers by Wed 16 Dec 10:00, CoderHelm takes the last 12 months."));
    assert_eq!(q.actions.last().unwrap().label, "Answer in words");
    let s = &n[1];
    assert_eq!(s.when, "stuck 26 h in the cloud");
    assert_eq!(s.text, "1 item waits on this one.");
    assert_eq!(s.waits_on, "Sam Lee");
    assert_eq!(n[2].title, "Milestone 3 end check failed");
}

#[test]
fn needs_you_covers_plans_budget_conflicts_and_proposals() {
    let mut v = voyage();
    v.items[3].state = ItemState::AwaitingApproval;
    v.state = VoyageState::OverBudget;
    let mut extra: Item = v.items[1].clone();
    extra.id = "i24".into();
    extra.key = "HELM-9".into();
    extra.title = "International postcodes".into();
    extra.state = ItemState::Draft;
    extra.origin = "spec_update".into();
    v.items.push(extra);
    let mut f = facts();
    f.conflicts.push(Conflict {
        item_id: "i23".into(),
        text: "The description was edited in Jira and in CoderHelm.".into(),
        at: NOW - HOUR,
    });
    let n = needs_you(&v, &f, &[]);
    let kinds: BTreeSet<&str> = n.iter().map(|x| x.kind.as_str()).collect();
    for k in ["approve_plan", "budget", "conflict", "scope_proposal"] {
        assert!(kinds.contains(k), "{k}: {kinds:?}");
    }
    let b = n.iter().find(|x| x.kind == "budget").unwrap();
    assert!(b.text.starts_with("2.1M tokens used of the 4M budget"));
    assert!(!b.text.contains('$'));
    let p = n.iter().find(|x| x.kind == "scope_proposal").unwrap();
    assert_eq!(p.title, "1 new item proposed");
    assert!(p.text.contains("International postcodes"));
}

#[test]
fn lanes_show_now_and_next_and_say_when_a_lane_is_free() {
    let v = voyage();
    let f = facts();
    let top = top_stuck(&stuck(&v, &f));
    let l = lanes(&v, &f, &top);
    let labels: Vec<&str> = l.iter().map(|x| x.runner.label.as_str()).collect();
    assert_eq!(labels, vec!["CoderHelm cloud", "Dana's MacBook", "Sam Lee"]);
    let cloud = &l[0];
    assert_eq!(cloud.capacity, "1 of 3 slots");
    assert_eq!(
        cloud.now,
        vec!["ACME-518 · acme/web · Title of ACME-518 · Stuck 26 h"]
    );
    assert_eq!(
        cloud.next,
        vec![
            "ACME-521 · acme/api · Title of ACME-521 · Starts when Dana answers",
            "ACME-522 · acme/web · Title of ACME-522 · After ACME-517 and ACME-518",
        ]
    );
    let dana = &l[1];
    assert_eq!(dana.capacity, "1 of 1 · online");
    assert_eq!(
        dana.now[0],
        "ACME-517 · acme/web · Title of ACME-517 · Task 2 of 4 · 38 min"
    );
    let sam = &l[2];
    assert_eq!(sam.capacity, "by hand");
    assert!(sam.now.is_empty());
    assert_eq!(sam.free_note, FREE_NOTE);
    assert_eq!(
        sam.next,
        vec!["ACME-523 · docs · Title of ACME-523 · After ACME-522"]
    );
    let who = on_it(&v, &l, &top);
    assert_eq!(who[0].1, "1 stuck");
    assert_eq!(who[1].1, "1 running · online");
    assert_eq!(who[2].1, "1 to do");
    assert_eq!(
        lanes_note(&v),
        "At most 3 at once. 1 slot is free; the next item waits on an order rule."
    );
}

#[test]
fn an_asleep_laptop_shows_its_cloud_countdown() {
    let mut v = voyage();
    // Sam's item now runs on Sam's machine, which is asleep.
    v.items[5].run_where = Some(RunWhere::Machine);
    v.items[5].state = ItemState::Ready;
    let mut f = facts();
    f.machines[1].cloud_at = NOW + 600;
    let l = lanes(&v, &f, &[]);
    let sam = l
        .iter()
        .find(|x| x.runner.label == "Sam's MacBook")
        .unwrap();
    assert_eq!(sam.runner.presence, "asleep");
    assert_eq!(sam.capacity, "0 of 1 · asleep since 12:00");
    assert_eq!(sam.cloud_at, iso(NOW + 600));
    assert!(sam.free_note.is_empty(), "a ready item is not a free lane");
}

#[test]
fn risks_name_shared_files_questions_people_and_sleepy_laptops() {
    let mut v = voyage();
    v.items[4].assignee = "Sam Lee".into();
    v.items[3].assignee = "Sam Lee".into();
    v.items[5].run_where = Some(RunWhere::Machine);
    let mut f = facts();
    f.others.push(OtherItem {
        voyage_id: "v2".into(),
        voyage_title: "Faster search results".into(),
        item_id: "x1".into(),
        key: "ACME-601".into(),
        touches: vec!["src/checkout/ShippingStep.tsx".into()],
        finished: false,
    });
    let r = risks(&v, &f);
    let kinds: Vec<&str> = r.iter().map(|x| x.kind.as_str()).collect();
    assert!(kinds.contains(&"shared_files"), "{kinds:?}");
    assert!(kinds.contains(&"other_voyage"));
    assert!(kinds.contains(&"open_question"));
    assert!(kinds.contains(&"one_person"));
    assert!(kinds.contains(&"laptop_asleep"));
    let q = r.iter().find(|x| x.kind == "open_question").unwrap();
    assert_eq!(
        q.text,
        "Unanswered. CoderHelm takes \"The last 12 months\" on Wed 16 Dec 10:00."
    );
    let s = r.iter().find(|x| x.kind == "shared_files").unwrap();
    assert!(s.text.starts_with("Both change ShippingStep.tsx"));
    assert_eq!(s.action.as_ref().unwrap().id, "add_rule:i17:i18");
    let o = r.iter().find(|x| x.kind == "other_voyage").unwrap();
    assert_eq!(o.action.as_ref().unwrap().label, "Add the rule");
    let p = r.iter().find(|x| x.kind == "one_person").unwrap();
    assert_eq!(p.title, "Sam Lee holds 4 of the 5 open items");
    // Ordered items are not a shared-file risk.
    v.items[2].depends_on.push(crate::voyage::Dep {
        item: "i17".into(),
        condition: crate::course_model::Condition::Merged,
        why: String::new(),
    });
    assert!(!risks(&v, &f).iter().any(|x| x.kind == "shared_files"));
}

#[test]
fn scope_is_dated_and_attributed() {
    let v = voyage();
    let d = |kind: DecisionKind, at: &str, by: &str, ok: &str| Decision {
        id: "d".into(),
        kind,
        text: String::new(),
        by: "coderhelm".into(),
        by_name: by.into(),
        approved_by: ok.into(),
        at: at.into(),
        affects: vec![],
    };
    let ds = vec![
        d(
            DecisionKind::Split,
            "2026-12-10T11:00:00Z",
            "CoderHelm",
            "Dana Ortiz",
        ),
        d(DecisionKind::Answer, "2026-12-11T11:00:00Z", "Sam Lee", ""),
        d(DecisionKind::Drop, "2026-12-12T11:00:00Z", "Sam Lee", ""),
    ];
    let s = scope(&v, &ds, 5);
    assert_eq!(s.at_start, 5);
    assert_eq!(s.now, 6);
    assert_eq!(
        s.changes,
        vec![
            "+1 split on 10 Dec by CoderHelm, approved by Dana Ortiz",
            "-1 dropped on 12 Dec by Sam Lee"
        ]
    );
    assert!(!s.proposal_waiting);
}

#[test]
fn the_owner_overrules_the_computed_status() {
    let mut v = voyage();
    let f = Forecast {
        likely: "2026-12-22".into(),
        p80: "2026-12-30".into(),
        target: "2026-12-18".into(),
        ..Forecast::default()
    };
    assert_eq!(status(&v, &f).0, Health::OffTrack);
    v.health = Health::OnTrack;
    v.health_note = "Finance moved the date; the 18th is no longer the target.".into();
    assert_eq!(status(&v, &f), (Health::OnTrack, v.health_note.clone()));
}

#[test]
fn since_yesterday_reaches_back_to_friday_on_a_monday() {
    let ev = |secs_ago: i64, kind: &str| Event {
        at: at(secs_ago),
        kind: kind.into(),
        title: kind.into(),
        detail: String::new(),
        runner: None,
        item_id: String::new(),
    };
    let events = vec![
        ev(2 * HOUR, "started"),
        ev(50 * HOUR, "merged"),
        ev(80 * HOUR, "answered"),
    ];
    let s = since_yesterday(&events, NOW);
    let kinds: Vec<&str> = s.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(kinds, vec!["started", "merged"]);
}

#[test]
fn the_capacity_strip() {
    let f = facts();
    let mut held = BTreeMap::new();
    held.insert("Sam Lee".to_string(), 2);
    held.insert("Dana Ortiz".to_string(), 0);
    let r = Room {
        cloud_running: 2,
        cloud_limit: Some(4),
        voyage_limits: 6,
        machines: f.machines.clone(),
        held,
        people: ["Sam Lee", "Dana Ortiz", "Ana Ruiz"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
        tokens_week: 3_400_000,
        laptop_tokens_week: 1_100_000,
        voyages: 3,
        tz: "UTC".into(),
    };
    let t = capacity(&r);
    assert_eq!(
        (t[0].value.as_str(), t[0].of.as_str(), t[0].text.as_str()),
        ("2", "of 4", "Team limit 4 at once")
    );
    assert_eq!(t[1].text, "Online · 0 slots free");
    assert_eq!(t[1].value, "1");
    assert_eq!(t[2].text, "Asleep since 12:00");
    assert_eq!(t[3].text, "Sam has 2 items, Dana 0");
    assert_eq!((t[3].value.as_str(), t[3].of.as_str()), ("1", "of 3"));
    assert_eq!(t[4].value, "3.4M");
    assert_eq!(t[4].text, "Across 3 voyages · 1.1M on laptops");
    for x in &t {
        assert!(!x.text.contains('$'));
    }
}

#[test]
fn for_you_cards_go_to_the_person_they_wait_on() {
    let v = voyage();
    let f = facts();
    let top = top_stuck(&stuck(&v, &f));
    let n = needs_you(&v, &f, &top);
    let dana = foryou_items(
        &v,
        &n,
        "USER#dana",
        "Dana Ortiz",
        "https://helm.example.org",
    );
    let sam = foryou_items(&v, &n, "USER#sam", "Sam Lee", "https://helm.example.org");
    let kinds = |x: &[Value]| {
        x.iter()
            .map(|c| c["kind"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(kinds(&dana), vec!["voyage_question", "voyage_end_check"]);
    assert_eq!(kinds(&sam), vec!["voyage_stuck"]);
    assert_eq!(sam[0]["group"], "fix");
    assert_eq!(
        sam[0]["href"],
        "https://helm.example.org/voyages/detail?id=v1&item=i18"
    );
    assert_eq!(
        dana[0]["title"],
        "ACME-521: How far back should addresses be copied?"
    );
}

#[test]
fn nudges_are_one_per_person_day_and_voyage() {
    let v = voyage();
    let f = facts();
    let n = needs_you(&v, &f, &[]);
    assert_eq!(
        nudge_key("v1", "USER#Sam", "2026-12-14"),
        "VOYAGE_NUDGE#v1#user#sam#2026-12-14"
    );
    assert_ne!(
        nudge_key("v1", "USER#sam", "2026-12-14"),
        nudge_key("v2", "USER#sam", "2026-12-14")
    );
    assert_eq!(
        nudge_text(&v, &n[0]),
        "ACME-521 in Saved addresses at checkout waits for your answer (5 h ago)."
    );
}

#[test]
fn notifications_fire_once_per_moment_and_show_no_detail() {
    let v = voyage();
    let f = facts();
    let top = top_stuck(&stuck(&v, &f));
    let n = needs_you(&v, &f, &top);
    // ACME-518 is on the longest chain.
    let m = moments(&v, &n, &top, &["i18".into(), "i22".into(), "i23".into()]);
    let kinds: Vec<&str> = m.iter().map(|x| x.2).collect();
    assert_eq!(
        kinds,
        vec!["question", "stuck_longest_chain", "end_check_failed"]
    );
    let keys: BTreeSet<&String> = m.iter().map(|x| &x.0).collect();
    assert_eq!(keys.len(), m.len());
    // Off the longest chain, a stuck item doesn't notify.
    let m = moments(&v, &n, &top, &[]);
    assert!(!m.iter().any(|x| x.2 == "stuck_longest_chain"));
    assert_eq!(
        lock_screen(&v, "question"),
        (
            "Saved addresses at checkout".to_string(),
            "A question needs your answer".to_string()
        )
    );
    let msg = chat_message(
        &v,
        "ACME-518",
        "stuck_longest_chain",
        "https://helm.example.org/voyages/detail?id=v1",
    );
    assert_eq!(
        msg,
        "Saved addresses at checkout: An item is stuck (ACME-518). https://helm.example.org/voyages/detail?id=v1"
    );
    for k in MOMENTS {
        assert!(!lock_phrase(k).contains("progress"));
    }
}

#[test]
fn the_digest_goes_to_the_owner_unless_set_and_at_its_hour() {
    let mut v = voyage();
    assert_eq!(digest_to(&v), vec!["USER#dana"]);
    v.settings.digest_to = vec!["USER#sam".into()];
    assert_eq!(digest_to(&v), vec!["USER#sam"]);
    // 15:00 UTC is 10:00 in New York.
    assert!(digest_due(Some(9), "America/New_York", "", NOW));
    assert!(!digest_due(Some(11), "America/New_York", "", NOW));
    assert!(!digest_due(Some(9), "America/New_York", "2026-12-14", NOW));
    assert!(!digest_due(None, "UTC", "", NOW));
    // A voyage started later in the day waits for the next morning.
    assert!(digest_due(Some(9), "America/New_York", "", NOW + 59 * 60));
    assert!(!digest_due(Some(9), "America/New_York", "", NOW + 3600));
    assert!(!worth_a_digest(&[], &[]));
    let (ids, names) = weekly_people(&v);
    assert_eq!(ids, vec!["USER#sam", "USER#dana"]);
    assert_eq!(names, vec!["Dana Ortiz", "Sam Lee"]);
}

#[test]
fn breakdown_quality_and_earned_room() {
    let mut v = voyage();
    for i in v.items.iter_mut() {
        i.state = ItemState::Merged;
    }
    v.items[2].state = ItemState::Reverted;
    let d = |kind: DecisionKind| Decision {
        id: "d".into(),
        kind,
        text: String::new(),
        by: "coderhelm".into(),
        by_name: "CoderHelm".into(),
        approved_by: String::new(),
        at: "2026-12-10T11:00:00Z".into(),
        affects: vec![],
    };
    let date = |s: &str| chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap();
    let q = breakdown_quality(
        &v,
        &[d(DecisionKind::Split), d(DecisionKind::Answer)],
        Some(date("2026-12-22")),
        date("2026-12-24"),
        &BTreeSet::new(),
    );
    assert_eq!((q.items, q.re_splits, q.reverted), (6, 1, 1));
    assert_eq!(q.forecast_error_days, 2);
    assert_eq!(q.line(), "6 items, 1 re-split, 1 reverted");
    assert_eq!(q.forecast_line(), "2 days later than first forecast");
    assert!(!q.clean());
    assert!(q.lesson().is_none());
    let clean = BreakdownQuality {
        items: 6,
        ..BreakdownQuality::default()
    };
    let (n, text) = earned_parallel(&[clean.clone(), clean.clone()], 3);
    assert_eq!(n, 4);
    assert_eq!(
        text,
        "Next voyage: 4 at once, earned: the last 2 voyages merged clean, with no re-splits."
    );
    let messy = BreakdownQuality {
        items: 4,
        re_splits: 2,
        ..BreakdownQuality::default()
    };
    assert_eq!(earned_parallel(&[messy.clone(), messy], 3).0, 2);
    assert_eq!(earned_parallel(&[], 3).0, 3);
    assert!(!text.to_lowercase().contains("lose"));
    let split_heavy = BreakdownQuality {
        items: 5,
        re_splits: 2,
        ..BreakdownQuality::default()
    };
    assert!(split_heavy
        .lesson()
        .unwrap()
        .contains("draft smaller items"));
}

#[test]
fn the_digest_parameters_carry_tokens_never_dollars() {
    let mut v = voyage();
    v.forecast = Forecast {
        likely: "2026-12-22".into(),
        p80: "2026-12-30".into(),
        merged: 7,
        total: 12,
        moved: "1 day later: ACME-518 is on the longest chain.".into(),
        ..Forecast::default()
    };
    let f = facts();
    let top = top_stuck(&stuck(&v, &f));
    let n = needs_you(&v, &f, &top);
    let p = digest_params(
        &v,
        &f,
        &n,
        &top,
        &[],
        "https://helm.example.org/voyages/detail?id=v1",
        "s",
        "u",
        "owner",
    );
    assert_eq!(p["likely"], "Tuesday 22 December");
    assert_eq!(p["p80"], "Wednesday 30 December");
    assert_eq!(p["tokens"], "2.1M");
    assert_eq!(p["budget"], "4M");
    assert_eq!(p["tokens_yesterday"], "310k");
    assert_eq!(
        p["need1_title"],
        "ACME-521: how far back should addresses be copied?"
    );
    assert_eq!(
        p["need1_note"],
        "If nobody answers by Wed 16 Dec 10:00, CoderHelm takes the last 12 months."
    );
    assert_eq!(
        p["stuck1_note"],
        "26 h: checks fail on cart_totals.spec.ts, a test this change doesn't touch. CoderHelm reran it 3 times. 1 item waits on it."
    );
    assert!(!Value::Object(p).to_string().contains('$'));
}

#[test]
fn tokens_read_as_people_say_them() {
    assert_eq!(tokens_text(310_000), "310k");
    assert_eq!(tokens_text(2_100_000), "2.1M");
    assert_eq!(tokens_text(4_000_000), "4M");
    assert_eq!(tokens_text(950), "950");
}

#[test]
fn sync_needs_join_the_computed_ones() {
    let v = voyage();
    let f = facts();
    let mine = needs_you(&v, &f, &[]);
    let n = |kind: &str, item: &str, title: &str| NeedsYou {
        kind: kind.into(),
        item_id: item.into(),
        item_key: String::new(),
        item_title: String::new(),
        title: title.into(),
        text: "From Jira.".into(),
        when: String::new(),
        actions: vec![],
        question_id: String::new(),
        waits_on: String::new(),
    };
    let merged = merge_sync_needs(
        mine.clone(),
        vec![
            n("conflict", "i22", "Changed in both places"),
            n("ticket_deleted", "i23", ""),
            n("scope_proposal", "", "1 new item proposed"),
        ],
        &v.owner_name,
    );
    assert_eq!(merged.len(), mine.len() + 3);
    let deleted = merged.iter().find(|x| x.item_id == "i23").unwrap();
    assert_eq!(deleted.kind, "conflict");
    assert_eq!(deleted.title, "Its ticket was deleted");
    assert_eq!(deleted.actions[0].id, "recreate");
    assert_eq!(deleted.waits_on, "Dana Ortiz");
    // The same entry twice is shown once.
    let again = merge_sync_needs(
        merged.clone(),
        vec![n("conflict", "i22", "Changed in both places")],
        "Dana Ortiz",
    );
    assert_eq!(again.len(), merged.len());
}

#[test]
fn the_team_zone_is_the_owners_then_the_schedules_then_utc() {
    let sch = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(
        pick_zone(Some("Europe/Madrid"), &sch(&["America/New_York"])),
        "Europe/Madrid"
    );
    assert_eq!(
        pick_zone(
            Some("Mars/Base"),
            &sch(&["America/New_York", "UTC", "America/New_York", "Asia/Tokyo"])
        ),
        "America/New_York"
    );
    assert_eq!(pick_zone(None, &sch(&["", "Nowhere"])), "UTC");
    assert_eq!(pick_zone(Some(""), &[]), "UTC");
}

#[test]
fn the_weekly_is_monday_at_the_digest_hour_once_a_week() {
    let mut v = voyage();
    // NOW is Monday 15:00 UTC, 10:00 in New York.
    assert_eq!(
        weekly_due(&v, "America/New_York", "", NOW).as_deref(),
        Some("2026-W51")
    );
    assert_eq!(weekly_due(&v, "America/New_York", "2026-W51", NOW), None);
    // Tuesday is not Monday.
    assert_eq!(weekly_due(&v, "UTC", "", NOW + DAY), None);
    // Before the hour.
    v.settings.digest_hour = Some(11);
    assert_eq!(weekly_due(&v, "America/New_York", "", NOW), None);
    v.settings.weekly = false;
    assert_eq!(weekly_due(&v, "UTC", "", NOW), None);
}

#[test]
fn the_weekly_names_the_forecast_waits_and_this_weeks_merges() {
    let mut v = voyage();
    v.forecast = Forecast {
        likely: "2026-12-22".into(),
        p80: "2026-12-30".into(),
        merged: 7,
        total: 12,
        ..Forecast::default()
    };
    let f = facts();
    let n = needs_you(&v, &f, &[]);
    let ev = |secs_ago: i64, title: &str| Event {
        at: at(secs_ago),
        kind: "merged".into(),
        title: title.into(),
        detail: String::new(),
        runner: None,
        item_id: String::new(),
    };
    let events = vec![
        ev(2 * DAY, "ACME-520 Edit and remove an address"),
        ev(9 * DAY, "ACME-513 Addresses API"),
    ];
    let p = weekly_params(
        &v,
        &n,
        &events,
        NOW,
        "UTC",
        "https://helm.example.org/voyages/detail?id=v1",
        "s",
        "u",
    );
    assert_eq!(p["likely"], "Tuesday 22 December");
    assert_eq!(p["week"], "The week to Monday 14 December");
    assert_eq!(p["merged_week"], 1);
    assert_eq!(p["merged1_title"], "ACME-520 Edit and remove an address");
    assert_eq!(p["need1_note"], "Waits on Dana Ortiz");
    assert!(!Value::Object(p).to_string().contains('$'));
}

#[test]
fn a_person_who_unsubscribed_gets_no_digest() {
    let mut v = voyage();
    v.settings.digest_to = vec!["USER#dana".into(), "USER#sam".into()];
    let off: BTreeSet<String> = ["USER#sam".to_string()].into();
    assert_eq!(digest_recipients(&v, &off), vec!["USER#dana"]);
    assert_eq!(digest_off_sk("USER#sam"), "VOYAGE_DIGEST_OFF#USER#sam");
}

#[test]
fn the_digest_counts_as_sent_only_when_an_email_went() {
    assert_eq!(digest_mark("2026-12-14", "2026-12-15", 1, 2), "2026-12-15");
    assert_eq!(
        digest_mark("2026-12-14", "2026-12-15", 0, 2),
        "2026-12-14",
        "a failed send leaves yesterday's mark, so the next tick sends today's"
    );
    assert_eq!(
        digest_mark("", "2026-12-15", 0, 0),
        "2026-12-15",
        "no one to send to"
    );
}
