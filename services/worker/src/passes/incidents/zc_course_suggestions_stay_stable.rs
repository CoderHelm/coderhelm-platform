//! zc. A suggestion list that reshuffles on every visit, comes back after it
//! was dismissed, or offers a person someone else's ticket is noise. Navigator's
//! suggestions come from the same facts as its order and its stuck work.
//!
//! Guarantee: a suggestion's id is the same for the same facts and changes only
//! when a fact it rests on changes; time passing alone changes nothing. "Not
//! now" hides a suggestion until its fingerprint changes, and a changed fact
//! brings it back. Every suggestion has evidence and one typed action whose
//! payload is checked before anything runs. A suggestion never offers a
//! Jira action on a ticket that is another person's, and accepting is checked
//! again from the facts. The reviewer asked is the person with recent history
//! on the files and the fewest reviews waiting; with no such person, nobody is
//! named.

use common::course_facts::{
    Assignee, AssigneeKind, Board, PrFacts, ReviewedFile, ReviewerCandidate, Stage, Viewer,
};
use common::course_model::Suggestion;
use common::course_suggest::{authorize, choose_reviewer, parse_action, suggest, Accept};

use super::za_course_order_from_the_code::sprint;

const NOW: i64 = 1_796_904_000;

fn facts() -> Board {
    let mut f = sprint();
    f.viewer = Some(Viewer {
        login: "nam".into(),
        jira_account: Some("acct-nam".into()),
    });
    f
}

fn ids(s: &[Suggestion]) -> Vec<String> {
    s.iter().map(|s| s.id.clone()).collect()
}

#[test]
fn the_same_facts_give_the_same_ids_in_the_same_order_whenever_they_are_read() {
    let a = suggest(&facts(), NOW);
    assert!(!a.is_empty());
    assert_eq!(ids(&a), ids(&suggest(&facts(), NOW)));
    assert_eq!(ids(&a), ids(&suggest(&facts(), NOW + 5 * 3_600)));
    assert!(a
        .iter()
        .all(|s| !s.evidence.is_empty() && !s.why.is_empty()));
}

#[test]
fn not_now_hides_a_suggestion_until_its_facts_change() {
    let base = facts();
    let all = suggest(&base, NOW);
    let order = all
        .iter()
        .find(|s| s.kind == "order" && s.keys.contains(&"ACME-246".to_string()))
        .expect("the endpoint order")
        .clone();
    let mut hidden = base.clone();
    hidden
        .dismissed
        .push((order.id.clone(), order.fingerprint.clone()));
    assert!(!ids(&suggest(&hidden, NOW)).contains(&order.id));
    // Still hidden a day later: nothing about it changed.
    assert!(!ids(&suggest(&hidden, NOW + 86_400)).contains(&order.id));
    // The endpoint moves to another file: the evidence changed, so it returns.
    let mut moved = hidden.clone();
    let c = moved.changes.get_mut("ACME-246").unwrap();
    c.adds
        .iter_mut()
        .for_each(|a| a.path = "api/orders/v2/eta.ts".into());
    let back = suggest(&moved, NOW);
    let again = back
        .iter()
        .find(|s| s.kind == "order" && s.keys.contains(&"ACME-246".to_string()))
        .expect("back after the facts changed");
    assert_ne!(again.id, order.id);
    assert!(again.evidence[0].text.contains("api/orders/v2/eta.ts"));
}

#[test]
fn an_order_suggestion_carries_a_checked_add_rule_action() {
    let s = suggest(&facts(), NOW);
    let o = s
        .iter()
        .find(|s| s.kind == "order" && s.text == "Start ACME-247 after ACME-246 merges")
        .expect("an order suggestion");
    assert_eq!(o.action.kind, "add_rule");
    match parse_action(&o.action).unwrap() {
        Accept::AddRule { rule, .. } => {
            assert_eq!(rule.subject, "ACME-247");
            assert_eq!(rule.object.as_deref(), Some("ACME-246"));
        }
        other => panic!("{other:?}"),
    }
    let mut broken = o.action.clone();
    broken.payload = serde_json::json!({"kind": "start_after"});
    assert!(
        parse_action(&broken).is_err(),
        "a payload that lacks its subject is refused"
    );
}

#[test]
fn the_unplanned_ticket_is_asked_to_be_planned_never_ordered() {
    let s = suggest(&facts(), NOW);
    assert!(s
        .iter()
        .all(|s| !s.keys.contains(&"ACME-260".to_string()) || s.kind != "order"));
    // One ticket alone is not worth a "plan these" line; two are.
    let mut f = facts();
    f.items.push(super::za_course_order_from_the_code::item(
        "ACME-261",
        "Carrier docs",
        Stage::ToPlan,
    ));
    let s = suggest(&f, NOW);
    let p = s
        .iter()
        .find(|s| s.text.ends_with("to learn their order"))
        .expect("plan these");
    assert_eq!(p.keys, vec!["ACME-260", "ACME-261"]);
    assert_eq!(p.action.kind, "plan");
}

#[test]
fn nothing_is_offered_as_an_action_on_someone_elses_ticket() {
    let mut f = facts();
    let sam = Assignee {
        kind: AssigneeKind::Person,
        name: "Sam".into(),
        account_id: "acct-sam".into(),
        login: "sam".into(),
    };
    for i in f.items.iter_mut() {
        i.assignee = sam.clone();
    }
    let s = suggest(&f, NOW);
    for s in &s {
        assert!(
            !matches!(
                s.action.kind.as_str(),
                "give" | "plan" | "start" | "split" | "move_out"
            ),
            "{} offers {} on Sam's ticket",
            s.text,
            s.action.kind
        );
        if s.action.kind == "add_rule" {
            assert_eq!(
                s.action.payload["jira_link"], false,
                "no Jira write for Nam"
            );
        }
    }
    let err = authorize(
        &f,
        &Accept::Start {
            tickets: vec!["ACME-247".into()],
        },
    )
    .unwrap_err();
    assert!(err.contains("Sam's ticket"), "{err}");
    // Sam, proven, may.
    f.viewer = Some(Viewer {
        login: "sam".into(),
        jira_account: Some("acct-sam".into()),
    });
    assert!(authorize(
        &f,
        &Accept::Start {
            tickets: vec!["ACME-247".into()]
        }
    )
    .is_ok());
}

#[test]
fn the_reviewer_is_who_reviewed_the_files_with_the_fewest_waiting() {
    let f = {
        let mut f = facts();
        let seen = |at| {
            vec![ReviewedFile {
                repo: "acme/api".into(),
                path: "api/orders/list.ts".into(),
                pr: 388,
                at,
            }]
        };
        f.reviewers = vec![
            ReviewerCandidate {
                login: "dana".into(),
                waiting: 3,
                reviewed: seen(NOW - 86_400),
            },
            ReviewerCandidate {
                login: "lee".into(),
                waiting: 1,
                reviewed: seen(NOW - 5 * 86_400),
            },
            ReviewerCandidate {
                login: "stale".into(),
                waiting: 0,
                reviewed: seen(NOW - 300 * 86_400),
            },
            ReviewerCandidate {
                login: "newbie".into(),
                waiting: 0,
                reviewed: vec![],
            },
        ];
        f
    };
    let pr = PrFacts {
        repo: "acme/api".into(),
        number: 412,
        author: "coderhelm[bot]".into(),
        files: vec!["api/orders/list.ts".into()],
        ..Default::default()
    };
    let c = choose_reviewer(&f, &pr, NOW).unwrap();
    assert_eq!(c.login, "lee");
    assert!(c.line.contains("reviewed api/orders/list.ts last"));
    let elsewhere = PrFacts {
        files: vec!["web/src/Footer.tsx".into()],
        ..pr
    };
    assert!(
        choose_reviewer(&f, &elsewhere, NOW).is_none(),
        "no history, no name"
    );
}
