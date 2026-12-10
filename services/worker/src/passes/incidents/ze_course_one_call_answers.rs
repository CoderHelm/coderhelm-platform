//! ze. Navigator's engine and the brain that reads the code were built apart. The
//! page showed every fact and every rule a person had written, and nothing
//! that came from reading the plans and pull requests: no order, no stuck
//! work, no suggestions.
//!
//! Guarantee: one call of the wired answer (`course_wire::answer`, which every
//! surface asks: the page, the MCP tools, Chat and For you) gives the inferred
//! rules with the lines that prove them, the stuck items with a reason and one
//! thing to do, and the suggestions, from the team's own records. The reader
//! is asked again only for a plan or a pull request whose head moved. What
//! another team stored, even under a key of this team's sprint, never reaches
//! the answer. An action on a ticket is offered only where the viewer's proven
//! Jira link makes it theirs.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::course_facts::{
    self as cf, ChangeFacts, Fact, FactKind, FileRef, Person, Source, TicketInfo, Viewer,
};
use common::course_model::{PrFact, RuleKind};
use common::course_suggest::Accept;
use common::course_view::{Board, Input, PrIn, RawItem, RunIn, SprintMeta};
use common::course_wire::{self, TeamRead};
use common::pr_history::History;
use common::pr_record::{PrRecord, ReviewEvent};
use serde_json::Value;

/// A Thursday, 12:00 UTC.
const NOW: i64 = 1_796_904_000;
const DAY: i64 = 86_400;

fn raw(key: &str, title: &str, category: &str, account: &str, name: &str) -> RawItem {
    RawItem {
        key: key.into(),
        title: title.into(),
        status: match category {
            "new" => "To Do".into(),
            _ => "In Progress".into(),
        },
        category: category.into(),
        assignee_id: account.into(),
        assignee_name: name.into(),
        description_len: 240,
        status_since: NOW - 4 * DAY,
        ..RawItem::default()
    }
}

fn pr(
    repo: &str,
    n: u64,
    ticket: &str,
    head: &str,
    review: &str,
    since: i64,
    files: &[&str],
) -> PrIn {
    PrIn {
        fact: PrFact {
            repo: repo.into(),
            number: n,
            url: format!("https://github.com/{repo}/pull/{n}"),
            state: "open".into(),
            review: review.into(),
            checks: "passing".into(),
            head_sha: head.into(),
            merge_sha: None,
            opened_at: since,
            review_requested_at: since,
            approved_at: 0,
            reviewed_at: 0,
            checks_red_since: 0,
            last_push_at: since,
            merged_at: 0,
            files: files.iter().map(|f| f.to_string()).collect(),
            reviewers: vec!["ana-dev".into()],
        },
        tickets: vec![ticket.into()],
        ready_at: since,
    }
}

fn record(repo: &str, n: u64, author: &str, head: &str) -> PrRecord {
    PrRecord {
        repo: repo.into(),
        number: n,
        status: "open".into(),
        author: author.into(),
        head_sha: head.into(),
        requested: vec!["ana-dev".into()],
        ..PrRecord::default()
    }
}

fn fact(kind: FactKind, key: &str, path: &str, quote: &str) -> Fact {
    Fact {
        kind,
        key: key.into(),
        repo: "acme/api".into(),
        path: path.into(),
        line: Some(12),
        quote: quote.into(),
    }
}

fn changes(
    item: &str,
    source: Source,
    head: &str,
    adds: Vec<Fact>,
    uses: Vec<Fact>,
    file: &str,
) -> ChangeFacts {
    ChangeFacts {
        item: item.into(),
        source,
        head: head.into(),
        schema: cf::SCHEMA,
        adds,
        uses,
        files: vec![FileRef {
            repo: "acme/api".into(),
            path: file.into(),
        }],
        graph_read: true,
        read_at: NOW - DAY,
        ..ChangeFacts::default()
    }
}

/// A stored row, as the settings table returns it.
fn row(team: &str, f: &ChangeFacts) -> HashMap<String, AttributeValue> {
    let s = |v: &str| AttributeValue::S(v.to_string());
    HashMap::from([
        ("pk".to_string(), s(&cf::pk(team))),
        ("sk".to_string(), s(&cf::sk(&f.item, f.source))),
        ("team_id".to_string(), s(team)),
        ("head".to_string(), s(&f.head)),
        ("body".to_string(), s(&serde_json::to_string(f).unwrap())),
    ])
}

fn history() -> Vec<History> {
    vec![History {
        repo: "acme/api".into(),
        number: 300,
        author: "ben-dev".into(),
        author_type: "person".into(),
        files: vec!["api/payments/retry.ts".into()],
        merged: true,
        merged_at: NOW - 20 * DAY,
        ready_at: NOW - 21 * DAY,
        review_log: vec![ReviewEvent {
            who: "dana-dev".into(),
            state: "APPROVED".into(),
            at: NOW - 20 * DAY,
            human: true,
            ..ReviewEvent::default()
        }],
        ..History::default()
    }]
}

/// The ACME team's sprint: ACME-239 adds a column in a migration, ACME-247
/// reads it, ACME-245 waits three days for a review, ACME-251 has no plan.
fn acme_input() -> Input {
    Input {
        team_id: "TEAM#acme".into(),
        board: Board {
            id: "ACME".into(),
            name: "Acme".into(),
            kind: "scrum".into(),
        },
        sprint: Some(SprintMeta {
            id: "24".into(),
            name: "Sprint 24".into(),
            start: NOW - 8 * DAY,
            end: NOW + 3 * DAY,
        }),
        site: "https://acme.example.com".into(),
        read_at: NOW,
        raw: vec![
            raw(
                "ACME-239",
                "Add the delivery column to orders",
                "indeterminate",
                "acct-marco",
                "Marco Diaz",
            ),
            raw(
                "ACME-247",
                "Read the new orders column",
                "indeterminate",
                "acct-nam",
                "Nam",
            ),
            raw(
                "ACME-245",
                "Retry failed card payments",
                "indeterminate",
                "acct-priya",
                "Priya Raman",
            ),
            raw(
                "ACME-251",
                "Email receipt shows saved address",
                "new",
                "",
                "",
            ),
        ],
        runs: vec![RunIn {
            ticket: "ACME-247".into(),
            repo: "acme/api".into(),
            created_at: NOW - 2 * DAY,
            ..RunIn::default()
        }],
        prs: vec![
            pr(
                "acme/api",
                409,
                "ACME-239",
                "h409",
                "requested",
                NOW - DAY,
                &["db/migrations/0042.sql"],
            ),
            pr(
                "acme/api",
                412,
                "ACME-245",
                "h412",
                "requested",
                NOW - 3 * DAY,
                &["api/payments/retry.ts"],
            ),
        ],
        ..Input::default()
    }
}

fn acme_rows() -> Vec<HashMap<String, AttributeValue>> {
    vec![
        row(
            "TEAM#acme",
            &changes(
                "ACME-239",
                Source::Diff,
                "h409",
                vec![fact(
                    FactKind::Column,
                    "orders.delivery_window",
                    "db/migrations/0042.sql",
                    "ALTER TABLE orders ADD COLUMN delivery_window text",
                )],
                vec![],
                "db/migrations/0042.sql",
            ),
        ),
        row(
            "TEAM#acme",
            &changes(
                "ACME-247",
                Source::Plan,
                "p247",
                vec![],
                vec![fact(
                    FactKind::Column,
                    "orders.delivery_window",
                    "api/orders/list.ts",
                    "select delivery_window from orders",
                )],
                "api/orders/list.ts",
            ),
        ),
    ]
}

fn read_of(input: Input, rows: Vec<HashMap<String, AttributeValue>>) -> TeamRead {
    let tickets = input
        .raw
        .iter()
        .map(|r| {
            (
                r.key.clone(),
                TicketInfo {
                    description: "A clear ticket with acceptance criteria.".into(),
                    issue_type: "Story".into(),
                    repos: vec!["acme/api".into()],
                    repo_source: "label".into(),
                    ..TicketInfo::default()
                },
            )
        })
        .collect();
    TeamRead {
        input,
        viewer: Viewer {
            login: "nam".into(),
            jira_account: Some("acct-nam".into()),
        },
        tickets,
        records: vec![
            record("acme/api", 409, "marco-dev", "h409"),
            record("acme/api", 412, "priya-dev", "h412"),
        ],
        history: history(),
        fact_rows: rows,
        ..TeamRead::default()
    }
}

fn list<'a>(v: &'a Value, k: &str) -> &'a Vec<Value> {
    v[k].as_array().unwrap_or_else(|| panic!("{k} is a list"))
}

#[test]
fn one_call_gives_the_inferred_order_with_its_evidence_the_stuck_work_and_the_suggestions() {
    let read = read_of(acme_input(), acme_rows());
    let a = course_wire::answer(&read, NOW);
    let v = &a.value;

    // The order read from the code: ACME-247 reads a column ACME-239's
    // migration adds, so it is deployed after it, with both lines.
    let order = list(v, "suggestions")
        .iter()
        .find(|s| s["kind"] == "order" && s["text"].as_str().unwrap_or("").contains("ACME-247"))
        .unwrap_or_else(|| panic!("an order suggestion: {}", v["suggestions"]));
    let evidence = order["evidence"].as_array().unwrap();
    let text: Vec<&str> = evidence.iter().filter_map(|e| e["text"].as_str()).collect();
    assert!(
        text.iter()
            .any(|t| t.contains("ACME-239 adds") && t.contains("orders.delivery_window")),
        "{text:?}"
    );
    assert!(
        text.iter()
            .any(|t| t.contains("ACME-247 uses") && t.contains("orders.delivery_window")),
        "{text:?}"
    );
    assert!(evidence
        .iter()
        .any(|e| e["path"] == "db/migrations/0042.sql" && e["repo"] == "acme/api"));
    let rule = a
        .brain
        .analysis(&a.facts)
        .rules
        .into_iter()
        .find(|r| r.kind == RuleKind::DeployAfter)
        .expect("a deploy_after rule");
    assert_eq!(
        (rule.subject.as_str(), rule.object.as_deref()),
        ("ACME-247", Some("ACME-239"))
    );
    // It is a suggestion until a person accepts it: nothing is enforced.
    assert!(list(v, "rules").is_empty());

    // The stuck work, with the reason in numbers and one thing to do.
    let stuck = list(v, "stuck")
        .iter()
        .find(|s| s["key"] == "ACME-245" && s["kind"] == "review_waiting")
        .unwrap_or_else(|| panic!("a stuck review: {}", v["stuck"]));
    assert!(stuck["reason"].as_str().unwrap().contains("412"), "{stuck}");
    assert_eq!(stuck["action"]["kind"], "ask_review");

    // The suggestion to ask a specific reviewer names who reviewed those files.
    let ask = list(v, "suggestions")
        .iter()
        .find(|s| s["kind"] == "unblock")
        .unwrap_or_else(|| panic!("an unblock suggestion: {}", v["suggestions"]));
    assert!(ask["text"].as_str().unwrap().contains("dana-dev"), "{ask}");

    // An item nobody has planned says its order is not known, never a guess.
    assert_eq!(v["unplanned"], serde_json::json!(["ACME-245", "ACME-251"]));
    // The page gets one short line with the count, never the keys in a wall.
    assert_eq!(v["unplanned_count"], 2);
    assert!(list(v, "unknowns").iter().any(|u| {
        let u = u.as_str().unwrap_or("");
        u.contains("2 of 4 have no plan yet, so their order is a guess") && !u.contains("ACME-251")
    }));
    // The forecast comes from the team's own history, and says when it has none.
    assert_eq!(v["forecast"]["total"], 4);
    assert!(v["forecast"]["unknown_items"].is_array());
}

#[test]
fn an_action_on_a_ticket_is_offered_only_where_the_proven_link_makes_it_the_viewers() {
    let read = read_of(acme_input(), acme_rows());
    let a = course_wire::answer(&read, NOW);
    let give = |t: &str| Accept::Give { ticket: t.into() };
    // ACME-247 is assigned to the viewer's proven account; ACME-245 is Priya's.
    assert!(a.brain.authorize(&a.facts, &give("ACME-247")).is_ok());
    let refused = a.brain.authorize(&a.facts, &give("ACME-245")).unwrap_err();
    assert!(refused.contains("Priya Raman"), "{refused}");
    // The same board for a viewer with no proven link: a person's ticket is not theirs.
    let mut unlinked = read_of(acme_input(), acme_rows());
    unlinked.viewer.jira_account = None;
    let b = course_wire::answer(&unlinked, NOW);
    assert!(b.brain.authorize(&b.facts, &give("ACME-247")).is_err());
    // Asking a reviewer is a GitHub request, never a Jira write.
    let ask = Accept::AskReview {
        repo: "acme/api".into(),
        number: 412,
        reviewer: "dana-dev".into(),
        ticket: "ACME-245".into(),
    };
    assert!(b.brain.authorize(&b.facts, &ask).is_ok());
}

#[test]
fn what_another_team_stored_never_reaches_the_answer_even_under_this_teams_keys() {
    // Globex stored facts under a key that is also in ACME's sprint: if the
    // row were read, ACME-251 would be ordered after ACME-239.
    let mut leak = changes(
        "ACME-251",
        Source::Plan,
        "px",
        vec![],
        vec![fact(
            FactKind::Column,
            "orders.delivery_window",
            "api/leak.ts",
            "leaked",
        )],
        "api/leak.ts",
    );
    leak.read_at = NOW;
    let globex_row = row("TEAM#globex", &leak);
    let mut rows = acme_rows();
    rows.push(globex_row.clone());
    let acme = course_wire::answer(&read_of(acme_input(), rows.clone()), NOW);
    let all = acme.value.to_string();
    assert!(
        !all.contains("leaked"),
        "another team's facts reached ACME: {all}"
    );
    assert!(!all.contains("api/leak.ts"));
    // The row is Globex's and no one else's.
    assert_eq!(course_wire::team_rows("TEAM#acme", &rows).len(), 2);
    assert_eq!(course_wire::team_rows("TEAM#globex", &rows).len(), 1);
    assert!(course_wire::team_rows("", &rows).is_empty());

    // Globex's own board sees its row and none of ACME's.
    let mut globex = acme_input();
    globex.team_id = "TEAM#globex".into();
    globex.raw = vec![
        raw(
            "GLX-9",
            "Show the delivery window",
            "indeterminate",
            "acct-gus",
            "Gus",
        ),
        raw(
            "ACME-251",
            "Globex's ticket under a key like ACME's",
            "new",
            "",
            "",
        ),
    ];
    globex.runs.clear();
    globex.prs.clear();
    let g = course_wire::answer(&read_of(globex, rows), NOW);
    let keys: Vec<&str> = list(&g.value, "items")
        .iter()
        .filter_map(|i| i["key"].as_str())
        .collect();
    assert_eq!(keys, ["GLX-9", "ACME-251"]);
    let g_text = g.value.to_string();
    assert!(
        !g_text.contains("db/migrations/0042.sql"),
        "ACME's facts reached Globex"
    );
    assert!(
        !g_text.contains("ACME-239"),
        "ACME's tickets reached Globex"
    );
}

#[test]
fn the_reader_is_asked_again_only_for_a_plan_or_a_pull_request_whose_head_moved() {
    let read = read_of(acme_input(), acme_rows());
    let queued = course_wire::queue_items(&read, &Default::default());
    let by: HashMap<&str, _> = queued.iter().map(|i| (i.key.as_str(), i)).collect();
    // ACME-239's pull request head is the one already read: nothing to ask.
    assert!(!by.contains_key("ACME-239"), "{queued:?}");
    // ACME-247's plan was read after its run last moved: nothing to ask.
    assert!(!by.contains_key("ACME-247"), "{queued:?}");
    // ACME-245's pull request was never read.
    let item = by["ACME-245"];
    assert_eq!(
        (
            item.pr_repo.as_str(),
            item.pr_number,
            item.pr_head_sha.as_str()
        ),
        ("acme/api", 412, "h412")
    );
    assert!(!item.plan, "it has no run, so there is no plan to read");
    // A new head on ACME-239's pull request asks for a read again.
    let mut moved = read_of(acme_input(), acme_rows());
    moved.records[0].head_sha = "h409b".into();
    moved.input.prs[0].fact.head_sha = "h409b".into();
    let again = course_wire::queue_items(&moved, &Default::default());
    assert!(again
        .iter()
        .any(|i| i.key == "ACME-239" && i.pr_head_sha == "h409b"));
    // Done items are never read, and a message holds at most the worker's limit.
    let many: Vec<_> = (0..130)
        .map(|n| common::messages::CourseFactsItem {
            key: format!("ACME-{n}"),
            ..Default::default()
        })
        .collect();
    let msgs = course_wire::messages("TEAM#acme", 7, many);
    assert_eq!(
        msgs.iter().map(|m| m.items.len()).collect::<Vec<_>>(),
        [60, 60, 10]
    );
}

#[test]
fn the_assignee_login_is_known_only_for_the_viewers_own_proven_tickets() {
    let read = read_of(acme_input(), acme_rows());
    let people = course_wire::people_of(&read.input, &read.viewer);
    assert_eq!(
        people["ACME-247"],
        Person {
            account_id: "acct-nam".into(),
            login: "nam".into()
        }
    );
    assert_eq!(
        people["ACME-245"].login, "",
        "someone else's ticket has no guessed login"
    );
    assert!(!people.contains_key("ACME-251"), "no assignee, no person");
}
