//! za. Sprint order was kept in people's heads. A column's migration and the
//! list that reads it went out in the wrong order, and a page that calls a
//! new endpoint was built before the endpoint merged. Navigator now reads what
//! each item's plan and pull request add and use, and proposes the order, with
//! the lines that prove it.
//!
//! The scenario is one invented monorepo: `acme/api` (orders service, with
//! `db/migrations`) and `acme/web` (the storefront), and a sprint of six
//! tickets. A pull request's patches are read by the real pattern reader; a
//! plan is read through the real reply check, from a recorded model reply.
//!
//! Guarantee: an endpoint one item adds and another calls gives `start_after`;
//! a column a migration adds and another reads gives `deploy_after`; items with
//! nothing in common give `parallel_with`; two items changing one file give a
//! conflict and never `parallel_with`; a ticket with no plan gets no edge and
//! no claim; a fact the model cannot quote from the plan is dropped. Every rule
//! names the repository, the file and the thing.

use common::course_facts::{
    self as cf, Assignee, AssigneeKind, Board, ChangeFacts, ItemFacts, PlanFacts, PrFacts, Stage,
};
use common::course_infer::analyze;
use common::course_model::{Condition, RuleKind};
use serde_json::json;

pub(super) fn item(key: &str, title: &str, stage: Stage) -> ItemFacts {
    ItemFacts {
        key: key.into(),
        title: title.into(),
        url: format!("https://acme.example.test/browse/{key}"),
        stage,
        jira_category: if stage == Stage::ToPlan {
            "new".into()
        } else {
            "indeterminate".into()
        },
        jira_status: "In progress".into(),
        assignee: Assignee {
            kind: AssigneeKind::Coderhelm,
            name: "CoderHelm".into(),
            ..Default::default()
        },
        plan: PlanFacts::default(),
        ..Default::default()
    }
}

fn patch(lines: &[&str]) -> String {
    let mut s = String::from("@@ -0,0 +1,12 @@\n");
    for l in lines {
        s.push('+');
        s.push_str(l);
        s.push('\n');
    }
    s
}

/// ACME-239's pull request: the migration, read by patterns from its patch.
pub(super) fn migration_facts() -> ChangeFacts {
    let mut f = cf::facts_from_patches(
        "acme/api",
        &[(
            "db/migrations/0042_delivery_window.sql".to_string(),
            patch(&["ALTER TABLE orders", "  ADD COLUMN delivery_window text;"]),
        )],
    );
    f.item = "ACME-239".into();
    f.head = "9f1c2aa".into();
    f.graph_read = true;
    f
}

/// ACME-246's pull request: the new endpoint, read by patterns.
pub(super) fn endpoint_facts() -> ChangeFacts {
    let mut f = cf::facts_from_patches(
        "acme/api",
        &[(
            "api/orders/eta.ts".to_string(),
            patch(&["router.get('/orders/:id/eta', etaHandler);"]),
        )],
    );
    f.item = "ACME-246".into();
    f.head = "77be0d1".into();
    f.graph_read = true;
    f
}

/// A plan, read through the real reply check from a recorded model reply.
pub(super) fn plan_facts(key: &str, repo: &str, tasks: &str, reply: &str) -> ChangeFacts {
    let input = cf::Input::for_plan(key, repo, tasks, "");
    let mut f = cf::parse_reply(reply, &input, 1_796_000_000)
        .expect("the reply holds facts")
        .facts;
    f.graph_read = true;
    f
}

const LIST_PLAN: &str = "## acme/web\n\
- [ ] Call `GET /orders/:id/eta` from web/src/orders/OrderList.tsx and show it\n\
## acme/api\n\
- [ ] Select orders.delivery_window in api/orders/list.ts and return it\n";

fn list_reply() -> String {
    json!({
        "adds": [],
        "uses": [
            {"kind": "endpoint", "key": "GET /orders/:id/eta", "path": "web/src/orders/OrderList.tsx", "repo": "acme/web",
             "quote": "Call `GET /orders/:id/eta` from web/src/orders/OrderList.tsx"},
            {"kind": "column", "key": "orders.delivery_window", "path": "api/orders/list.ts", "repo": "acme/api",
             "quote": "Select orders.delivery_window in api/orders/list.ts"}
        ],
        "removes": [],
        "files": [
            {"path": "web/src/orders/OrderList.tsx", "repo": "acme/web"},
            {"path": "api/orders/list.ts", "repo": "acme/api"}
        ]
    })
    .to_string()
}

fn footer_facts() -> ChangeFacts {
    plan_facts(
        "ACME-250",
        "acme/web",
        "## acme/web\n- [ ] Change the footer copy in web/src/Footer.tsx\n",
        r#"{"adds":[],"uses":[],"removes":[],"files":[{"path":"web/src/Footer.tsx","repo":"acme/web"}]}"#,
    )
}

fn sorting_facts() -> ChangeFacts {
    plan_facts(
        "ACME-251",
        "acme/api",
        "## acme/api\n- [ ] Fix the sort order in api/orders/list.ts\n",
        r#"{"adds":[],"uses":[],"removes":[],"files":[{"path":"api/orders/list.ts","repo":"acme/api"}]}"#,
    )
}

/// The sprint, with every plan and pull request read.
pub(super) fn sprint() -> Board {
    let mut f = Board {
        team: "team-acme".into(),
        ..Default::default()
    };
    f.items = vec![
        item("ACME-239", "Delivery windows on orders", Stage::InReview),
        item("ACME-246", "ETA endpoint", Stage::Building),
        item(
            "ACME-247",
            "Show ETA and window in the order list",
            Stage::Ready,
        ),
        item("ACME-250", "Update the footer copy", Stage::Ready),
        item("ACME-251", "Fix the order list sort", Stage::Ready),
        item("ACME-260", "Carrier labels", Stage::ToPlan),
    ];
    f.items[0].prs = vec![PrFacts {
        repo: "acme/api".into(),
        number: 412,
        state: "open".into(),
        ..Default::default()
    }];
    for c in [
        migration_facts(),
        endpoint_facts(),
        plan_facts("ACME-247", "acme/web", LIST_PLAN, &list_reply()),
        footer_facts(),
        sorting_facts(),
    ] {
        f.changes.insert(c.item.clone(), c);
    }
    f.history
        .deploys
        .insert("acme/api".into(), ["production".to_string()].into());
    f
}

#[test]
fn an_endpoint_added_by_one_item_and_called_by_another_is_a_start_after_with_evidence() {
    let inf = analyze(&sprint());
    let r = inf
        .rules
        .iter()
        .find(|r| r.kind == RuleKind::StartAfter && r.subject == "ACME-247")
        .expect("ACME-247 starts after the endpoint's item");
    assert_eq!(r.object.as_deref(), Some("ACME-246"));
    assert_eq!(r.condition, Some(Condition::Merged));
    let adds = &r.evidence[0];
    assert!(adds
        .text
        .starts_with("ACME-246 adds endpoint GET /orders/{}/eta"));
    assert_eq!(adds.repo.as_deref(), Some("acme/api"));
    assert_eq!(adds.path.as_deref(), Some("api/orders/eta.ts"));
    let uses = &r.evidence[1];
    assert!(uses.text.starts_with("ACME-247 uses endpoint"));
    assert_eq!(uses.path.as_deref(), Some("web/src/orders/OrderList.tsx"));
    assert_eq!(uses.repo.as_deref(), Some("acme/web"));
}

#[test]
fn a_column_a_migration_adds_and_another_item_reads_is_a_deploy_after() {
    let inf = analyze(&sprint());
    let r = inf
        .rules
        .iter()
        .find(|r| r.kind == RuleKind::DeployAfter)
        .expect("a deploy order");
    assert_eq!(
        (r.subject.as_str(), r.object.as_deref()),
        ("ACME-247", Some("ACME-239"))
    );
    assert_eq!(r.condition, Some(Condition::InProduction));
    assert!(r.evidence[0].text.contains("orders.delivery_window"));
    assert_eq!(
        r.evidence[0].path.as_deref(),
        Some("db/migrations/0042_delivery_window.sql")
    );
    assert!(r.evidence[1].text.contains("api/orders/list.ts"));
}

#[test]
fn items_with_nothing_in_common_are_proposed_in_parallel() {
    let inf = analyze(&sprint());
    let pairs: Vec<(String, String)> = inf
        .rules
        .iter()
        .filter(|r| r.kind == RuleKind::ParallelWith)
        .map(|r| (r.subject.clone(), r.object.clone().unwrap()))
        .collect();
    // The footer copy touches only web/src/Footer.tsx: it can run beside the
    // migration and the endpoint.
    assert!(
        pairs.contains(&("ACME-239".into(), "ACME-250".into())),
        "{pairs:?}"
    );
    assert!(
        pairs.contains(&("ACME-246".into(), "ACME-250".into())),
        "{pairs:?}"
    );
    let r = inf
        .rules
        .iter()
        .find(|r| r.kind == RuleKind::ParallelWith && r.object.as_deref() == Some("ACME-250"))
        .unwrap();
    assert!(r
        .evidence
        .iter()
        .any(|e| e.text.contains("web/src/Footer.tsx")));
}

#[test]
fn two_items_changing_one_file_are_a_conflict_and_never_parallel() {
    let inf = analyze(&sprint());
    let c = inf
        .conflicts
        .iter()
        .find(|c| c.a == "ACME-247" && c.b == "ACME-251")
        .expect("both change api/orders/list.ts");
    assert_eq!(c.files.len(), 1);
    assert_eq!(c.files[0].path, "api/orders/list.ts");
    assert!(c.evidence[0]
        .text
        .contains("both change api/orders/list.ts"));
    assert!(!inf.rules.iter().any(|r| {
        r.kind == RuleKind::ParallelWith
            && [r.subject.as_str(), r.object.as_deref().unwrap_or("")]
                .iter()
                .all(|k| ["ACME-247", "ACME-251"].contains(k))
    }));
}

#[test]
fn a_ticket_with_no_plan_gets_no_edge_and_no_claim() {
    let inf = analyze(&sprint());
    assert_eq!(inf.unplanned, vec!["ACME-260"]);
    assert!(
        !inf.rules
            .iter()
            .any(|r| r.subject == "ACME-260" || r.object.as_deref() == Some("ACME-260")),
        "nothing is claimed for what has not been read"
    );
}

#[test]
fn a_fact_the_plan_does_not_say_is_dropped_before_it_can_become_an_edge() {
    // The model also claims the footer plan adds the endpoint and a table,
    // quoting words the plan never wrote.
    let tasks = "## acme/web\n- [ ] Change the footer copy in web/src/Footer.tsx\n";
    let reply = json!({
        "adds": [
            {"kind": "endpoint", "key": "GET /orders/:id/eta", "path": "web/src/Footer.tsx", "repo": "acme/web",
             "quote": "Add the ETA endpoint for the footer"},
            {"kind": "table", "key": "footers", "path": "web/src/Footer.tsx", "repo": "acme/web",
             "quote": "Create the footers table"}
        ],
        "uses": [], "removes": [],
        "files": [{"path": "web/src/Footer.tsx", "repo": "acme/web"}]
    })
    .to_string();
    let input = cf::Input::for_plan("ACME-250", "acme/web", tasks, "");
    let parsed = cf::parse_reply(&reply, &input, 1).unwrap();
    assert_eq!(parsed.dropped, 2);
    assert!(parsed.facts.adds.is_empty());
    let mut f = sprint();
    f.changes.insert("ACME-250".into(), {
        let mut c = parsed.facts;
        c.graph_read = true;
        c
    });
    let inf = analyze(&f);
    assert!(
        !inf.rules
            .iter()
            .any(|r| r.kind == RuleKind::StartAfter && r.object.as_deref() == Some("ACME-250")),
        "an invented endpoint orders nothing"
    );
}

#[test]
fn the_same_sprint_always_gives_the_same_rules() {
    assert_eq!(analyze(&sprint()), analyze(&sprint()));
}
