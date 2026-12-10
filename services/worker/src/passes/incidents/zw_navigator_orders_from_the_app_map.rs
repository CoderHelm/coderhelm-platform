//! zw. Navigator's order inference read only plans and pull requests. Runs
//! already knew the app map (which screens call which endpoint, which
//! journeys pass through a file), but the order of two tickets, one changing
//! an endpoint and the other the screen that calls it, was never read from
//! it, so "do X after Y" stayed blind to the code the team's own map shows.
//!
//! Guarantee: the wired answer (`course_wire::answer`) reads the team's app
//! map for order. Two tickets whose files the map joins (a screen calling an
//! endpoint the other changes) get an order suggestion whose reason names the
//! file and line on both sides, never a rule until a person accepts it; each
//! ticket says what it touches; and with no map the answer says so once and
//! gives what it gave before.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use common::course_facts::{self as cf, ChangeFacts, FileRef, Source, Viewer};
use common::course_map::AppMapState;
use common::course_view::{Board, Input, RawItem, SprintMeta};
use common::course_wire::{self, TeamRead};
use serde_json::{json, Value};

const NOW: i64 = 1_796_904_000;
const DAY: i64 = 86_400;

fn raw(key: &str, title: &str) -> RawItem {
    RawItem {
        key: key.into(),
        title: title.into(),
        status: "To Do".into(),
        category: "new".into(),
        description_len: 240,
        status_since: NOW - DAY,
        ..RawItem::default()
    }
}

/// An invented shop: a checkout screen in the web app calls `POST /orders`
/// in the orders API, and both sit on the Checkout journey.
fn map() -> Value {
    json!({
        "schema": "floorplan/graph@1",
        "coderhelm": {"repos": {"api": "acme/api", "web": "acme/web"}},
        "nodes": [
            {"id": "web", "parent": null, "label": "Web app", "kind": "app"},
            {"id": "orders-api", "parent": null, "label": "Orders API", "kind": "service"}
        ],
        "files": [
            {"p": "api/routes/orders.rs", "name": "orders", "n": "orders-api", "r": "api"},
            {"p": "web/src/checkout.tsx", "name": "checkout", "n": "web", "r": "web"}
        ],
        "routes": [{"m": "POST", "p": "/orders", "f": "api/routes/orders.rs", "l": 42, "name": "Create order"}],
        "links": [{"a": "f:web/src/checkout.tsx", "b": "f:api/routes/orders.rs", "k": "http", "route": "r:0",
                   "labels": ["POST /orders"], "evidence": [{"file": "web/src/checkout.tsx", "line": 88}]}],
        "screens": [{"id": "screen:web:/checkout", "url": "/checkout", "name": "Checkout", "app": "web",
                     "file": "web/src/checkout.tsx", "behind": [{"id": "r:0", "kind": "request"}]}],
        "flows": [{"id": "checkout", "title": "Checkout", "steps": [
            {"ref": "f:web/src/checkout.tsx", "evidence": [{"file": "web/src/checkout.tsx", "line": 88}]},
            {"ref": "f:api/routes/orders.rs", "evidence": [{"file": "api/routes/orders.rs", "line": 42}]}
        ]}]
    })
}

fn row(f: &ChangeFacts) -> HashMap<String, AttributeValue> {
    let s = |v: &str| AttributeValue::S(v.to_string());
    HashMap::from([
        ("pk".to_string(), s(&cf::pk("TEAM#acme"))),
        ("sk".to_string(), s(&cf::sk(&f.item, f.source))),
        ("team_id".to_string(), s("TEAM#acme")),
        ("head".to_string(), s(&f.head)),
        ("body".to_string(), s(&serde_json::to_string(f).unwrap())),
    ])
}

fn plan(item: &str, repo: &str, path: &str) -> ChangeFacts {
    ChangeFacts {
        item: item.into(),
        source: Source::Plan,
        head: "h".into(),
        schema: cf::SCHEMA,
        files: vec![FileRef {
            repo: repo.into(),
            path: path.into(),
        }],
        graph_read: true,
        read_at: NOW - DAY,
        ..ChangeFacts::default()
    }
}

fn read(app_map: AppMapState) -> TeamRead {
    TeamRead {
        input: Input {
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
            read_at: NOW,
            raw: vec![
                raw("ACME-1", "Take a promo code on orders"),
                raw("ACME-2", "Show the promo field at checkout"),
            ],
            ..Input::default()
        },
        viewer: Viewer {
            login: "nam".into(),
            jira_account: Some("acct-nam".into()),
        },
        fact_rows: vec![
            row(&plan("ACME-1", "acme/api", "routes/orders.rs")),
            row(&plan("ACME-2", "acme/web", "src/checkout.tsx")),
        ],
        app_map,
        ..TeamRead::default()
    }
}

#[test]
fn a_screen_that_calls_the_endpoint_another_ticket_changes_is_ordered_with_its_reason() {
    let a = course_wire::answer(&read(AppMapState::Fresh(Arc::new(map()))), NOW);
    let v = &a.value;
    let s = v["suggestions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["text"] == "Start ACME-2 after ACME-1 merges")
        .unwrap_or_else(|| panic!("the map's order: {}", v["suggestions"]));
    assert_eq!(s["kind"], "order");
    assert!(s["why"].as_str().unwrap().contains(
        "ACME-2's screen calls the endpoint ACME-1 changes (api/routes/orders.rs:42 called from web/src/checkout.tsx:88)"
    ));
    let ev = s["evidence"].as_array().unwrap();
    assert!(ev
        .iter()
        .any(|e| e["repo"] == "acme/api" && e["path"] == "routes/orders.rs" && e["line"] == 42));
    // A suggestion, not a rule: nothing is enforced until a person accepts it.
    assert!(v["rules"].as_array().unwrap().is_empty());
    // Each ticket says what it touches.
    let touches = |k: &str| {
        v["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["key"] == k)
            .map(|i| i["touches"].clone())
            .unwrap()
    };
    assert_eq!(touches("ACME-2")[0], "Checkout journey");
    assert!(touches("ACME-1").to_string().contains("Orders API"));
}

#[test]
fn with_no_map_or_a_stale_one_the_answer_says_so_once_and_orders_as_before() {
    for (state, word) in [
        (AppMapState::Missing, "No app map"),
        (AppMapState::Stale, "older than a month"),
    ] {
        let a = course_wire::answer(&read(state), NOW);
        let v = &a.value;
        assert!(!v["suggestions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["text"] == "Start ACME-2 after ACME-1 merges"));
        let said: Vec<&str> = v["unknowns"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|u| u.as_str())
            .filter(|u| u.contains(word))
            .collect();
        assert_eq!(said.len(), 1, "{:?}", v["unknowns"]);
        assert!(v["items"][0].get("touches").is_none());
    }
}
