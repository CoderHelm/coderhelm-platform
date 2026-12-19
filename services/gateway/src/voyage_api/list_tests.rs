//! The voyages list a page at a time: pages, counts, progress, search,
//! reorder, and that a request reads a bounded number of rows however many
//! voyages and items a team has. Against the AWS stand-in; invented data.

use std::sync::Arc;
use std::time::Instant;

use axum::http::StatusCode;
use common::voyage::{Item, ItemState, Voyage, VoyageState};
use common::voyage_store::{self as store, index, Attr, Row};
use serde_json::{json, Value};

use super::*;
use crate::fake_aws;
use crate::routes::voyages::{ItemsQuery, ListQuery, PriorityOrder};

const TEAM: &str = "TEAM#acme";

fn claims(sub: &str, role: &str) -> Claims {
    serde_json::from_value(json!({
        "sub": sub, "team_id": TEAM, "email": format!("{}@acme.example", &sub[5..]),
        "role": role, "github_login": null, "exp": 4_000_000_000u64, "iat": 1u64,
    }))
    .unwrap()
}

fn dana() -> Claims {
    claims("USER#dana", "admin")
}

fn voyage(n: usize, state: &str) -> Voyage {
    serde_json::from_value(json!({
        "id": format!("V{n:05}"), "title": format!("Voyage number {n}"), "state": state,
        "owner": "USER#dana", "owner_name": "Dana Ortiz", "repos": ["acme/web"],
        "settings": {}, "priority": 0,
        "created_at": format!("2026-11-01T00:{:02}:{:02}Z", (n / 60) % 60, n % 60),
    }))
    .unwrap()
}

fn item(n: usize, state: &str) -> Item {
    serde_json::from_value(json!({
        "id": format!("I{n:05}"), "n": format!("1.{n}"), "key": format!("ACME-{n}"),
        "milestone_id": "M1", "title": format!("Issue {n}"), "repo": "acme/web",
        "state": state, "order": n,
    }))
    .unwrap()
}

async fn stand_in() -> (fake_aws::Fake, Arc<AppState>) {
    let f = fake_aws::start().await;
    let st = fake_aws::state_all_tables(&f.url);
    (f, st)
}

fn q(tab: &str) -> ListQuery {
    ListQuery {
        tab: Some(tab.into()),
        ..Default::default()
    }
}

/// Puts a row straight into the stand-in's table, as the store writes it.
fn put_row(f: &fake_aws::Fake, table: &str, row: &Row) {
    put_cells(f, table, row, false)
}

/// The same for a row known to be new.
fn seed_row(f: &fake_aws::Fake, table: &str, row: &Row) {
    put_cells(f, table, row, true)
}

fn put_cells(f: &fake_aws::Fake, table: &str, row: &Row, fresh: bool) {
    let mut cells: Vec<(&str, Value)> = vec![
        ("pk", json!(TEAM)),
        ("sk", json!(row.sk)),
        ("doc", json!(row.doc)),
        ("rev", json!(row.rev)),
    ];
    for (k, v) in &row.attrs {
        cells.push((
            k.as_str(),
            match v {
                Attr::S(s) => json!(s),
                Attr::N(n) => json!(n),
                Attr::L(l) => json!(l),
            },
        ));
    }
    if fresh {
        f.store.put_new(table, &cells);
    } else {
        f.store.put(table, &cells);
    }
}

fn tab_count(c: &crate::routes::voyages::ListCounts, tab: &str) -> u32 {
    match tab {
        "active" => c.active,
        "planning" => c.planning,
        "done" => c.done,
        _ => c.archived,
    }
}

#[tokio::test]
async fn sixty_voyages_come_in_pages_of_twenty_five_in_a_stable_order() {
    let (_f, st) = stand_in().await;
    let s = voyages(&st);
    for n in 0..60 {
        let mut v = voyage(n, "running");
        v.priority = (60 - n) as u32;
        store::save_new(&s, TEAM, &v).await.unwrap();
    }
    let mut seen: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0;
    loop {
        let l = list(
            &st,
            &dana(),
            ListQuery {
                tab: Some("active".into()),
                cursor: cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .0;
        pages += 1;
        assert_eq!(l.counts.active, 60);
        seen.extend(l.voyages.iter().map(|v| v.id.clone()));
        match l.next_cursor {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(seen.len(), 60);
    // Priority 1 first: the last made had the smallest number.
    let want: Vec<String> = (0..60).rev().map(|n| format!("V{n:05}")).collect();
    assert_eq!(seen, want);
}

#[tokio::test]
async fn a_hundred_voyages_of_eleven_items_list_in_under_300_ms() {
    let (f, st) = stand_in().await;
    let s = voyages(&st);
    for n in 0..100 {
        let mut v = voyage(n, if n < 30 { "running" } else { "breakdown" });
        v.items = (0..11)
            .map(|k| item(n * 100 + k, if k < 8 { "merged" } else { "waiting" }))
            .collect();
        store::save_new(&s, TEAM, &v).await.unwrap();
    }
    // The team's rows are made on its first list; then each tab is timed.
    let _ = list(&st, &dana(), q("active")).await.unwrap();
    for tab in ["active", "planning"] {
        let before = f.store.rows_read();
        let t = Instant::now();
        let l = list(&st, &dana(), q(tab)).await.unwrap().0;
        let took = t.elapsed();
        let read = f.store.rows_read() - before;
        eprintln!("100 voyages, {tab}: {read} rows read, {took:?}");
        assert_eq!(l.voyages.len(), 25);
        assert_eq!((l.voyages[0].merged, l.voyages[0].total), (8, 11));
        assert!(read <= 70, "{tab} read {read} rows");
        assert!(took.as_millis() < 300, "{tab} took {took:?}");
    }
}

#[tokio::test]
async fn a_cursor_from_another_tab_or_garbage_is_refused() {
    let (_f, st) = stand_in().await;
    for n in 0..30 {
        store::save_new(&voyages(&st), TEAM, &voyage(n, "breakdown"))
            .await
            .unwrap();
    }
    let l = list(&st, &dana(), q("planning")).await.unwrap().0;
    let c = l.next_cursor.expect("a second page");
    let other = ListQuery {
        tab: Some("active".into()),
        cursor: Some(c),
        ..Default::default()
    };
    assert_eq!(
        list(&st, &dana(), other).await.unwrap_err(),
        StatusCode::BAD_REQUEST
    );
    let junk = ListQuery {
        tab: Some("planning".into()),
        cursor: Some("not a cursor!".into()),
        ..Default::default()
    };
    assert_eq!(
        list(&st, &dana(), junk).await.unwrap_err(),
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn counts_follow_a_voyage_from_tab_to_tab() {
    let (_f, st) = stand_in().await;
    let s = voyages(&st);
    store::save_new(&s, TEAM, &voyage(1, "breakdown"))
        .await
        .unwrap();
    store::save_new(&s, TEAM, &voyage(2, "breakdown"))
        .await
        .unwrap();
    let c = list(&st, &dana(), q("planning")).await.unwrap().0.counts;
    assert_eq!((c.active, c.planning), (0, 2));
    store::patch(&s, TEAM, "V00001", |v| v.state = VoyageState::Running)
        .await
        .unwrap();
    store::patch(&s, TEAM, "V00002", |v| v.state = VoyageState::Archived)
        .await
        .unwrap();
    let l = list(&st, &dana(), q("active")).await.unwrap().0;
    assert_eq!(
        (l.counts.active, l.counts.planning, l.counts.archived),
        (1, 0, 1)
    );
    assert_eq!(l.voyages[0].id, "V00001");
    // The old list row went with the move: Planning is empty.
    assert!(list(&st, &dana(), q("planning"))
        .await
        .unwrap()
        .0
        .voyages
        .is_empty());
}

#[tokio::test]
async fn progress_comes_from_the_kept_numbers_and_follows_item_writes() {
    let (_f, st) = stand_in().await;
    let s = voyages(&st);
    let mut v = voyage(1, "running");
    v.items = vec![
        item(1, "merged"),
        item(2, "running"),
        item(3, "needs_answer"),
        item(4, "waiting"),
        item(5, "dropped"),
    ];
    v.items[0].run_id = "run-1".into();
    store::save_new(&s, TEAM, &v).await.unwrap();
    let one = |l: &VoyageList| l.voyages[0].clone();
    let l = list(&st, &dana(), q("active")).await.unwrap().0;
    let x = one(&l);
    assert_eq!((x.merged, x.total, x.counts.running), (1, 4, 1));
    assert_eq!(x.needs, vec!["1 item needs an answer".to_string()]);
    store::patch_item(&s, TEAM, "V00001", "I00002", |i| {
        i.state = ItemState::Merged;
        i.pr_url = "https://github.com/acme/web/pull/7".into();
    })
    .await
    .unwrap();
    store::remove_item(&s, TEAM, "V00001", "I00004")
        .await
        .unwrap();
    let x = one(&list(&st, &dana(), q("active")).await.unwrap().0);
    assert_eq!(
        (x.merged, x.total, x.counts.running, x.counts.waiting),
        (2, 3, 0, 0)
    );
    assert_eq!(x.done_outside, 0);
}

#[tokio::test]
async fn an_epic_jira_already_moved_says_so_and_has_no_forecast_before_start() {
    let (_f, st) = stand_in().await;
    let mut v = voyage(1, "breakdown");
    v.from_jira_epic = "ACME-511".into();
    v.settings.tracker.jira = true;
    v.settings.tracker.jira_epic = Some("ACME-511".into());
    v.items = (1..=11)
        .map(|n| item(n, if n <= 8 { "merged" } else { "not_started" }))
        .collect();
    store::save_new(&voyages(&st), TEAM, &v).await.unwrap();
    let x = list(&st, &dana(), q("planning")).await.unwrap().0.voyages[0].clone();
    assert_eq!((x.merged, x.total, x.done_outside), (8, 11, 8));
    assert!(!x.started);
    assert_eq!(x.forecast_text, "No forecast yet");
    assert_eq!(x.forecast_sub, "Forecast once it starts");
    assert!(x.epic.unwrap().from_jira);
}

#[tokio::test]
async fn search_finds_titles_on_the_server_and_pages_stay_bounded() {
    let (_f, st) = stand_in().await;
    let s = voyages(&st);
    for n in 0..40 {
        let mut v = voyage(n, "breakdown");
        if n % 10 == 3 {
            v.title = format!("Checkout redesign {n}");
        }
        store::save_new(&s, TEAM, &v).await.unwrap();
    }
    let mut found: Vec<String> = Vec::new();
    let mut cursor = None;
    loop {
        let l = list(
            &st,
            &dana(),
            ListQuery {
                tab: Some("planning".into()),
                q: Some("CHECKOUT".into()),
                cursor,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .0;
        found.extend(l.voyages.iter().map(|v| v.title.clone()));
        // Counts stay the tab's, not the search's.
        assert_eq!(l.counts.planning, 40);
        cursor = l.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(found.len(), 4);
    assert!(found.iter().all(|t| t.starts_with("Checkout redesign")));
}

#[tokio::test]
async fn a_reorder_moves_only_the_voyages_it_names() {
    let (_f, st) = stand_in().await;
    let s = voyages(&st);
    for n in 0..5 {
        let mut v = voyage(n, "running");
        v.priority = n as u32 + 1;
        store::save_new(&s, TEAM, &v).await.unwrap();
    }
    // The first three, with the third first.
    let l = set_priority(
        &st,
        &dana(),
        PriorityOrder {
            order: vec!["V00002".into(), "V00000".into(), "V00001".into()],
        },
    )
    .await
    .unwrap()
    .0;
    let ids: Vec<&str> = l.voyages.iter().map(|v| v.id.as_str()).collect();
    assert_eq!(ids, ["V00002", "V00000", "V00001", "V00003", "V00004"]);
    assert_eq!(new_priorities(&[3, 0, 0]), vec![3, 4, 5]);
    assert_eq!(new_priorities(&[2, 2, 5]), vec![2, 3, 5]);
}

#[tokio::test]
async fn the_first_list_of_a_team_makes_its_rows_from_what_was_there() {
    let (f, st) = stand_in().await;
    // Voyages written before the list rows existed: only their own rows.
    let mut v = voyage(1, "running");
    v.items = vec![item(1, "merged"), item(2, "waiting")];
    let table = st.config.plans_table_name.clone();
    put_row(&f, &table, &store::head_row(&v, 1).unwrap());
    for i in &v.items {
        put_row(&f, &table, &store::item_row(&v.id, i, 1).unwrap());
    }
    put_row(&f, &table, &store::head_row(&voyage(2, "done"), 1).unwrap());
    let l = list(&st, &dana(), q("active")).await.unwrap().0;
    assert_eq!(l.voyages.len(), 1);
    assert_eq!((l.voyages[0].merged, l.voyages[0].total), (1, 2));
    assert_eq!((l.counts.active, l.counts.done), (1, 1));
    // Made once: the next list reads only its page.
    let before = f.store.rows_read();
    let _ = list(&st, &dana(), q("active")).await.unwrap();
    assert!(f.store.rows_read() - before < 20);
}

#[tokio::test]
async fn ten_thousand_voyages_and_an_epic_of_five_thousand_issues_read_a_page_at_a_time() {
    let (f, st) = stand_in().await;
    let table = st.config.plans_table_name.clone();
    let tabs = ["running", "breakdown", "done", "archived"];
    let mut add: std::collections::HashMap<String, i64> = Default::default();
    for n in 0..10_000 {
        let mut v = voyage(n, tabs[n % 4]);
        v.done_at = "2026-12-01T00:00:00Z".into();
        seed_row(&f, &table, &store::head_row(&v, 1).unwrap());
        seed_row(&f, &table, &index::card_row(&v).unwrap());
        seed_row(
            &f,
            &table,
            &index::progress_row(&v.id, &index::Progress::default()),
        );
        *add.entry(format!("n_{}", index::tab_of(v.state)))
            .or_default() += 1;
    }
    // One epic with five thousand issues, three in four done in Jira.
    let big = voyage(1, "breakdown");
    let issues: Vec<Item> = (0..5_000)
        .map(|n| item(n, if n % 4 == 0 { "not_started" } else { "merged" }))
        .collect();
    for i in &issues {
        seed_row(&f, &table, &store::item_row(&big.id, i, 1).unwrap());
    }
    put_row(
        &f,
        &table,
        &index::progress_row(&big.id, &index::progress_of(&issues)),
    );
    let mut attrs: Vec<(String, Attr)> = add.into_iter().map(|(k, v)| (k, Attr::N(v))).collect();
    attrs.push((index::BUILT.into(), Attr::N(1)));
    seed_row(
        &f,
        &table,
        &Row {
            sk: index::COUNT_SK.into(),
            doc: String::new(),
            rev: 1,
            attrs,
        },
    );

    // One request first, as a running server has its connection open.
    let _ = list(&st, &dana(), q("archived")).await.unwrap();
    for tab in index::TABS {
        let before = f.store.rows_read();
        let t = Instant::now();
        let l = list(&st, &dana(), q(tab)).await.unwrap().0;
        let took = t.elapsed();
        let read = f.store.rows_read() - before;
        eprintln!("list {tab}: {read} rows read, {took:?}");
        assert_eq!(l.voyages.len(), index::DEFAULT_PAGE, "{tab}");
        assert_eq!(tab_count(&l.counts, tab), 2_500, "{tab}");
        assert!(l.next_cursor.is_some(), "{tab}");
        // The page, its progress, the counts row and the few done lately:
        // the same handful of reads with ten thousand voyages as with ten.
        // (The stand-in scans its whole table on every call, so its time
        // here grows with the table; DynamoDB's doesn't.)
        assert!(read <= 70, "{tab} read {read} rows");
        let _ = took;
    }
    let x = list(&st, &dana(), q("planning"))
        .await
        .unwrap()
        .0
        .voyages
        .into_iter()
        .find(|v| v.id == big.id)
        .expect("the epic is on the first page");
    assert_eq!((x.total, x.merged, x.done_outside), (5_000, 3_750, 3_750));

    // Its issues, a page at a time.
    let mut cursor = None;
    let mut got = 0;
    let mut pages = 0;
    loop {
        let before = f.store.rows_read();
        let p = items_page(
            &st,
            &dana(),
            &big.id,
            ItemsQuery {
                cursor,
                limit: Some(100),
            },
        )
        .await
        .unwrap()
        .0;
        assert!(f.store.rows_read() - before <= 101);
        got += p.items.len();
        pages += 1;
        cursor = p.next_cursor;
        if cursor.is_none() || pages == 3 {
            break;
        }
    }
    assert_eq!((got, pages), (300, 3));
}
