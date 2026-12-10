//! wy. A knowledge base's CMS source showed "1 problem · pages already
//! brought in stay searchable" with "Raise the monthly token limit in
//! Settings, or wait for next month." There was no Retry button and nothing
//! said it would go on by itself, so it read as stuck. The team's monthly
//! token limit was in fact reached, almost all of it by model calls: the
//! knowledge sync's embeddings were a small part of the count and cost
//! cents, yet they were the ones refused.
//!
//! What the code did: the sweep never skipped a stopped source (it starts
//! every registered source whose time has come, whatever its status), and a
//! budget stop was due again a quarter interval later. But each of those
//! looks listed the source and fetched items only to stop again, the page
//! showed none of it, saving a higher limit started nothing, and a passing
//! stop waited the same fixed quarter interval every time.
//!
//! Guarantees: knowledge syncs have an embedding allowance of their own
//! (`limits::EMBEDDING_TOKENS_PER_MONTH`) that model calls never use up: a
//! share of the model limit (the first fix) still stopped a large base for
//! the rest of the month once its embeddings passed the share;
//! a budget stop says why and the day it resumes by itself, looks for room
//! every `BUDGET_RECHECK_SECS` without asking the provider for anything
//! while there is none, and goes on as soon as there is room; saving the
//! token limit starts every budget-stopped source at once; a passing stop
//! backs off (a minute, doubling, up to a quarter interval) and queues its
//! own retry; every stop leaves the source due again, and the page shows
//! when ("Retrying at ...") with a Retry button.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use aws_sdk_dynamodb::types::AttributeValue;
use common::knowledge::chunk::Section;
use common::knowledge::search::testing::WordEmbedder;
use common::knowledge::sources::connector::{Connector, ConnectorError, Document, Listed};
use common::knowledge::sources::store::memory::MemSyncStore;
use common::knowledge::sources::store::RegistryRow;
use common::knowledge::sources::{
    auto_retry_in, limits, next_sync, sync, Kind, Listing, Node, Selected, Source, SourceError,
    Status, BUDGET_RECHECK_SECS,
};

const GATEWAY_BUDGET: &str = include_str!("../../../../gateway/src/routes/api.rs");
const WORKER_SYNC: &str = include_str!("../knowledge_sync.rs");

/// 2026-03-20 08:00 UTC.
const T0: i64 = 1_773_993_600;

/// The bookstore's catalog in its CMS: 30 book pages.
#[derive(Default)]
struct Catalog {
    fetches: AtomicUsize,
    lists: AtomicUsize,
    down: Mutex<bool>,
}

#[async_trait::async_trait]
impl Connector for Catalog {
    fn kind(&self) -> Kind {
        Kind::Sanity
    }
    async fn browse(&self, _: Option<&str>, _: &str) -> Result<Vec<Node>, ConnectorError> {
        Ok(Vec::new())
    }
    async fn list(&self, _: &Source) -> Result<Listing, ConnectorError> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        if *self.down.lock().unwrap() {
            return Err(ConnectorError::Temporary("the CMS timed out".into()));
        }
        Ok(Listing {
            items: (0..30)
                .map(|i| Listed {
                    external_id: format!("book-{i:02}"),
                    title: format!("Book {i}"),
                    url: format!("https://books.example.com/b/{i}"),
                    version: "1".into(),
                    ..Default::default()
                })
                .collect(),
            complete: true,
            ..Default::default()
        })
    }
    async fn fetch(&self, _: &Source, item: &Listed) -> Result<Document, ConnectorError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(Document {
            title: item.title.clone(),
            url: item.url.clone(),
            updated_at: String::new(),
            sections: vec![Section {
                loc: "Blurb".into(),
                text: format!("{} is a paperback about the sea.", item.title),
                header: None,
            }],
        })
    }
}

struct Rig {
    store: MemSyncStore,
    catalog: Catalog,
    clock: Arc<AtomicI64>,
}

fn rig() -> Rig {
    let store = MemSyncStore::default();
    store.sources.lock().unwrap().insert(
        "src_catalog".into(),
        Source {
            id: "src_catalog".into(),
            kb_id: "kb_books".into(),
            kind: Some(Kind::Sanity),
            name: "Bookstore catalog".into(),
            selection: vec![Selected {
                id: "type:book".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    Rig {
        store,
        catalog: Catalog::default(),
        clock: Arc::new(AtomicI64::new(T0)),
    }
}

impl Rig {
    fn source(&self) -> Source {
        self.store.sources.lock().unwrap()["src_catalog"].clone()
    }
    fn now(&self) -> i64 {
        self.clock.load(Ordering::SeqCst)
    }
    async fn sync(&self, room: Option<u64>) -> sync::Outcome {
        let clock = self.clock.clone();
        let now = move || clock.load(Ordering::SeqCst);
        let ctx = sync::Ctx {
            store: &self.store,
            connector: &self.catalog,
            embedder: &WordEmbedder,
            team: "TEAM#acme",
            now: &now,
            used: None,
            trigger: "schedule",
            budget_secs: 0,
            token_room: room,
            limit: None,
        };
        sync::run(&ctx, "kb_books", "src_catalog").await
    }
    /// What the sweep sees for this source.
    fn row(&self) -> RegistryRow {
        let (next, paused) = self.store.registry.lock().unwrap()["src_catalog"];
        RegistryRow {
            next,
            paused,
            ..Default::default()
        }
    }
}

fn month(calls: u64, embedded: u64) -> HashMap<String, AttributeValue> {
    HashMap::from([
        (
            "total_tokens_in".to_string(),
            AttributeValue::N(calls.to_string()),
        ),
        (
            limits::EMBEDDING_TOKENS_ATTR.to_string(),
            AttributeValue::N(embedded.to_string()),
        ),
    ])
}

#[test]
fn model_calls_that_fill_the_limit_never_touch_the_embedding_allowance() {
    let budget = limits::Settings::default().embedding_budget();
    // Model calls used the whole month's limit; embeddings a little.
    let r = limits::room_of(budget, Some(&month(2_000_000_000, 60_000)));
    assert_eq!(
        (r.limit, r.used, r.embedded, r.left),
        (budget, 60_000, 60_000, budget - 60_000)
    );
    // Only the month's embeddings use the allowance up: a real stop.
    assert_eq!(limits::room_of(budget, Some(&month(0, budget))).left, 0);
    // A team's own number stands.
    let own = limits::Settings {
        embedding_tokens_per_month: 5_000_000,
        ..Default::default()
    };
    assert_eq!(
        limits::room_of(own.embedding_budget(), None).left,
        5_000_000
    );
}

#[tokio::test]
async fn a_budget_stop_resumes_by_itself_and_never_waits_for_a_person() {
    let r = rig();
    // Room for a few books only.
    let o = r.sync(Some(40)).await;
    assert!(o.over_budget);
    let s = r.source();
    assert_eq!(s.status, Status::Error);
    let e = s.error.clone().unwrap();
    assert_eq!(e.action, "budget");
    assert_eq!(
        e.fix,
        "Stopped because this month's embedding allowance is used up (it doesn't depend on the model token limit). Resumes by itself on April 1, or as soon as the allowance is raised in the Knowledge settings."
    );
    assert!(!e.fix.contains("wait for next month"));
    // The sweep finds it due again soon: never parked.
    assert!(s.next_sync_at <= T0 + BUDGET_RECHECK_SECS);
    assert!(r.row().due(s.next_sync_at));
    assert!(!r.row().due(s.next_sync_at - 1));
    let have = s.items;
    assert!(have > 0 && have < 30, "{have}");

    // A few looks with still no room: nothing is asked of the CMS.
    let (lists, fetches) = (
        r.catalog.lists.load(Ordering::SeqCst),
        r.catalog.fetches.load(Ordering::SeqCst),
    );
    for _ in 0..3 {
        r.clock.store(r.source().next_sync_at, Ordering::SeqCst);
        assert!(r.sync(Some(0)).await.over_budget);
        assert!(r.row().due(r.source().next_sync_at));
    }
    assert_eq!(r.catalog.lists.load(Ordering::SeqCst), lists);
    assert_eq!(r.catalog.fetches.load(Ordering::SeqCst), fetches);

    // The month starts again (or an admin raised the limit): the next look
    // brings in the rest.
    r.clock.store(r.source().next_sync_at, Ordering::SeqCst);
    let o = r.sync(Some(1_000_000)).await;
    assert!(o.ran && !o.over_budget && o.error.is_none());
    let s = r.source();
    assert_eq!((s.status, s.items, s.error), (Status::Ready, 30, None));
}

#[tokio::test]
async fn a_passing_stop_backs_off_queues_its_own_retry_and_recovers() {
    let r = rig();
    r.sync(None).await;
    *r.catalog.down.lock().unwrap() = true;
    let mut waits = Vec::new();
    for _ in 0..4 {
        r.sync(None).await;
        let s = r.source();
        // Nothing for a person to do: the source keeps its status.
        assert_eq!(s.status, Status::Ready);
        assert_eq!(
            s.retrying.as_ref().map(|e| e.action.as_str()),
            Some("retry")
        );
        let wait = s.next_sync_at - r.now();
        assert_eq!(auto_retry_in(&s, r.now()), Some(wait), "queued, not left");
        assert!(r.row().due(s.next_sync_at));
        waits.push(wait);
        r.clock.store(s.next_sync_at, Ordering::SeqCst);
    }
    assert_eq!(waits, [60, 120, 240, 480]);
    *r.catalog.down.lock().unwrap() = false;
    r.sync(None).await;
    let s = r.source();
    assert_eq!((s.stops, s.retry_at(), s.retrying), (0, None, None));
}

#[test]
fn a_stop_a_person_must_fix_is_still_looked_at_on_schedule() {
    let s = Source {
        status: Status::Error,
        error: Some(SourceError {
            action: "reconnect".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let next = next_sync(&s, T0, true);
    assert_eq!(next, T0 + 15 * 60);
    assert_eq!(s.retry_at(), None, "not set until a sync dates it");
    let row = RegistryRow {
        next,
        ..Default::default()
    };
    assert!(row.due(next));
}

#[test]
fn saving_the_limit_and_every_stop_start_the_next_look() {
    // Both ways of saving the token limit start budget-stopped sources.
    assert_eq!(
        GATEWAY_BUDGET
            .matches("knowledge_sources::resume_budget_stopped(&state, &claims.team_id)")
            .count(),
        2
    );
    // The sweep asks the registry row alone, and the worker queues a
    // passing stop's retry after a run and after a connection that
    // didn't open.
    assert!(WORKER_SYNC.contains("if !row.due(now) || queued >= MAX_PER_SWEEP"));
    assert_eq!(
        WORKER_SYNC
            .matches("retry_later(state, &st, msg).await")
            .count(),
        2
    );
}
