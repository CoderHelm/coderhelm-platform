//! xt. PR work knew one repository at a time. A ticket asked the orders
//! service of a bookstore to return a book's price in cents and to retire
//! the old book route. The plan named the route and its test; the coder
//! changed them; the reviewer passed the pull request. The storefront
//! fetched that route from its book page, the reading app subscribed to the
//! order event the same change renamed, and a shared types package the
//! storefront imported described the old shape. Nothing in planning,
//! coding, review or the pull request named any of them: an agent could
//! have searched every repository, and none did.
//!
//! Guarantee: the installation's contract index (`common::contracts`),
//! built with each repository's code graph and refreshed on every push,
//! knows per repository the endpoints, GraphQL fields, events, packages,
//! imported symbols and environment variables it exposes and uses. Every
//! pass of PR work reads it (`passes::xrepo`): the planner sees the
//! consumers and a plan that ignores them goes back; the coder's first
//! message carries the consumers' own lines; the reviewer raises a removed
//! contract a consumer still uses as a required finding citing it; a pull
//! request that touches contracts others use carries a compatibility
//! section unless it changes them too. Every loop has `find_consumers`.
//! What is written into a public repository never names a private one or
//! copies its code; reading is never limited.

use std::collections::BTreeSet;
use std::sync::Arc;

use common::contracts::{self as xc, Index, Record};
use common::repo_reach::{self, Read};

use crate::passes::xrepo::{RunContracts, BREAK_RULE, BREAK_TITLE};

const API: &str = "acme/orders-api";
const SHOP: &str = "acme/storefront";
const APP: &str = "acme/reader-app";
const TYPES: &str = "acme/book-types";
const INSTALLATION: u64 = 42;

fn all(_: &str) -> bool {
    true
}

fn record(repo: &str, files: &[(&str, &str)]) -> Record {
    let mut r = Record {
        repo: repo.into(),
        commit: "c0ffee".into(),
        entries: Vec::new(),
        ..Default::default()
    };
    for (path, src) in files {
        r.replace_files(&[], xc::extract(path, src, &all));
    }
    r
}

/// The bookstore: an orders service, a storefront, a reading app and a
/// shared types package.
fn bookstore() -> Arc<Index> {
    let api = record(
        API,
        &[
            (
                "src/routes/books.ts",
                "import { show } from './show';\n\napp.get('/books/:id', show);\napp.post('/orders', place);\n",
            ),
            (
                "src/events.ts",
                "export async function placed(o) {\n  await publish('order.placed', o);\n}\n",
            ),
            ("package.json", "{\"name\": \"orders-api\"}"),
        ],
    );
    let shop = record(
        SHOP,
        &[
            (
                "src/pages/book.tsx",
                "export async function load(id) {\n  return fetch(`/api/books/${id}`);\n}\n",
            ),
            (
                "src/cart.ts",
                "import { Book, priceLabel } from '@acme/book-types';\n",
            ),
        ],
    );
    let app = record(
        APP,
        &[(
            "src/orders/listen.ts",
            "bus.subscribe('order.placed', onPlaced);\n",
        )],
    );
    let types = record(
        TYPES,
        &[
            ("package.json", "{\n  \"name\": \"@acme/book-types\"\n}"),
            ("src/book.ts", "export interface Book { price: number }\n"),
        ],
    );
    Arc::new(Index {
        records: vec![api, shop, app, types],
    })
}

/// The orders service and the reading app are public; the storefront and
/// the types package are private.
fn public() -> BTreeSet<String> {
    [API.to_string(), APP.to_string()].into()
}

/// The installation's listing: every repository named, `public` public.
fn listing(public: &BTreeSet<String>) -> crate::agent::reach::Visibility {
    crate::agent::reach::Visibility::known([API, SHOP, APP, TYPES].map(String::from), public)
}

fn run(repo: &str) -> RunContracts {
    RunContracts::of(bookstore(), repo, listing(&public()), INSTALLATION)
}

fn files(repo: &str, paths: &[&str]) -> Vec<(String, String)> {
    paths
        .iter()
        .map(|p| (repo.to_string(), p.to_string()))
        .collect()
}

/// The planner sees every consumer, and a plan that changes a contract
/// without its consumers or a compatibility note goes back.
#[test]
fn the_planner_sees_the_consumers_and_a_plan_that_ignores_them_goes_back() {
    let c = run(API);
    let section = c.planner_section(&["src/routes/books.ts".into(), "src/events.ts".into()]);
    assert!(section.contains(SHOP) && section.contains("src/pages/book.tsx:2"));
    assert!(section.contains(APP) && section.contains("src/orders/listen.ts:1"));
    assert!(section.contains(xc::COMPAT_HEADING));
    let planned = files(API, &["src/routes/books.ts", "src/events.ts"]);
    let design = "## Approach\nReturn the price in cents.\n";
    let back = c.plan_gaps(&planned, design, &[API.into()]);
    assert_eq!(back.len(), 1);
    assert!(back[0].contains(SHOP) && back[0].contains(APP));
    // A multi-repository plan that changes every consumer owes nothing.
    assert!(c
        .plan_gaps(&planned, design, &[API.into(), SHOP.into(), APP.into()])
        .is_empty());
    // Nor does a plan that says how it stays compatible.
    let compatible = format!(
        "{design}\n{}\nThe old route stays until the storefront moves.\n",
        xc::COMPAT_HEADING
    );
    assert!(c.plan_gaps(&planned, &compatible, &[API.into()]).is_empty());
    // A file nobody else uses owes nothing.
    assert!(c
        .plan_gaps(&files(API, &["src/show.ts"]), design, &[API.into()])
        .is_empty());
    // Packages reach whoever imports from them.
    let t = run(TYPES).planner_section(&["src/book.ts".into()]);
    assert!(t.contains(SHOP) && t.contains("@acme/book_types#Book"));
}

/// A route the change removes while another repository still fetches it is
/// a required finding citing that consumer; one it keeps is not.
#[test]
fn a_removed_contract_is_a_required_finding_citing_the_consumer() {
    let removed = vec![(
        "src/routes/books.ts".to_string(),
        "@@ -3,2 +3,1 @@\n-app.get('/books/:id', show);\n app.post('/orders', place);\n"
            .to_string(),
    )];
    // The storefront is private and the orders service public: the
    // finding never names the storefront or its path.
    let f = run(API).break_findings(&removed);
    assert_eq!(f.len(), 1);
    assert_eq!(f[0].title, BREAK_TITLE);
    assert_eq!(f[0].required.as_deref(), Some(BREAK_RULE));
    assert_eq!(f[0].severity, "blocking");
    assert!(f[0]
        .body
        .contains("a private repository of the installation"));
    assert!(!f[0].body.contains(SHOP) && !f[0].body.contains("src/pages/book.tsx"));
    // Between private repositories the finding cites the consumer's line.
    let private = RunContracts::of(bookstore(), API, listing(&BTreeSet::new()), INSTALLATION);
    let f = private.break_findings(&removed);
    assert!(f[0]
        .body
        .contains("`src/pages/book.tsx:2` in acme/storefront"));
    let section = private.review_section(&removed);
    assert!(
        section.contains("REMOVES or RENAMES")
            && section.contains("acme/storefront at src/pages/book.tsx:2")
    );
    // A rewrite that keeps the route is not a break.
    let kept = vec![(
        "src/routes/books.ts".to_string(),
        "@@ -3,1 +3,1 @@\n-app.get('/books/:id', show);\n+app.get('/books/:id', showInCents);\n"
            .to_string(),
    )];
    assert!(private.break_findings(&kept).is_empty());
    assert!(private
        .review_section(&kept)
        .contains("Contracts the changed files carry"));
}

/// A pull request never ships a contract change with known consumers
/// without either changing them or a compatibility section.
#[test]
fn a_pull_request_never_ships_without_its_consumers_or_a_compatibility_note() {
    let c = run(API);
    let changed = vec![(
        "src/events.ts".to_string(),
        "@@ -2,1 +2,1 @@\n-  await publish('order.placed', o);\n+  await publish('order.created', o);\n".to_string(),
    )];
    let body = "Closes #12\n\n**Summary** Rename the order event.";
    let note = c.compat_note(&changed, &[API.into()], body).unwrap();
    assert!(note.starts_with(xc::COMPAT_HEADING));
    assert!(note.contains("**Breaking:**") && note.contains(APP));
    assert!(c
        .compat_note(&changed, &[API.into(), APP.into()], body)
        .is_none());
    let said = format!(
        "{body}\n\n{}\nBoth names are published for a release.",
        xc::COMPAT_HEADING
    );
    assert!(c.compat_note(&changed, &[API.into()], &said).is_none());
    // Every pull request a run opens passes the check, after the body is
    // final and before GitHub sees it.
    let pr = include_str!("../pr.rs");
    let run = super::fixture::fn_src(pr, "pub async fn run(");
    let checked = run
        .find("description::checked_for_diff(&full_body, &diff)")
        .unwrap();
    let compat = run
        .find("super::xrepo::with_compat(state, msg, plan, &diff, &full_body, run_id)")
        .unwrap();
    let opened = run.find(concat!(".create_pull", "_request(")).unwrap();
    assert!(checked < compat && compat < opened);
}

/// Every pass of PR work reads the index, through the registry every
/// agent that reads code asks, and every loop can ask it.
#[test]
fn the_index_is_used_not_bypassed() {
    let plan = include_str!("../plan.rs");
    let run = super::fixture::fn_src(plan, "pub async fn run(");
    let overview = run.find("c.planner_section(&likely)").unwrap();
    let first = run.find("let mut content_blocks = vec![").unwrap();
    assert!(overview < first);
    assert!(run.contains("c.plan_gaps("));
    let implement = include_str!("../implement.rs");
    let run = super::fixture::fn_src(implement, "pub async fn run(");
    let related = run.find("c.coder_context(github, &files)").unwrap();
    let used = run.find("format!(\"{prompt}{related}\")").unwrap();
    let first = run.find("let mut content_blocks = vec![").unwrap();
    assert!(related < used && used < first);
    let review = include_str!("../review_pr.rs");
    assert!(review.contains("c.review_section(&super::xrepo::changed_of(&compare))"));
    assert!(review.contains("c.break_findings(&super::xrepo::changed_of(&compare))"));
    // Each pass loads the installation's maps for its step.
    for (file, src) in [
        ("plan.rs", plan),
        ("implement.rs", implement),
        ("review_pr.rs", review),
        ("feedback.rs", include_str!("../feedback.rs")),
    ] {
        assert!(src.contains(".load_map(state)"), "{file}");
    }
    let graph = include_str!("../code_graph.rs");
    let load = super::fixture::fn_src(graph, "pub async fn load_map(");
    assert!(load.contains("super::xrepo::RunContracts::load("));
    let offer = super::fixture::fn_src(graph, "pub fn offer(");
    assert!(offer.contains("graphs.contracts()"));
    // Repositories with no record, and dependents of a newly exposed
    // package, are read for their contracts only, whatever their graph's
    // state: never through the graph's own queue, which skips a built one.
    let xrepo = include_str!("../xrepo.rs");
    let load = super::fixture::fn_src(xrepo, "pub async fn load(");
    assert!(load.contains("queue_contract_read(") && !load.contains("queue_full_index("));
    let refresh = super::fixture::fn_src(graph, "async fn refresh_contracts(");
    assert!(refresh.contains("queue_contract_read(") && !refresh.contains("queue_full_index("));
    let read = super::fixture::fn_src(graph, "pub async fn queue_contract_read(");
    assert!(read.contains("mark_read_queued(") && !read.contains("code_graph::mark_queued("));
    assert!(
        super::fixture::fn_src(graph, "pub async fn run(").contains("contracts_pass(state, msg)")
    );
    // Every pass writes onto the newest record, conditioned on its version,
    // and says so when other passes kept winning; no unconditioned write.
    let refresh = super::fixture::fn_src(graph, "async fn refresh_contracts(");
    assert!(refresh.contains("xc::write_pass(&store, branch, &msg.team_id, &mut pass, &keep)"));
    assert!(refresh.contains("Ok(xc::Wrote::Conflict)") && refresh.contains("it wrote nothing"));
    assert!(!graph.contains("save_record("));
    // The index follows every push: the code graph's pass refreshes it.
    let pass = super::fixture::fn_src(graph, "async fn index_pass(");
    assert!(
        pass.contains("refresh_contracts(state, &msg, &snapshot, &all_paths, &head, &branch_head)")
    );
    // Every loop is offered find_consumers and told to ask it first.
    let provider = include_str!("../../agent/provider.rs");
    let loop_ = super::fixture::fn_src(provider, "async fn converse_as(");
    assert!(loop_.contains("common::contracts::team_index("));
    assert!(loop_.contains(".with_index(index, &provider.scope.repo)"));
    let offered = crate::agent::reach::offer(&[crate::agent::llm::ToolDefinition {
        name: "read_file".into(),
        description: String::new(),
        input_schema: serde_json::json!({}),
    }]);
    assert!(offered.iter().any(|t| t.name == xc::TOOL));
    assert!(crate::agent::reach::prompt("You fix code.").contains(&xc::prompt()));
}

/// No prompt or code path limits PR work to one repository.
#[test]
fn no_pr_work_is_limited_to_one_repository() {
    const LIMITS: &[&str] = &[
        "one repository at a time",
        "read only this repository",
        "work only in this repository",
        "only the work's repository",
        "only in this repository",
        "do not read other repositories",
        "don't read other repositories",
        "ignore other repositories",
    ];
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    let mut loads = 0;
    for f in rs_files(&root) {
        let p = f.to_string_lossy().replace('\\', "/");
        if p.contains("/incidents/") {
            continue;
        }
        let text = std::fs::read_to_string(&f).unwrap_or_default();
        let low = text.to_lowercase();
        for l in LIMITS {
            // The one place that says how a run spanning several
            // repositories ends when CI fails: it says so to people, true
            // and named, rather than fixing them one by one.
            let told = p.ends_with("/passes/resume.rs")
                && low.contains(
                    "coderhelm fixes ci one repository at a time and this run spans several",
                );
            if low.contains(l) && !(told && *l == "one repository at a time") {
                found.push(format!("{p}: {l}"));
            }
        }
        // Every graph registry PR work opens may read the team's other
        // repositories: none is opened with an empty list of them.
        let mut rest = text.as_str();
        while let Some(i) = rest.find("RepoGraphs::load(") {
            let call: String = rest[i..].lines().take(9).collect::<Vec<_>>().join("\n");
            if call.contains("Vec::new()") {
                found.push(format!(
                    "{p}: a RepoGraphs::load with no other repositories"
                ));
            }
            loads += 1;
            rest = &rest[i + 1..];
        }
    }
    assert!(loads >= 5, "{loads}");
    assert!(found.is_empty(), "{found:#?}");
}

fn rs_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(dir) else {
        return out;
    };
    for e in rd.flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(rs_files(&p));
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
    out
}

/// What is written into a public repository (a pull request, its
/// commits, its review comments) never names a private repository the
/// work read; a private repository's own writes are never edited.
#[test]
fn every_public_surface_is_held_and_private_ones_reference_freely() {
    let c = run(API);
    // Showing the planner its consumers keeps them for the public target.
    let _ = c.planner_section(&["src/routes/books.ts".into()]);
    assert!(repo_reach::private_for(INSTALLATION, API)
        .iter()
        .any(|r| r.repo == SHOP));
    repo_reach::note_private(
        INSTALLATION,
        API,
        "run-1",
        &[Read {
            repo: SHOP.into(),
            path: "src/pages/book.tsx".into(),
            lines: vec!["  return fetch(`/api/books/${id}`);".into()],
        }],
    );
    let pr = serde_json::json!({
        "title": "Price in cents",
        "body": "Prices are in cents now.\nThe acme/storefront book page reads them at src/pages/book.tsx.",
    });
    let held = crate::clients::github::public_payload(
        INSTALLATION,
        "https://api.github.com/repos/acme/orders-api/pulls",
        &pr,
    );
    assert_eq!(held["body"], "Prices are in cents now.");
    let commit = serde_json::json!({"message": "Cents\n\nMatches acme/storefront.", "tree": "t"});
    let held = crate::clients::github::public_payload(
        INSTALLATION,
        "https://api.github.com/repos/acme/orders-api/git/commits",
        &commit,
    );
    assert_eq!(held["message"], "Cents");
    let review = serde_json::json!({"body": "ok", "comments": [{"path": "src/routes/books.ts", "body": "acme/storefront still calls this."}]});
    let held = crate::clients::github::public_payload(
        INSTALLATION,
        "https://api.github.com/repos/acme/orders-api/pulls/3/reviews",
        &review,
    );
    assert_eq!(
        held["comments"][0]["body"],
        crate::clients::github::LEFT_OUT
    );
    // A private repository's pull request may name what it read.
    let private = crate::clients::github::public_payload(
        INSTALLATION,
        "https://api.github.com/repos/acme/storefront/pulls",
        &pr,
    );
    assert_eq!(private, pr);
    // Another installation's writes to the same repository are its own.
    let other = crate::clients::github::public_payload(
        INSTALLATION + 1,
        "https://api.github.com/repos/acme/orders-api/pulls",
        &pr,
    );
    assert_eq!(other, pr);
}

/// The store as DynamoDB keeps it, in memory.
#[derive(Default)]
struct Kept(std::sync::Mutex<std::collections::HashMap<String, Vec<Vec<u8>>>>);

impl repo_reach::LedgerStore for Kept {
    fn put<'a>(
        &'a self,
        key: &'a str,
        _run: &'a str,
        body: Vec<u8>,
        _: i64,
    ) -> repo_reach::LedgerFut<'a, Result<(), String>> {
        self.0
            .lock()
            .unwrap()
            .entry(key.into())
            .or_default()
            .push(body);
        Box::pin(async { Ok(()) })
    }
    fn load<'a>(
        &'a self,
        key: &'a str,
        max: usize,
    ) -> repo_reach::LedgerFut<'a, Result<Vec<Vec<u8>>, String>> {
        let got: Vec<Vec<u8>> = self
            .0
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .take(max)
            .collect();
        Box::pin(async move { Ok(got) })
    }
}

/// The coder read a private consumer in one invocation; the pull request
/// is written in another, a fresh process with nothing in memory. The
/// write is still held to the read.
#[tokio::test]
async fn a_write_in_a_later_invocation_is_held_to_an_earlier_read() {
    const TARGET: &str = "acme/open-orders";
    repo_reach::set_store(Arc::new(Kept::default()));
    repo_reach::note_private(
        INSTALLATION,
        TARGET,
        "run-7",
        &[Read {
            repo: SHOP.into(),
            path: "src/pages/checkout.tsx".into(),
            lines: vec!["  const total = await fetch(`/api/orders/${id}/total`);".into()],
        }],
    );
    // The loop's end waits for the store (`provider::converse_as`).
    repo_reach::flush().await;
    let provider = include_str!("../../agent/provider.rs");
    assert!(super::fixture::fn_src(provider, "async fn converse_as(")
        .contains("common::repo_reach::flush().await"));
    // A fresh process: nothing kept in memory.
    repo_reach::forget_in_process(INSTALLATION, TARGET);
    let body = serde_json::json!({"body": "Totals load faster.\nThe acme/storefront checkout reads them."});
    let url = format!("https://api.github.com/repos/{TARGET}/pulls");
    assert_eq!(
        crate::clients::github::public_payload(INSTALLATION, &url, &body),
        body
    );
    // The GitHub client fills it from the store before every write.
    repo_reach::refill(INSTALLATION, TARGET).await;
    let held = crate::clients::github::public_payload(INSTALLATION, &url, &body);
    assert_eq!(held["body"], "Totals load faster.");
}

/// The installation's listing can't be read (a refused token, a passing
/// GitHub error). Privacy fails closed: the work's repository counts as
/// public and every other as private. The index view, the tool reads and a
/// later write in a fresh process all stay redacted; reading goes on.
#[tokio::test]
async fn a_listing_failure_fails_closed_on_every_surface() {
    const TARGET: &str = "acme/orders-unlisted";
    let unknown = crate::agent::reach::Visibility::of(&Err("GitHub refused the listing".into()));
    repo_reach::set_store(Arc::new(Kept::default()));
    // The index view: the planner still sees the consumers (reading goes
    // on), the finding never names them, and what it showed is kept.
    let index = bookstore();
    let mut api = index.records[0].clone();
    api.repo = TARGET.into();
    let mut records = index.records.clone();
    records.push(api);
    let c = RunContracts::of(
        Arc::new(Index { records }),
        TARGET,
        unknown.clone(),
        INSTALLATION,
    );
    assert!(c.public_target());
    let section = c.planner_section(&["src/routes/books.ts".into()]);
    assert!(section.contains(SHOP));
    let removed = vec![(
        "src/routes/books.ts".to_string(),
        "@@ -3,1 +3,0 @@\n-app.get('/books/:id', show);\n".to_string(),
    )];
    let f = c.break_findings(&removed);
    assert!(!f.is_empty() && f.iter().all(|f| !f.body.contains(SHOP)));
    // The tool reads: a loop posting to the target keeps what it read.
    struct Nothing;
    #[async_trait::async_trait]
    impl crate::agent::llm::ToolExecutor for Nothing {
        async fn execute(
            &self,
            _: &str,
            _: &serde_json::Value,
        ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
            Ok(serde_json::json!("written"))
        }
    }
    let exec = crate::agent::reach::Exec::new(&Nothing, None, "")
        .posting_to(TARGET, &unknown, INSTALLATION)
        .for_run("run-3");
    let read = serde_json::json!({"repo": APP, "path": "src/orders/listen.ts"});
    let _ = crate::agent::llm::ToolExecutor::execute(&exec, "read_file", &read).await;
    // Reading went on, and what it read is kept for the target.
    assert!(repo_reach::private_for(INSTALLATION, TARGET)
        .iter()
        .any(|r| r.repo == APP));
    // A later write, in a fresh process, toward the target.
    repo_reach::flush().await;
    repo_reach::forget_in_process(INSTALLATION, TARGET);
    repo_reach::refill(INSTALLATION, TARGET).await;
    let body = serde_json::json!({"body": "Orders load faster.\nThe acme/storefront book page and acme/reader-app listener follow."});
    let url = format!("https://api.github.com/repos/{TARGET}/pulls");
    let held = crate::clients::github::public_payload(INSTALLATION, &url, &body);
    assert_eq!(held["body"], "Orders load faster.");
}
