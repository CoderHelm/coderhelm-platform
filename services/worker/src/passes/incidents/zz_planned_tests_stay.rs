//! zz. A plan listed the cases of a new test one by one and the coder wrote
//! them. The tests and scope check measured them against the changed code,
//! which it read as none because the change was a page object of the
//! end-to-end tests, and had them cut. The check of planned work then found
//! exactly those cases missing, and a round on the pull request wrote them
//! again.
//!
//! Guarantee, replayed through both checks with one run's ledger (an
//! invented shop; nothing from a real run): over the size limit, one
//! question to the model settles which of the added cases nobody asked for,
//! and only those go to the round that makes the tests smaller. Without an
//! answer nothing is cut. Page objects and helpers are the changed code of
//! a change about them.

use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::models::{TicketMessage, TicketSource, TokenUsage};
use crate::passes::plan::PlanResult;
use crate::passes::proof::{self, RunEvidence};
use crate::passes::run_guard::{Ledger, LedgerCell};
use crate::passes::{habits_check, minimal_change, FileCache};
use crate::replay_git::Git;
use crate::replay_local::{self, deep, streamed, TEAM};

const TEST: &str = "e2e/pages/receipt-page.test.ts";
const PAGE: &str = "e2e/pages/receipt-page.ts";
const APP: &str = "src/receipt/total.ts";
const BRANCH: &str = "coderhelm/shop-61";
const RUN: &str = "01RUNPLANNEDTESTS000000000";

/// The cases the plan lists.
const PLANNED: [&str; 14] = [
    "reads a total with cents",
    "reads a total without cents",
    "reads a total with a thousands comma",
    "reads a refund as a negative amount",
    "reads a zero total",
    "ignores the currency symbol",
    "ignores spaces around the amount",
    "reads the gift card line",
    "reads the shipping line",
    "reads the tax line",
    "finds a line by its label",
    "fails with the label it looked for",
    "fails with the text it could not read",
    "waits for the receipt to load",
];

/// A test file with these cases, about sixteen lines each.
fn test_file(cases: &[&str]) -> String {
    let mut out = "import { ReceiptPage } from \"./receipt-page\";\n\n".to_string();
    for (n, c) in cases.iter().enumerate() {
        out.push_str(&format!("it(\"{c}\", async () => {{\n"));
        for i in 0..13 {
            out.push_str(&format!("  await step{n}(\"part {i} of {n}\");\n"));
        }
        out.push_str(&format!("  expect(await amount{n}()).toBe({n});\n}});\n\n"));
    }
    out
}

fn code(lines: usize) -> String {
    (0..lines)
        .map(|i| format!("export const part{i} = read({i});\n"))
        .collect()
}

fn tasks(code: &str) -> String {
    let mut out = format!("- [ ] `{TEST}`: [create] Unit tests of the receipt, one by one\n");
    for c in PLANNED {
        out.push_str(&format!("  - {c}\n"));
    }
    out.push_str(&format!("- [ ] `{code}`: [modify] Read every amount\n"));
    out
}

fn calls(tool: &str, input: Value) -> String {
    [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"x",
            "content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,
            "content_block":{"type":"tool_use","id":"t0","name":tool,"input":{}}}),
        json!({"type":"content_block_delta","index":0,
            "delta":{"type":"input_json_delta","partial_json":input.to_string()}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
    .collect()
}

struct Run {
    /// Never dropped: later steps ask for services the stand-in doesn't have.
    _aws: std::mem::ManuallyDrop<crate::fake_aws::Fake>,
    state: crate::WorkerState,
    git: Arc<Mutex<Git>>,
    /// What each coding round was told.
    told: Arc<Mutex<Vec<String>>>,
    /// The questions which cases nobody asked for.
    asked: Arc<Mutex<Vec<String>>>,
    msg: TicketMessage,
    plan: PlanResult,
    ledger: LedgerCell,
}

impl Run {
    /// A branch with the planned tests and `extra` cases written, and
    /// `lines` changed lines in `code`. Asked which cases nobody asked for,
    /// the model names `unasked`, or nothing that can be read.
    async fn built(
        code_path: &str,
        lines: usize,
        extra: &[&'static str],
        unasked: Option<&'static [&'static str]>,
    ) -> Run {
        let aws = crate::fake_aws::start().await;
        let mut git = Git::new();
        let all: Vec<&'static str> = PLANNED.iter().chain(extra).copied().collect();
        git.coderhelm_writes(BRANCH, (TEST, &test_file(&all)), "Test the receipt");
        git.coderhelm_writes(BRANCH, (code_path, &code(lines)), "Read every amount");
        let git = Arc::new(Mutex::new(git));
        let served = git.clone();
        let http = replay_local::github(Arc::new(move |m: &str, p: &str, b: &[u8]| {
            served.lock().unwrap().answer(m, p, b)
        }))
        .await;
        let told: Arc<Mutex<Vec<String>>> = Default::default();
        let asked: Arc<Mutex<Vec<String>>> = Default::default();
        let (heard, asked_of, repo) = (told.clone(), asked.clone(), git.clone());
        let reply = move |req: &Value| {
            let system = req["system"].to_string();
            if system.contains("You check a code change before its pull request opens") {
                // The judge holds the branch to the plan's list.
                let now = repo.lock().unwrap().read(BRANCH, TEST).unwrap_or_default();
                let missing: Vec<&str> = PLANNED
                    .into_iter()
                    .filter(|c| !now.contains(&format!("it(\"{c}\"")))
                    .collect();
                let findings = if missing.is_empty() {
                    json!([])
                } else {
                    json!([{"point": "planned_work", "settle": "write them",
                        "detail": format!("`{TEST}` lacks the cases {}", missing.join("; "))}])
                };
                return streamed(&json!({"findings": findings}).to_string());
            }
            if system.contains("which test cases of a code change nobody asked for") {
                let listed = req["messages"].to_string().replace("\\n", "\n");
                asked_of.lock().unwrap().push(listed.clone());
                let Some(unasked) = unasked else {
                    return streamed("I can't say.");
                };
                let numbers: Vec<u64> = listed
                    .lines()
                    .filter_map(|l| l.split_once(". "))
                    .filter(|(_, title)| unasked.contains(title))
                    .filter_map(|(n, _)| n.parse().ok())
                    .collect();
                return streamed(&json!({"nobody_asked_for": numbers}).to_string());
            }
            let codes = req["tools"]
                .as_array()
                .is_some_and(|t| t.iter().any(|t| t["name"] == "write_file"));
            // Only what the round was told: the coder's own writes come after
            // it and name every case they keep.
            let said = req["messages"][0].to_string();
            if !codes {
                return streamed("{}");
            }
            if !req["messages"].to_string().contains("tool_result") {
                heard.lock().unwrap().push(said.clone());
            }
            let now = repo.lock().unwrap().read(BRANCH, TEST).unwrap_or_default();
            let there: Vec<&str> = all
                .iter()
                .copied()
                .filter(|c| now.contains(&format!("it(\"{c}\"")))
                .collect();
            // A coder cuts a part with each write. Told only that the tests
            // are too large it cuts too far; told which cases, it takes out
            // those.
            let text = if said.contains("The tests are") {
                if there.len() <= 2 {
                    return streamed("{}");
                }
                test_file(&there[..(there.len() * 2).div_ceil(3).max(2)])
            } else {
                let mut gone = 0;
                let left: Vec<&str> = there
                    .iter()
                    .copied()
                    .filter(|c| {
                        let named = said.contains(&format!("\\\"{c}\\\""));
                        gone += usize::from(named);
                        !named || gone > 8
                    })
                    .collect();
                if left.len() == there.len() {
                    return streamed("{}");
                }
                test_file(&left)
            };
            calls(
                "write_file",
                json!({"path": TEST, "content": text, "message": "Change the receipt's tests",
                    "reason": "The round asks for it."}),
            )
        };
        let key = format!("replay-{}", ulid::Ulid::new());
        replay_local::serve_model(&key, Arc::new(reply)).await;
        let state =
            crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
        aws.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("SETTINGS#MODEL_PROVIDER")),
                ("api_key", json!(key)),
            ],
        );
        aws.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(RUN)),
                ("ticket_id", json!("SHOP-61")),
                ("status", json!("running")),
            ],
        );
        Run {
            _aws: std::mem::ManuallyDrop::new(aws),
            state,
            git,
            told,
            asked,
            msg: TicketMessage {
                team_id: TEAM.into(),
                ticket_id: "SHOP-61".into(),
                title: "Receipt amounts are read wrong".into(),
                body: "The receipt's amounts are read wrong in the tests.".into(),
                source: TicketSource::Jira,
                installation_id: 7,
                base_branch: "main".into(),
                repo_owner: "fernway".into(),
                repo_name: "shop".into(),
                ..Default::default()
            },
            plan: PlanResult {
                proposal: "Read every amount".into(),
                design: String::new(),
                tasks: tasks(code_path),
                spec: String::new(),
                repo_tasks: Vec::new(),
                fix: None,
            },
            ledger: LedgerCell::new(
                "",
                Ledger {
                    // No step of their own for the sandbox runs here.
                    no_proof_step: true,
                    ..Default::default()
                },
            ),
        }
    }

    /// One of the run's checks, the proof check or the tests and scope one.
    async fn checks(&self, tests_and_scope: bool) -> Vec<String> {
        let provider = crate::agent::provider::ModelProvider::load_for_team(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
            TEAM,
        )
        .await
        .unwrap();
        let github = crate::clients::github::GitHubClient::new(
            &self.state.secrets.github_app_id,
            &self.state.secrets.github_private_key,
            7,
            &self.state.http,
        )
        .unwrap();
        let file_cache = FileCache::new();
        let work = proof::Work {
            state: &self.state,
            msg: &self.msg,
            github: &github,
            plan: &self.plan,
            branch: BRANCH,
            rules: &[],
            repo_instructions: "",
            provider: &provider,
            file_cache: &file_cache,
            run_id: RUN,
            deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(600)),
            generated: &[],
            ledger: &self.ledger,
        };
        let mut evidence = RunEvidence::default();
        let mut usage = TokenUsage::default();
        if tests_and_scope {
            let facts = habits_check::gate(&work, &mut evidence, &mut usage, || true, || 0).await;
            let facts = facts.expect("the check ran").expect("a plan with files");
            facts.wider.iter().map(|w| w.what.clone()).collect()
        } else {
            let gaps = proof::prove(&work, &mut evidence, &mut usage, || true).await;
            proof::planned_work(&gaps)
                .iter()
                .map(|f| f.detail.clone())
                .collect()
        }
    }

    fn cases_there(&self) -> usize {
        self.there(&PLANNED)
    }

    /// How many of `cases` the test on the branch holds.
    fn there(&self, cases: &[&str]) -> usize {
        let now = self.git.lock().unwrap().read(BRANCH, TEST).unwrap();
        cases
            .iter()
            .filter(|c| now.contains(&format!("it(\"{c}\"")))
            .count()
    }

    fn rounds(&self) -> Vec<String> {
        self.told.lock().unwrap().clone()
    }

    /// No fix round of the proof check is left.
    fn spend_the_rounds(&self) {
        self.ledger.update(|l| {
            l.proof.rounds = proof::MAX_FIX_ROUNDS;
            l.proof.stopped = true;
        });
    }
}

#[test]
fn the_cases_a_plan_lists_are_never_cut() {
    deep(|| async {
        // A change of a page object, with the fourteen listed cases.
        let r = Run::built(PAGE, 12, &[], Some(&[])).await;
        assert!(r.checks(false).await.is_empty());
        let wider = r.checks(true).await;
        // The two checks agree: a later step finds nothing missing.
        r.spend_the_rounds();
        let missing = r.checks(false).await;
        assert!(missing.is_empty(), "{missing:?}");
        assert!(wider.is_empty(), "{wider:?}");
        assert_eq!(r.cases_there(), PLANNED.len(), "{:#?}", r.rounds());
        assert!(r.rounds().is_empty(), "{:#?}", r.rounds());
    });
}

/// Cases of the coder's own, beside the plan's.
const OWN: [&str; 12] = [
    "prints page one",
    "prints page two",
    "opens the drawer",
    "closes the drawer",
    "keeps the scroll position",
    "loads the logo",
    "shows the barcode",
    "hides the banner",
    "sorts by date",
    "sorts by store",
    "links to help",
    "links to returns",
];

#[test]
fn only_the_cases_nobody_asked_for_are_cut() {
    deep(|| async {
        // Twelve cases nobody asked for beside the plan's fourteen.
        let r = Run::built(APP, 12, &OWN, Some(&OWN)).await;
        let wider = r.checks(true).await;
        // The two checks agree: a later step finds nothing missing.
        r.spend_the_rounds();
        let missing = r.checks(false).await;
        assert!(missing.is_empty(), "{missing:?}");
        assert!(wider.is_empty(), "{wider:?}");
        assert_eq!(r.there(&OWN), 0);
        assert_eq!(r.cases_there(), PLANNED.len());
        // The question had the plan's task and every case; what it found
        // asked for isn't asked about again.
        let asked = r.asked.lock().unwrap().clone();
        assert_eq!(asked.len(), 1, "{asked:#?}");
        assert!(asked[0].contains("one by one") && asked[0].contains("26. links to returns"));
    });
}

#[test]
fn only_what_the_answer_names_reaches_the_round() {
    deep(|| async {
        let r = Run::built(APP, 12, &OWN, Some(&["loads the logo", "sorts by date"])).await;
        let wider = r.checks(true).await;
        let rounds = r.rounds();
        assert_eq!(rounds.len(), 1, "{rounds:#?}");
        for c in PLANNED.iter().chain(&OWN) {
            let named = rounds[0].contains(&format!("\\\"{c}\\\""));
            assert_eq!(
                named,
                ["loads the logo", "sorts by date"].contains(c),
                "{c}"
            );
        }
        assert_eq!((r.cases_there(), r.there(&OWN)), (14, 10));
        assert!(wider.is_empty(), "{wider:?}");
    });
}

#[test]
fn without_an_answer_nothing_is_cut() {
    deep(|| async {
        let r = Run::built(APP, 12, &OWN, None).await;
        let wider = r.checks(true).await;
        assert!(wider.is_empty(), "{wider:?}");
        assert!(r.rounds().is_empty(), "{:#?}", r.rounds());
        assert_eq!((r.cases_there(), r.there(&OWN)), (14, 12));
        assert_eq!(r.asked.lock().unwrap().len(), 1);
    });
}

fn added(path: &str, text: &str) -> (String, String, String) {
    let patch: String = text.lines().map(|l| format!("+{l}\n")).collect();
    (path.into(), "added".into(), patch)
}

fn sizes(diff: &minimal_change::Diff, ticket: &str) -> Vec<String> {
    minimal_change::check(diff, &[], ticket, true)
        .into_iter()
        .filter(|w| w.kind == minimal_change::Kind::TestSize)
        .map(|w| w.what)
        .collect()
}

#[test]
fn test_support_code_is_the_changed_code_of_a_change_about_it() {
    let test = added(TEST, &test_file(&PLANNED));
    // Nothing to measure against is no finding.
    assert!(sizes(std::slice::from_ref(&test), "Read the receipt").is_empty());
    // A page object is the change: a test in proportion to it stands, one
    // far past it doesn't.
    let large = [added(PAGE, &code(120)), test.clone()];
    assert!(sizes(&large, "Read the receipt").is_empty());
    let small = [added(PAGE, &code(10)), test.clone()];
    assert!(sizes(&small, "Read the receipt")[0].contains("against 10 lines"));
    // Beside app code, a page object stays part of the tests.
    let app = [added(APP, &code(10)), added(PAGE, &code(120)), test.clone()];
    assert!(sizes(&app, "Read the receipt")[0].contains("against 10 lines"));
}
