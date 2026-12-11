//! xj. The acme bookstore's ticket for a nightly stock sync planned two
//! repositories: `acme/bookstore-infra` (the scheduled function's module)
//! and `acme/bookstore-api` (the function's code, its tests, a migration
//! and its deploy workflow). The run opened a pull request in the infra
//! repository only, whose function was a placeholder file; the API
//! repository's plan check said "unfinished" and the multi-repository loop
//! read that as a failed repository and went on. CoderHelm's own review
//! asked for changes on the infra pull request twice (an acceptance line
//! the change doesn't deliver), a fix round worked for hours on a branch
//! where the fix couldn't live, listed the findings as deferred, and the
//! run ended "Done" while its page said both "Waiting on: a person" and
//! "Nothing needed from you". The review's additional findings rendered as
//! "💬 `` — An acceptance line…".
//!
//! The invariants, in code:
//!
//! 1. A run never ends done, waiting or handed off while its own plan has
//!    tasks in a repository it can write to: every such ending is written
//!    under `run_ending::PLAN_GATE` (the run's `plan_owed` count is 0), and
//!    a source scan refuses an ending path outside that gate.
//! 2. A pull request is never offered for review while it ships a
//!    placeholder in place of what the ticket needs, or while another part
//!    of the plan is unbuilt (`common::stub_check`, `ready::offer_blocked`).
//! 3. Only a typed person-only reason defers a finding
//!    (`own_review_ledger::typed_settle`); the rest of the plan comes first.
//! 4. Nothing says a person is needed without #930's typed hand-off
//!    (`PersonOnly`): the standing, the draft hold and the page's line read
//!    it, and a source scan refuses a new untyped claim.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::merge_standing::{decide, Facts as StandingFacts};
use common::plan_repos::{Next, PlanRepos};
use common::waiting_line::{line, names_a_person, Inputs};

use super::fixture::fn_src;
use crate::passes::own_review_ledger::{typed_settle, Ledger, Settled, Track};
use crate::passes::ready::{self, Ci, Decision, Facts};

const INFRA: &str = "acme/bookstore-infra";
const API: &str = "acme/bookstore-api";
const HEAD: &str = "5b1c9e0d2a7f4e3b8c6d1a0f9e8d7c6b5a4f3e2d";

/// The plan the run wrote: four infra tasks done, and the API's 25 with
/// four done.
fn tasks() -> String {
    let mut t = format!("## {INFRA}\n");
    for i in 1..=4 {
        t.push_str(&format!("- [x] 1.{i} Stock sync module, step {i}\n"));
    }
    t.push_str(&format!("## {API}\n"));
    for i in 1..=25 {
        let mark = if i <= 4 { "x" } else { " " };
        t.push_str(&format!("- [{mark}] 2.{i} Sync handler, step {i}\n"));
    }
    t
}

fn mod_src() -> &'static str {
    include_str!("../mod.rs")
}

#[test]
fn a_two_repo_plan_opens_both_pull_requests_and_finishes_both() {
    let plan = PlanRepos::of_tasks(API, &tasks()).unwrap();
    assert_eq!(plan.counts(), (8, 29), "the run page's 8 of 29");
    // Only the infra pull request open: the run owes the API repository and
    // builds it next, never finishes.
    let one = plan.clone().with_prs([(INFRA, 41)]);
    assert_eq!(one.next(), Next::Build(vec![API.to_string()]));
    // Both open: done.
    let both = one.with_prs([(API, 12)]);
    assert_eq!(both.next(), Next::Done);
    assert_eq!(both.part_label(INFRA).as_deref(), Some("part 1 of 2"));
    assert_eq!(both.part_label(API).as_deref(), Some("part 2 of 2"));

    // The multi-repository loop keeps a repository whose plan check said
    // "unfinished" as owed, records the plan where the end gate reads it,
    // and takes a fresh step for it before the pull requests are linked.
    let src = mod_src();
    let start = src.find("// --- Multi-repo path ---").unwrap();
    let block = &src[start
        ..start
            + src[start..]
                .find("Multi-repo run set to awaiting_ci")
                .unwrap()];
    let record = block
        .find("plan_continue::record(")
        .expect("the plan is recorded");
    let build = block
        .find("if let common::plan_repos::Next::Build(owed) = plan_repos.next()")
        .expect("an owed repository is built next");
    let link = block.find("pr::link_siblings(").unwrap();
    let ci = block.find("attr_s(\"awaiting_ci\")").unwrap();
    assert!(
        record < build && build < link && link < ci,
        "record, build, link, then wait on CI"
    );
    assert!(block[build..link].contains("send_next_step("));
}

#[test]
fn the_pull_requests_name_their_part_and_the_order_they_merge_in() {
    let prs = vec![
        crate::passes::completeness::Sibling {
            repo: INFRA.into(),
            number: 41,
        },
        crate::passes::completeness::Sibling {
            repo: API.into(),
            number: 12,
        },
    ];
    let infra = crate::passes::completeness::merge_order_section(&prs, 0);
    assert!(infra.contains("part 1 of 2"), "{infra}");
    assert!(
        infra.contains("acme/bookstore-api#12 (part 2 of 2)"),
        "{infra}"
    );
    let api = crate::passes::completeness::merge_order_section(&prs, 1);
    assert!(api.contains("This pull request is part 2 of 2"), "{api}");
}

#[test]
fn an_own_review_block_whose_fix_is_in_the_other_repo_is_built_there_not_deferred() {
    // The fix round's entry point asks the plan first, before the ledger
    // decides anything (a round, a deferral, a note).
    let src = include_str!("../resume.rs");
    let q = fn_src(src, "pub(crate) async fn queue_own_review_round(");
    let plan = q
        .find("plan_continue::continue_if_owed(")
        .expect("the plan comes first");
    let ledger = q.find("ledger.decide(").unwrap();
    assert!(plan < ledger);
    // A draft whose plan still owes the API repository is never offered
    // for review, however green and approved: a wait, never a person's.
    let f = Facts {
        draft: true,
        ci: Ci {
            green: true,
            why: String::new(),
        },
        approved: true,
        plan_owed: vec![API.into()],
        ..Default::default()
    };
    match ready::decide(&f) {
        Decision::Wait { why, .. } => assert!(why.contains(API), "{why}"),
        other => panic!("{other:?}"),
    }
    // The standing says CoderHelm builds it; nobody is asked.
    let s = decide(
        INFRA,
        &StandingFacts {
            head: HEAD.into(),
            reviewer_on: true,
            own_verdict: Some(("REQUEST_CHANGES".into(), HEAD.into())),
            auto_merge: true,
            plan_owed: vec![API.into()],
            ..Default::default()
        },
    );
    assert_eq!(s.code, "building_plan");
    assert!(!s.needs_person);
}

#[test]
fn a_placeholder_is_never_offered_for_review() {
    let files = vec![common::stub_check::Changed {
        path: "modules/stock_sync/placeholder/index.js".to_string(),
        status: "added".to_string(),
        patch:
            "@@ -0,0 +1,3 @@\n+exports.handler = async (event) => {\n+  return { ok: true };\n+};\n"
                .to_string(),
    }];
    let stubs: Vec<String> = common::stub_check::stubs(&files)
        .iter()
        .map(common::stub_check::Stub::line)
        .collect();
    assert_eq!(stubs.len(), 1);
    let f = Facts {
        draft: true,
        ci: Ci {
            green: true,
            why: String::new(),
        },
        approved: true,
        stubs,
        ..Default::default()
    };
    assert!(matches!(ready::decide(&f), Decision::Wait { .. }));
    // The fix removes the placeholder and adds the real code: the listing
    // still names the removed path, and it is no longer a stub.
    let fixed = vec![
        common::stub_check::Changed {
            path: "modules/stock_sync/placeholder/index.js".to_string(),
            status: "removed".to_string(),
            patch: "@@ -1,3 +0,0 @@\n-exports.handler = async (event) => {\n-  return { ok: true };\n-};\n"
                .to_string(),
        },
        common::stub_check::Changed {
            path: "modules/stock_sync/index.js".to_string(),
            status: "added".to_string(),
            patch: "@@ -0,0 +1 @@\n+exports.handler = async (event) => syncStock(event.date);\n"
                .to_string(),
        },
    ];
    assert!(common::stub_check::stubs(&fixed).is_empty());
    // A diff that couldn't be listed is never offered unread.
    let unread = Facts {
        stubs: Vec::new(),
        diff_unread: true,
        ..f.clone()
    };
    assert!(ready::offer_blocked(&unread).is_some());
    assert!(matches!(ready::decide(&unread), Decision::Wait { .. }));
    // The mechanical check sits right before GitHub's ready-for-review, in
    // the one place that asks for it.
    let src = include_str!("../ready.rs");
    let make = fn_src(src, "async fn make_ready(");
    let check = make
        .find("offer_blocked(f)")
        .expect("checked before marking ready");
    let mark = make.find(concat!(".mark_pr", "_ready(")).unwrap();
    assert!(check < mark);
}

fn ledger_with(item: &str, settled: Settled) -> Ledger {
    Ledger {
        findings: vec![Track {
            item: item.into(),
            settled: Some(settled),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn only_a_typed_person_only_reason_defers() {
    const ITEM: &str =
        "An acceptance line the change doesn't deliver (`modules/stock_sync/main.tf:169`)";
    // CoderHelm's own note: never deferred.
    let noted = ledger_with(
        ITEM,
        Settled::Noted {
            why: "every approach taken".into(),
        },
    );
    let own = typed_settle(
        &noted,
        &[],
        &[],
        &[(ITEM.into(), "every approach taken".into())],
        &[],
    );
    assert!(own.is_err());
    // A "reason" that is no person-gate reason: never deferred.
    let untyped = ledger_with(
        ITEM,
        Settled::Deferred {
            reason: "no progress".into(),
            what: String::new(),
        },
    );
    assert!(typed_settle(
        &untyped,
        &[(ITEM.into(), "no progress".into())],
        &[],
        &[],
        &[]
    )
    .is_err());
    // A credential only a person holds: deferred, typed and named.
    let typed = ledger_with(
        ITEM,
        Settled::Deferred {
            reason: "credential".into(),
            what: "Add the STOCK_FEED_TOKEN secret in the API repository's settings".into(),
        },
    );
    let lines = typed_settle(&typed, &[(ITEM.into(), "credential".into())], &[], &[], &[]).unwrap();
    assert!(lines[0].contains("STOCK_FEED_TOKEN"), "{lines:?}");
}

#[test]
fn the_page_never_says_waiting_on_a_person_and_nothing_needed_at_once() {
    let base = StandingFacts {
        head: HEAD.into(),
        reviewer_on: true,
        own_verdict: Some(("REQUEST_CHANGES".into(), HEAD.into())),
        auto_merge: true,
        require_human_approval: true,
        ..Default::default()
    };
    let s = decide(INFRA, &base);
    let l = line(&Inputs {
        pr: 41,
        standing: Some(&s),
        ..Default::default()
    });
    // One state: the badge ("Needs a person" / "Nothing needed from you")
    // reads `needs_person`; the line names a person exactly then.
    assert!(!s.needs_person);
    assert!(!names_a_person(&l), "{l}");
    assert!(
        !l.contains("could not make") && !l.contains("a person"),
        "{l}"
    );
}

#[test]
fn a_repo_rule_approval_reads_exactly_that() {
    let s = decide(
        INFRA,
        &StandingFacts {
            head: HEAD.into(),
            reviewer_on: true,
            own_verdict: Some(("APPROVE".into(), HEAD.into())),
            auto_merge: true,
            require_human_approval: true,
            approvals_required: 1,
            ..Default::default()
        },
    );
    assert!(s.needs_person && s.person_only().is_some());
    let l = line(&Inputs {
        pr: 41,
        standing: Some(&s),
        ..Default::default()
    });
    assert_eq!(l, "Needs 1 approval from a person (repo rule) on #41.");
}

#[test]
fn an_empty_finding_place_fails_the_guard_and_is_never_rendered() {
    assert!(common::rendered::person_text(
        "- 💬 `` — An acceptance line the change doesn't deliver"
    )
    .is_some());
    let f = crate::passes::review_agent::Finding {
        file: String::new(),
        line: 0,
        severity: "low".into(),
        category: "correctness".into(),
        title: "An acceptance line the change doesn't deliver".into(),
        body: "The ticket asks for the nightly stock sync to run.".into(),
        ..Default::default()
    };
    let p = crate::passes::review_agent::to_postable(&[f], &HashMap::new(), &HashMap::new());
    let body = format!("#### Additional findings\n{}", p.unanchored_md);
    assert!(!body.contains("``"), "{body}");
    assert_eq!(common::rendered::person_text(&body), None, "{body}");
}

#[test]
fn a_stuck_run_is_picked_up_by_the_sweep() {
    let plan = PlanRepos::of_tasks(API, &tasks()).unwrap();
    let pr = common::run_prs::RunPr {
        repo: INFRA.into(),
        pr_number: 41,
        branch: "coderhelm/stock-sync-bookstore-infra".into(),
        url: format!("https://github.com/{INFRA}/pull/41"),
        outcome: String::new(),
    };
    let item: HashMap<String, AttributeValue> = HashMap::from([
        ("team_id".into(), AttributeValue::S("T1".into())),
        ("run_id".into(), AttributeValue::S("R1".into())),
        ("status".into(), AttributeValue::S("completed".into())),
        (
            common::plan_repos::FIELD.into(),
            AttributeValue::S(plan.to_json()),
        ),
        (
            common::run_prs::FIELD.into(),
            AttributeValue::L(vec![pr.to_attr()]),
        ),
    ]);
    let read = crate::passes::plan_continue::of_item(&item).unwrap();
    assert_eq!(read.owed(), vec![API.to_string()]);
    assert!(crate::passes::plan_continue::wants_continue(&item, &read));
    // The sweep runs on deploy and every 15 minutes.
    let recover = include_str!("../recover.rs");
    let sweep = fn_src(recover, "pub async fn self_heal_sweep(");
    assert!(sweep.contains("plan_continue::sweep(state)"));
}

/// Every source file of the three services, outside tests.
fn sources() -> Vec<(String, String)> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut out = Vec::new();
    let mut stack = vec![
        root.join("common/src"),
        root.join("worker/src"),
        root.join("gateway/src"),
    ];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                if !p.ends_with("incidents") {
                    stack.push(p);
                }
            } else if p.extension().is_some_and(|x| x == "rs") {
                let text = std::fs::read_to_string(&p).unwrap_or_default();
                let code = text.split("#[cfg(test)]").next().unwrap_or("").to_string();
                out.push((p.to_string_lossy().replace('\\', "/"), code));
            }
        }
    }
    out
}

/// The owner's rule: no text claims a person is needed without #930's
/// typed hand-off. Each file that writes such a claim either builds it
/// from `PersonOnly` (or the human-only list #930 types it from), or is a
/// prompt or a check that names the rule to a model. A new file with a
/// claim fails here until it goes through the type.
#[test]
fn no_text_claims_a_person_is_needed_without_the_typed_hand_off() {
    const CLAIMS: &[&str] = &[
        "waiting on: a person",
        "needs a person",
        "waits on a person",
        "a person must",
        "only a person can",
    ];
    // Words to a model, or the checks that refuse such claims: never shown
    // to a person as their to-do.
    const MODEL_OR_CHECK: &[&str] = &[
        "worker/src/passes/person_gate.rs",
        "worker/src/passes/fix_location.rs",
        "worker/src/passes/supervisor.rs",
        "worker/src/passes/outside_work.rs",
        "common/src/person_only.rs",
        "common/src/rendered.rs",
        // The planner's instructions and the human-only words it is given.
        "worker/src/passes/habits.rs",
        "worker/src/passes/ownership.rs",
        // The heading over the plan's questions (each one the person gate
        // passed as a question only a person answers), read and written.
        "worker/src/passes/description_facts.rs",
        "worker/src/passes/completeness.rs",
        // The planner's and the reviewer's instructions to their models,
        // and the description eval's recorded fixtures.
        "worker/src/passes/plan.rs",
        "worker/src/passes/description_eval.rs",
        "worker/src/passes/review_agent.rs",
        // A tool's result read by the model (the team's agent policy asks
        // its approver), never a line on a run page.
        "worker/src/passes/live_sources.rs",
        "common/src/agent_policy/gate.rs",
        // The description writer's instructions for manual checks.
        "worker/src/passes/pr.rs",
    ];
    let typed = [
        "person_only",
        "PersonOnly",
        "needs_person()",
        "HumanOnly",
        "person_gate::Reason",
        // The ledger's typed accessor (`Ledger::person_of`).
        "person_of(",
    ];
    let mut bad = Vec::new();
    for (path, code) in sources() {
        if MODEL_OR_CHECK.iter().any(|m| path.ends_with(m)) {
            continue;
        }
        let low = code.to_lowercase();
        let claims: Vec<&&str> = CLAIMS
            .iter()
            .filter(|c| {
                low.lines()
                    .filter(|l| !l.trim_start().starts_with("//"))
                    // A log line is for CoderHelm's maintainers.
                    .filter(|l| {
                        !["info!(", "warn!(", "error!(", "debug!("]
                            .iter()
                            .any(|m| l.contains(m))
                    })
                    .any(|l| {
                        l.contains(&format!("\"{}", c))
                            || l.contains(&format!(" {c}")) && l.contains('"')
                    })
            })
            .collect();
        if claims.is_empty() {
            continue;
        }
        if !typed.iter().any(|t| code.contains(t)) {
            bad.push(format!("{path}: {claims:?}"));
        }
    }
    assert!(
        bad.is_empty(),
        "a text claims a person is needed without the typed hand-off (common::person_only::PersonOnly):\n{}",
        bad.join("\n")
    );
}
