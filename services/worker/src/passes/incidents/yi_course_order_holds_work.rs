//! yi. Navigator's order rules (invented tickets ACME-9 and ACME-12). A person
//! says "ACME-12 starts after ACME-9 merges" and "ACME-12 is held until
//! ACME-9 is in production". The order has to hold: a run that is about to
//! start waits, the merge waits for the deploy, nothing starts or merges on
//! a guess, and the plan's own waits and the runs waiting on a change work
//! exactly as before.
//!
//! Guarantees:
//!
//! - a start rule holds the ticket's run until the other ticket merged, and
//!   the merge, from any pull request, releases it;
//! - a deploy rule holds the merge until a deploy that contains the other
//!   ticket's merge commit; a repository with no deploy signal stays
//!   unknown, never "not deployed" and never "deployed";
//! - a rule that could never be met (a loop) is refused with the loop;
//! - a plan's task waits and a run's wait for a change keep their own
//!   release, are read as rules, and are never held a second time;
//! - one team never sees or is held by another team's rules;
//! - the page, the MCP tools and Chat answer from the same functions.

use common::course_model::{NoBrain, RuleKind};
use common::course_state::{
    item_state, keys_of_pr, record_merge, Compare, DeployMark, Facts, FixedCompare, MemoryFacts,
};
use common::course_view::{build, Board, Input, PrIn, RawItem};
use common::order_rules::{
    add, blockers, draft_to_rule, Ctx, Draft, Gate, ItemState, MemoryRules, Rule, RuleError,
    RuleStore, Source, Tri,
};

const A: &str = "TEAM#acme";
const B: &str = "TEAM#other";

const COURSE: &str = include_str!("../../../../gateway/src/routes/course.rs");
const MCP: &str = include_str!("../../../../gateway/src/mcp_server.rs");
const CHAT_WORK: &str = include_str!("../../../../gateway/src/routes/chat_work.rs");
const WEBHOOK: &str = include_str!("../../../../gateway/src/routes/github_webhook.rs");
const ORCHESTRATE: &str = include_str!("../mod.rs");
const CHANGE_WAIT: &str = include_str!("../change_wait.rs");
const AWAIT_MERGE: &str = include_str!("../await_merge.rs");
const ORDER_GATE: &str = include_str!("../order_gate.rs");

fn rule(subject: &str, kind: RuleKind, object: Option<&str>) -> Rule {
    let d = Draft {
        subject_key: subject.into(),
        kind: Some(kind),
        object_key: object.map(str::to_string),
        ..Draft::default()
    };
    draft_to_rule(&d, Source::Person, true, "ana", 1).unwrap()
}

async fn held(
    rules: &[Rule],
    facts: &MemoryFacts,
    cmp: &dyn Compare,
    team: &str,
    subject: &str,
    gate: Gate,
) -> Vec<String> {
    let mut states = std::collections::HashMap::new();
    for r in rules {
        if let Some(o) = &r.object_key {
            states.insert(
                o.clone(),
                item_state(facts as &dyn Facts, cmp, team, o, false).await,
            );
        }
    }
    let of = |k: &str| {
        states
            .get(k)
            .cloned()
            .unwrap_or_else(|| ItemState::unknown("not read"))
    };
    let ctx = Ctx {
        state_of: &of,
        sprint: None,
    };
    blockers(rules, subject, gate, &ctx)
        .into_iter()
        .map(|b| b.text)
        .collect()
}

#[tokio::test]
async fn a_start_rule_holds_the_run_until_the_other_ticket_merges() {
    let store = MemoryRules::default();
    let r = add(
        &store,
        A,
        rule("ACME-12", RuleKind::StartAfter, Some("ACME-9")),
        &[],
    )
    .await
    .unwrap();
    let facts = MemoryFacts::default();
    let cmp = FixedCompare::default();
    let rules = store.read(A).await.unwrap().rules;
    assert_eq!(
        held(&rules, &facts, &cmp, A, "ACME-12", Gate::Start).await,
        vec!["Waits on ACME-9 to merge".to_string()]
    );
    // A person's pull request merges: its title names the ticket.
    let keys = keys_of_pr("ACME-9: delivery windows column", "feature/acme-9-column");
    record_merge(&facts, A, &keys, "acme/api", 41, "m41", 100)
        .await
        .unwrap();
    assert!(held(&rules, &facts, &cmp, A, "ACME-12", Gate::Start)
        .await
        .is_empty());
    // Removing the rule releases a held run too.
    common::order_rules::remove(&store, A, &r.id).await.unwrap();
    assert!(store.read(A).await.unwrap().rules.is_empty());
}

#[tokio::test]
async fn a_deploy_rule_holds_the_merge_until_a_deploy_contains_the_other_merge() {
    let rules = vec![rule("ACME-12", RuleKind::DeployAfter, Some("ACME-9"))];
    let facts = MemoryFacts::default();
    record_merge(&facts, A, &["ACME-9".into()], "acme/api", 41, "m41", 100)
        .await
        .unwrap();
    // No deploy signal at all: unknown, with the reason, and held.
    let cmp = FixedCompare::default();
    let h = held(&rules, &facts, &cmp, A, "ACME-12", Gate::Merge).await;
    assert_eq!(h.len(), 1);
    assert!(
        h[0].contains("not known: deploy state unknown for acme/api"),
        "{}",
        h[0]
    );
    // A deploy of an older commit does not contain the merge.
    facts
        .put_deploy_mark(
            A,
            &DeployMark {
                repo: "acme/api".into(),
                env: "production".into(),
                sha: "d1".into(),
                at: 300,
                source: "deployment_status".into(),
                run_id: 0,
            },
        )
        .await
        .unwrap();
    let h = held(&rules, &facts, &cmp, A, "ACME-12", Gate::Merge).await;
    assert_eq!(h, vec!["Held until ACME-9 is in production".to_string()]);
    // The next deploy contains it: the merge may go.
    facts
        .put_deploy_mark(
            A,
            &DeployMark {
                repo: "acme/api".into(),
                env: "production".into(),
                sha: "d2".into(),
                at: 400,
                source: "deployment_status".into(),
                run_id: 0,
            },
        )
        .await
        .unwrap();
    let cmp = FixedCompare {
        contains: vec![("m41".into(), "d2".into())],
        ..Default::default()
    };
    assert!(held(&rules, &facts, &cmp, A, "ACME-12", Gate::Merge)
        .await
        .is_empty());
    // The start gate never asks about a deploy rule.
    assert!(held(&rules, &facts, &cmp, A, "ACME-12", Gate::Start)
        .await
        .is_empty());
}

#[tokio::test]
async fn a_loop_is_refused_and_says_which_tickets() {
    let store = MemoryRules::default();
    add(
        &store,
        A,
        rule("ACME-12", RuleKind::StartAfter, Some("ACME-9")),
        &[],
    )
    .await
    .unwrap();
    let e = add(
        &store,
        A,
        rule("ACME-9", RuleKind::StartAfter, Some("ACME-12")),
        &[],
    )
    .await
    .unwrap_err();
    let RuleError::Cycle(path) = &e else {
        panic!("{e:?}")
    };
    assert_eq!(path.len(), 2);
    assert!(e.message().contains("can never be met"));
}

#[tokio::test]
async fn the_plan_and_the_waiting_run_are_rules_but_keep_their_own_release() {
    // The plan's release is still the task rows' (`plan_dependents`), and it
    // names the waiting tasks through the one definition in `order_rules`.
    let plans = common::plan_dependents::MemoryPlans::default();
    plans.task(A, "p1", "t1", "done", "");
    plans.task(A, "p1", "t2", "waiting", "t1");
    plans.link(
        A,
        &common::plan_dependents::jira_link_sk("ACME-9"),
        "p1",
        "t1",
    );
    let run = common::plan_dependents::MergedRun {
        source: "jira".into(),
        ticket_id: "ACME-9".into(),
        repo: "acme/api".into(),
        issue_number: 0,
        plan_id: String::new(),
    };
    let release = common::plan_dependents::dependents_to_release(&plans, A, &run)
        .await
        .unwrap()
        .expect("t2 is released");
    assert_eq!(release.tasks, vec!["t2".to_string()]);

    // A run's wait written before rules existed still reads and still says
    // what it said.
    let old =
        r#"{"ticket":"ACME-9","repo":"acme/api","pr":41,"run_id":"r1","since":"s","noted":true}"#;
    let dep = common::change_wait::Dependency::from_json(old).unwrap();
    assert!(dep.rule_id.is_empty() && dep.line.is_empty());
    assert_eq!(
        common::change_wait::note(&dep),
        "Waiting for ACME-9 (acme/api#41) to merge; this run continues by itself after that."
    );
    let as_rule = common::order_rules::from_dependency("ACME-12", &dep, 1).unwrap();
    assert_eq!(as_rule.source, Source::ChangeWait);

    // Both are rules in the one list, and a person's rule that would close a
    // loop with the plan's wait is refused.
    let store = MemoryRules::default();
    let tasks = vec![
        ("t1".to_string(), "ACME-9".to_string(), String::new()),
        ("t2".to_string(), "ACME-12".to_string(), "t1".to_string()),
    ];
    let plan_rules = common::order_rules::plan_rules("p1", "Windows", &tasks, 1);
    let scope = |r: &Rule| r.id.starts_with("plan-p1-");
    common::order_rules::sync_source(&store, A, Source::Plan, &scope, plan_rules, &[])
        .await
        .unwrap();
    let e = add(
        &store,
        A,
        rule("ACME-9", RuleKind::StartAfter, Some("ACME-12")),
        &[],
    )
    .await
    .unwrap_err();
    assert!(matches!(e, RuleError::Cycle(_)));

    // The start gate leaves those two to their own holds: no second hold.
    let facts = MemoryFacts::default();
    let rules = store.read(A).await.unwrap().rules;
    let h = held(
        &rules,
        &facts,
        &FixedCompare::default(),
        A,
        "ACME-12",
        Gate::Start,
    )
    .await;
    assert!(h.is_empty(), "{h:?}");
}

#[tokio::test]
async fn one_team_never_sees_or_is_held_by_another_teams_rules() {
    let store = MemoryRules::default();
    add(
        &store,
        A,
        rule("ACME-12", RuleKind::StartAfter, Some("ACME-9")),
        &[],
    )
    .await
    .unwrap();
    assert!(store.read(B).await.unwrap().rules.is_empty());
    let facts = MemoryFacts::default();
    record_merge(&facts, B, &["ACME-9".into()], "acme/api", 41, "m41", 100)
        .await
        .unwrap();
    // Team B's merge of its own ACME-9 does not release team A's ticket.
    let rules = store.read(A).await.unwrap().rules;
    let h = held(
        &rules,
        &facts,
        &FixedCompare::default(),
        A,
        "ACME-12",
        Gate::Start,
    )
    .await;
    assert_eq!(h.len(), 1);
    // And the page is built from the team's own input only.
    let mut input = Input {
        team_id: A.into(),
        board: Board {
            id: "ACME".into(),
            name: "Acme".into(),
            kind: "scrum".into(),
        },
        ..Input::default()
    };
    input.raw = vec![RawItem {
        key: "ACME-12".into(),
        category: "new".into(),
        ..RawItem::default()
    }];
    input.rules = rules;
    let v = build(&input, &NoBrain, 10);
    assert_eq!(v["items"][0]["key"], "ACME-12");
    let other = Input {
        team_id: B.into(),
        ..Input::default()
    };
    assert_eq!(build(&other, &NoBrain, 10)["items"], serde_json::json!([]));
}

#[tokio::test]
async fn an_unknown_deploy_is_shown_as_unknown_with_its_reason() {
    let facts = MemoryFacts::default();
    record_merge(&facts, A, &["ACME-9".into()], "acme/web", 7, "m7", 100)
        .await
        .unwrap();
    let st = item_state(&facts, &FixedCompare::default(), A, "ACME-9", false).await;
    assert!(matches!(&st.in_production, Tri::Unknown(w) if w.contains("connect deployments")));
    let raw = vec![RawItem {
        key: "ACME-9".into(),
        category: "indeterminate".into(),
        ..RawItem::default()
    }];
    let prs = vec![PrIn {
        fact: common::course_model::PrFact {
            repo: "acme/web".into(),
            number: 7,
            url: String::new(),
            state: "merged".into(),
            review: "approved".into(),
            checks: "passing".into(),
            head_sha: "h".into(),
            merge_sha: Some("m7".into()),
            opened_at: 1,
            review_requested_at: 0,
            approved_at: 0,
            reviewed_at: 0,
            checks_red_since: 0,
            last_push_at: 0,
            merged_at: 100,
            files: vec![],
            reviewers: vec![],
        },
        tickets: vec!["ACME-9".into()],
        ready_at: 1,
    }];
    let mut input = Input {
        raw,
        prs,
        ..Input::default()
    };
    input.states.insert("ACME-9".into(), st);
    let v = build(&input, &NoBrain, 200);
    assert_eq!(
        v["items"][0]["stage"], "merged",
        "never deployed on a guess"
    );
    assert_eq!(v["items"][0]["deploy"]["production"]["state"], "unknown");
    assert!(v["unknowns"].to_string().contains("connect deployments"));
}

#[test]
fn the_gates_sit_where_work_starts_and_merges() {
    // The run is held right after its record is written, before any pass.
    let held = ORCHESTRATE
        .find("order_gate::hold(state, &msg, &run_id, &usage)")
        .expect("the start gate");
    let passes = ORCHESTRATE[held..]
        .find("run_passes(state, &mut msg")
        .expect("the passes");
    assert!(passes > 0);
    // It waits as every run waits on a change, and is released by the same sweep.
    assert!(CHANGE_WAIT.contains("order_settle(state, item)"));
    assert!(
        CHANGE_WAIT.contains("change_wait::begin") || CHANGE_WAIT.contains("pub async fn begin(")
    );
    // The merge is held before the queue entry and the merge call.
    let hold = AWAIT_MERGE
        .find("order_gate::merge_hold(")
        .expect("the merge gate");
    let queue = AWAIT_MERGE[hold..]
        .find("queue_on(github, msg)")
        .expect("the queue");
    assert!(queue > 0);
    // A merge is written down before waiting runs read their change again.
    let handler = WEBHOOK
        .split("async fn handle_pull_request(")
        .nth(1)
        .unwrap();
    assert!(
        handler.find("course_hooks::on_merge").unwrap()
            < handler
                .find("change_wait_check(action, payload, team_id)")
                .unwrap()
    );
}

#[test]
fn the_page_the_tools_and_chat_answer_from_the_same_functions() {
    // MCP tools call the routes, as the person.
    for (tool, uri) in [
        ("navigator_overview", "/api/navigator"),
        ("navigator_item", "/api/navigator/item"),
        ("navigator_add_rule", "/api/navigator/rules"),
    ] {
        assert!(MCP.contains(&format!("name: \"{tool}\"")), "{tool}");
        assert!(MCP.contains(uri), "{uri}");
    }
    for h in [
        "course::overview",
        "course::item",
        "course::add_rule",
        "course::accept",
        "course::dismiss",
        "course::remove_rule",
    ] {
        assert!(MCP.contains(h), "{h}");
    }
    // Chat calls the very functions the routes call.
    assert!(CHAT_WORK.contains("c::overview_value(&ctx.state, &ctx.claims, &p)"));
    assert!(CHAT_WORK.contains("c::item_value(&ctx.state, &ctx.claims, &q)"));
    assert!(COURSE.contains(
        "on_heap(|| overview_value(&state, &claims, &p))\n        .await\n        .map(Json)"
    ));
    assert!(COURSE.contains("item_value(&state, &claims, &q).await.map(Json)"));
    // A suggestion's action comes from what CoderHelm computes, never from the request.
    assert!(COURSE.contains("let (s, answer) = suggestion_by_id(state, claims, id).await?;"));
    // And it is checked again from the facts, for the person, before it runs.
    assert!(COURSE.contains("course_wire::accept_of(&answer, &s)"));
}

#[test]
fn a_wait_that_could_not_be_written_is_no_wait_and_the_run_starts() {
    // `begin` says whether the wait was written, and the gate answers with it.
    assert!(CHANGE_WAIT.contains("dep: Dependency,\n    usage: &TokenUsage,\n) -> bool {"));
    assert!(
        ORDER_GATE.contains("super::change_wait::begin(state, msg, run_id, dep, usage).await\n}")
    );
}

#[test]
fn a_pull_requests_run_is_looked_for_page_by_page() {
    // A filter applies after a page's limit: the run is read until it is found.
    let f = ORDER_GATE
        .split("async fn run_ticket_of_pr(")
        .nth(1)
        .unwrap();
    let f = f.split("pub async fn merge_hold(").next().unwrap();
    assert!(f.contains("set_exclusive_start_key("));
    assert!(f.contains("last_evaluated_key()"));
    assert!(
        !f.contains(".ok()?"),
        "a read that failed is logged, not swallowed"
    );
}
