//! xw. A team asked which pull requests were open in its repositories and
//! what each one needed. Nothing could say: the gateway dropped every event
//! of a pull request CoderHelm hadn't opened ("Only track our PRs"), the
//! reviewer's records covered only the pull requests it reviewed and
//! expired after 30 days, and the run page, the reviewer's auto-merge gate
//! and the reviewer page each read what a pull request needed in their own
//! way.
//!
//! Guarantees:
//! - every open pull request of the team's repositories has a record,
//!   written from its events (any author) and the sync, and appears in the
//!   list;
//! - each pull request has exactly one state from one function
//!   (`common::pr_needs::decide`), and a pull request whose facts aren't
//!   known yet is `unknown`, shown and counted, never dropped;
//! - the merge gates and the list read that same function, so they can't
//!   disagree;
//! - a record of another team never reaches a row.

use aws_sdk_dynamodb::types::AttributeValue;
use common::merge_standing;
use common::pr_needs::{self, Checks, Facts, Own, OwnStanding, State};
use common::pr_record::{self, Item, PrRecord};
use common::pr_view::{self, Joins, Query};

use crate::passes::await_merge::{
    decide_gate, gate_facts, Action, CheckSummary, Ci, GateView, ReviewRules,
};
use crate::passes::review_actions::Approvals;

const NOW: i64 = 1_800_000_000;
const HEAD: &str = "9f8e7d6c5b4a39281706f5e4d3c2b1a098765432";

fn item(team: &str, rec: &PrRecord) -> Item {
    let mut i = Item::new();
    i.insert("pk".into(), AttributeValue::S(team.into()));
    i.insert(
        "sk".into(),
        AttributeValue::S(pr_record::record_sk(&rec.repo, rec.number)),
    );
    i.insert(
        "doc".into(),
        AttributeValue::S(serde_json::to_string(rec).expect("record")),
    );
    i
}

fn opened(n: u64, author: &str) -> serde_json::Value {
    serde_json::json!({
        "action": "opened",
        "sender": {"login": author},
        "pull_request": {
            "number": n, "title": format!("Bookstore change {n}"),
            "html_url": format!("https://github.com/acme/web/pull/{n}"),
            "user": {"login": author}, "draft": false, "state": "open", "merged": false,
            "head": {"sha": HEAD, "ref": format!("change-{n}")}, "base": {"ref": "main"},
            "created_at": "2026-01-10T10:00:00Z", "updated_at": "2026-01-10T10:00:00Z",
            "requested_reviewers": [], "requested_teams": [], "labels": []
        }
    })
}

fn src(path: &str) -> String {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    std::fs::read_to_string(format!("{root}/{path}")).unwrap_or_else(|e| panic!("{path}: {e}"))
}

#[test]
fn every_open_pull_request_appears_whoever_opened_it() {
    let team = "TEAM#bookstore";
    let mut items = Vec::new();
    // A person's pull request, CoderHelm's, a draft, and one only a check
    // event has named so far.
    for (n, author) in [(1, "octocat"), (2, "coderhelm[bot]"), (3, "mara")] {
        let mut r = PrRecord::new("acme/web", n);
        assert!(r.apply_event("pull_request", &opened(n, author), NOW));
        if n == 3 {
            r.draft = true;
        }
        items.push(item(team, &r));
    }
    let mut only_checks = PrRecord::new("acme/web", 4);
    let run =
        serde_json::json!({"check_run": {"name": "unit", "head_sha": HEAD, "status": "queued"}});
    assert!(only_checks.apply_event("check_run", &run, NOW));
    items.push(item(team, &only_checks));
    let rows = pr_view::rows(team, &items, &Joins::default(), None, NOW);
    let page = pr_view::page(rows, &Query::default(), 200, None);
    assert_eq!(page.total, 4);
    let mut numbers: Vec<u64> = page.rows.iter().map(|r| r.number).collect();
    numbers.sort();
    assert_eq!(numbers, vec![1, 2, 3, 4]);

    // Every pull request event reaches the writer, before any handler's
    // early return, and the writer names the pull request of each.
    let hook = src("gateway/src/routes/github_webhook.rs");
    let dispatch = &hook[hook.find("async fn dispatch(").expect("dispatch")..];
    let dispatch = &dispatch[..dispatch
        .find("\nasync fn route_event(")
        .expect("route_event")];
    assert!(dispatch.contains("super::prs::on_webhook(state, team_id, event_type, payload)"));
    for ev in [
        "\"pull_request\"",
        "\"pull_request_review\"",
        "\"pull_request_review_comment\"",
        "\"issue_comment\"",
        "\"check_run\"",
        "\"check_suite\"",
        "\"status\"",
        "\"push\"",
    ] {
        assert!(dispatch.contains(ev), "{ev} isn't written");
    }
    assert!(!hook.contains("// Only track our PRs"));
    // The install and the sweep read the pull requests opened before.
    assert!(hook.contains("WorkerMessage::PrRecordsSync("));
    let main = src("worker/src/main.rs");
    assert!(main.contains("passes::pr_records::sweep(&state)"));
    assert!(main.contains("passes::pr_records::sync_message(&state, &msg)"));
    // No expiry while open.
    let mut r = PrRecord::new("acme/web", 1);
    assert_eq!(r.ttl(), None);
    r.status = "closed".into();
    assert!(r.ttl().is_some());
    // A closed pull request's history outlives a year, and the gateway
    // writes it when the pull request closes.
    const _: () = assert!(common::pr_history::HISTORY_KEEP_SECS >= 400 * 86_400);
    let prs = src("gateway/src/routes/prs.rs");
    assert!(prs.contains("record_history(state, team_id, &rec, t).await;"));
}

#[test]
fn one_state_per_pull_request_and_unknown_is_shown() {
    let mut seen = std::collections::BTreeSet::new();
    let base = Facts {
        known: true,
        head: HEAD.into(),
        author: "octocat".into(),
        conflict: Some(false),
        checks: Checks {
            known: true,
            total: 1,
            passed: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    // Every combination of the facts that hold the merge gets exactly one
    // state, and the same facts always the same one.
    for bits in 0u32..(1 << 9) {
        let mut f = base.clone();
        let on = |i: u32| bits & (1 << i) != 0;
        f.draft = on(0);
        f.conflict = if on(1) { Some(true) } else { f.conflict };
        if on(2) {
            f.checks.failed = vec!["lint".into()];
        }
        if on(3) {
            f.checks.running = vec!["unit".into()];
        }
        if on(4) {
            f.changes_requested_by = vec!["mara".into()];
        }
        f.approvals_required = if on(5) { 1 } else { 0 };
        f.known = !on(6);
        f.checks.known = !on(7);
        f.coderhelm_merges = on(8);
        let a = pr_needs::decide("acme/web", &f);
        let b = pr_needs::decide("acme/web", &f);
        assert_eq!(a, b);
        assert!(!a.next.text.is_empty());
        assert!(pr_needs::ALL.contains(&a.state));
        seen.insert(a.state);
    }
    assert!(seen.contains(&State::Unknown));

    // An unknown pull request is a row, counted under its state.
    let team = "TEAM#bookstore";
    let mut r = PrRecord::new("acme/web", 9);
    r.apply_event(
        "check_run",
        &serde_json::json!({"check_run": {"name": "unit", "head_sha": HEAD, "status": "queued"}}),
        NOW,
    );
    let rows = pr_view::rows(team, &[item(team, &r)], &Joins::default(), None, NOW);
    let page = pr_view::page(rows, &Query::default(), 50, None);
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].state, "unknown");
    assert_eq!(page.counts.state.get("unknown"), Some(&1));
    assert_eq!(page.rows[0].turn, "machines");
}

fn gate_view() -> GateView {
    GateView {
        draft: false,
        by_app: false,
        require_human: true,
        bot_verdict: Some("APPROVE".into()),
        bot_holding: vec![],
        approvals: Approvals::default(),
        want_labels: vec![],
        present_labels: vec![],
        labels_added_at: None,
        taken_off: vec![],
        preview_ran: vec![],
        ci: None,
        now: NOW,
        head: HEAD.into(),
        base: "main".into(),
        review_decision: None,
        earlier_approval_holds: false,
        rules: ReviewRules::default(),
        requested: vec![],
        base_merge_at_head: false,
        blocked: None,
    }
}

#[test]
fn the_merge_gates_and_the_list_read_one_decision() {
    // The reviewer's auto-merge gate merges exactly when the list says
    // ready, over every combination of what it weighs: the keys, the
    // checks, people asked to review, GitHub's review decision and the
    // branch's approval count.
    for bits in 0u32..(1 << 12) {
        let on = |i: u32| bits & (1 << i) != 0;
        let mut v = gate_view();
        v.draft = on(0);
        v.require_human = on(1);
        v.bot_verdict = match (on(2), on(3)) {
            (true, _) => Some("APPROVE".into()),
            (false, true) => Some("REQUEST_CHANGES".into()),
            _ => None,
        };
        if on(4) {
            v.approvals.approved_by = vec!["mara".into()];
            v.approvals.approved_at_head = vec!["mara".into()];
        }
        if on(5) {
            v.approvals.blocking_by = vec!["jun".into()];
        }
        let summary = match (on(6), on(7)) {
            (false, false) => CheckSummary::default(),
            (true, false) => CheckSummary {
                failing: vec!["lint".into()],
                ..Default::default()
            },
            _ => CheckSummary {
                pending: vec!["unit".into()],
                ..Default::default()
            },
        };
        if on(8) {
            v.requested = vec!["theo".into()];
        }
        v.review_decision = match (on(9), on(10)) {
            (false, false) => None,
            (true, false) => Some("REVIEW_REQUIRED".into()),
            (false, true) => Some("APPROVED".into()),
            (true, true) => Some("CHANGES_REQUESTED".into()),
        };
        if on(11) {
            v.rules.required_approvals = Some(1);
        }
        let ci = summary.ci();
        v.ci = Some(summary);
        let gate = decide_gate(&v);
        let list = pr_needs::decide("acme/web", &gate_facts(&v, Some(&ci)));
        assert_eq!(
            gate.action == Action::Merge,
            list.state.is_ready(),
            "bits {bits:012b}: the gate says {:?}, the list says {:?}",
            gate.action,
            list.state
        );
        if matches!(ci, Ci::Failing(_)) {
            assert_ne!(gate.action, Action::Merge);
        }
    }

    // Never stricter than GitHub: a review someone is asked for that no
    // rule requires, with the team's rule off, never holds the merge.
    let mut v = gate_view();
    v.require_human = false;
    v.requested = vec!["theo".into()];
    v.ci = Some(CheckSummary::default());
    assert_eq!(decide_gate(&v).action, Action::Merge);
    // GitHub's approval counts every approval that counts there.
    v.review_decision = Some("APPROVED".into());
    v.rules.required_approvals = Some(1);
    assert_eq!(decide_gate(&v).action, Action::Merge);

    // The run's watch stores the standing this function decides, and the
    // list reads the stored standing to the same state.
    let watch = src("worker/src/passes/pr_watch.rs");
    assert!(watch.contains("common::pr_needs::run_standing("));
    assert!(!watch.contains("merge_standing::decide("));
    let gate = src("worker/src/passes/await_merge.rs");
    assert!(gate.contains("common::pr_needs::decide(\"\", &gate_facts(v, Some(&Ci::Green)))"));
    for bits in 0u32..(1 << 6) {
        let on = |i: u32| bits & (1 << i) != 0;
        let facts = merge_standing::Facts {
            head: HEAD.into(),
            reviewer_on: on(0),
            own_verdict: on(1).then(|| ("APPROVE".to_string(), HEAD.to_string())),
            auto_merge: on(2),
            require_human_approval: on(3),
            conflict: on(4),
            checks_running: on(5),
            ..Default::default()
        };
        let standing = pr_needs::run_standing("acme/web", &facts);
        assert_eq!(standing, merge_standing::decide("acme/web", &facts));
        let stored = Facts {
            known: true,
            head: HEAD.into(),
            author: "coderhelm[bot]".into(),
            author_is_coderhelm: true,
            own: Some(Own {
                standing: Some(OwnStanding::Decided(standing.clone())),
                ..Default::default()
            }),
            ..Default::default()
        };
        let fresh = Facts {
            own: Some(Own {
                standing: Some(OwnStanding::Facts(facts)),
                ..Default::default()
            }),
            ..stored.clone()
        };
        let a = pr_needs::decide("acme/web", &stored);
        let b = pr_needs::decide("acme/web", &fresh);
        assert_eq!(a.state, b.state);
        assert_eq!(a.next.code, standing.code);
    }
}

#[test]
fn no_pull_request_of_another_team_reaches_a_row() {
    let mine = PrRecord {
        known: true,
        ..PrRecord::new("acme/web", 1)
    };
    let theirs = PrRecord {
        known: true,
        ..PrRecord::new("acme/web", 2)
    };
    let items = vec![item("TEAM#a", &mine), item("TEAM#b", &theirs)];
    let rows = pr_view::rows("TEAM#a", &items, &Joins::default(), None, NOW);
    assert_eq!(rows.iter().map(|r| r.number).collect::<Vec<_>>(), vec![1]);
    assert!(pr_view::records_of("TEAM#c", &items).is_empty());

    // The reads are keyed by the session's team, the runs it joins are
    // the team's, and the cache names the installation and the team.
    let prs = src("gateway/src/routes/prs.rs");
    assert!(prs.contains("read_all(&state, &claims.team_id)"));
    assert!(prs.contains("pr_view::rows(&claims.team_id, items, joins, viewer"));
    assert!(prs.contains("read_key(installation_id, &format!(\"prs#{team_id}\"))"));
    // The run join (shared with the overview) skips another team's run.
    assert!(src("common/src/pr_overview_read.rs").contains("if s(item, \"team_id\") != team_id {"));
    assert!(!prs.contains("q.team"));
    let perms = src("gateway/src/permissions.rs");
    assert!(perms.contains("\"prs::list_prs\"") && perms.contains("\"prs::get_pr\""));
}

#[test]
fn a_repository_with_only_peoples_pull_requests_gets_full_records_and_history() {
    let team = "TEAM#bookstore";
    // A person's pull request, end to end from its events: opened, a review
    // request, a person's review, a check, and the merge.
    let mut r = PrRecord::new("acme/web", 21);
    assert!(r.apply_event("pull_request", &opened(21, "octocat"), NOW));
    let mut asked = opened(21, "octocat");
    asked["action"] = serde_json::json!("review_requested");
    asked["requested_reviewer"] = serde_json::json!({"login": "mara"});
    assert!(r.apply_event("pull_request", &asked, NOW));
    let review = serde_json::json!({"action": "submitted", "pull_request": {"number": 21},
        "review": {"user": {"login": "mara"}, "state": "approved", "commit_id": HEAD,
            "submitted_at": "2026-01-10T12:00:00Z", "body": "Looks right."}});
    assert!(r.apply_event("pull_request_review", &review, NOW));
    let check = serde_json::json!({"check_run": {"name": "unit", "head_sha": HEAD,
        "status": "completed", "conclusion": "success", "completed_at": "2026-01-10T11:00:00Z"}});
    assert!(r.apply_event("check_run", &check, NOW));
    let rows = pr_view::rows(team, &[item(team, &r)], &Joins::default(), None, NOW);
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].author.coderhelm);
    assert_eq!(r.request_log.len(), 1);
    assert!(r.review_log[0].human);
    assert_eq!(r.check_log.last().map(|c| c.rollup.as_str()), Some("green"));
    let mut merged = opened(21, "octocat");
    merged["action"] = serde_json::json!("closed");
    merged["pull_request"]["state"] = serde_json::json!("closed");
    merged["pull_request"]["merged"] = serde_json::json!(true);
    merged["pull_request"]["merged_at"] = serde_json::json!("2026-01-11T10:00:00Z");
    assert!(r.apply_event("pull_request", &merged, NOW));
    let h = common::pr_history::History::from_record(&r);
    assert!(h.merged && h.author_type == "person" && h.coderhelm_role == "none");
    assert_eq!(h.first_review_secs(), Some(2 * 3600));
    assert_eq!(h.cycle_secs(), Some(24 * 3600));

    // A person's closed pull request from the backfill's search, with no
    // events at all, becomes history too: reviews and ready time included.
    let node = serde_json::json!({
        "number": 22, "title": "Bookstore shelf labels", "state": "MERGED", "isDraft": false,
        "createdAt": "2026-01-01T09:00:00Z", "updatedAt": "2026-01-03T09:00:00Z",
        "mergedAt": "2026-01-03T09:00:00Z", "closedAt": "2026-01-03T09:00:00Z",
        "mergedBy": {"login": "mara"}, "author": {"login": "theo"},
        "repository": {"nameWithOwner": "acme/web"}, "headRefOid": HEAD,
        "reviews": {"nodes": [{"state": "APPROVED", "submittedAt": "2026-01-02T09:00:00Z",
            "body": "", "author": {"login": "mara"}, "commit": {"oid": HEAD}}]},
        "timelineItems": {"nodes": [{"__typename": "ReviewRequestedEvent",
            "createdAt": "2026-01-01T10:00:00Z", "requestedReviewer": {"login": "mara"}}]}
    });
    let h = common::pr_history::history_of_node("acme/web", &node, NOW).expect("history");
    assert_eq!(h.author_type, "person");
    assert_eq!(h.first_review_secs(), Some(86_400));
    assert_eq!(h.request_log.len(), 1);

    // Nothing on the way filters to CoderHelm's own pull requests: the
    // writer, the sync and the backfill keep every author.
    for file in [
        "gateway/src/routes/prs.rs",
        "worker/src/passes/pr_records.rs",
        "common/src/pr_history.rs",
    ] {
        let s = src(file);
        let code = &s[..s.find("#[cfg(test)]").unwrap_or(s.len())];
        for filter in [
            "author_is_coderhelm() {\n            continue",
            "if !rec.author_is_coderhelm()",
            "contains(\"coderhelm\") {\n        return",
        ] {
            assert!(!code.contains(filter), "{file} filters by author");
        }
    }
    let sync = src("worker/src/passes/pr_records.rs");
    assert!(sync.contains("for owner in owners {\n        backfill_owner("));
}
