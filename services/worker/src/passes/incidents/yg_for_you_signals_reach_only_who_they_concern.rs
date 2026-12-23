//! yg. For you grew twelve signals: main is red, failed checks, a flaky
//! check, a merge of main, a merge waiting on a person, a dismissed
//! approval, a re-review, a failed deploy, a security alert past its
//! deadline, a sprint at risk, a run waiting, and an admin's held update and
//! blocked merges. Each says what it concerns about a person's own work or
//! their repository, so each had to reach only the people it concerns, and
//! never show twice. The ways it could have gone wrong:
//!
//! - an item built for everyone and hidden on the page would put another
//!   person's pull requests and failures in the response;
//! - the act route (`POST /api/foryou/act`) taking an item, a repository or a
//!   pull request from the request would let anyone start a fix, a revert or
//!   a merge on any repository the team has;
//! - a revert that merged itself, or a merge that skipped the gate;
//! - one fix started twice by two people, or "someone's on it" never shown;
//! - an item shown to a person who is not the one it concerns because it
//!   rode on another row (a flaky note, a red-main line).
//!
//! Guarantees:
//! - `foryou_signals::compute` builds an item only when the viewer is one of
//!   the people it concerns, and the page and the act route both read it
//!   that way;
//! - the act route's body is a key and an op; it reads the item again from
//!   the person's own signals, takes the repository, the pull request and the
//!   commit from the item and the team's records, and does only what that
//!   item offers;
//! - a revert opens a pull request and never merges it; a merge re-arms
//!   CoderHelm's auto-merge, whose gate reads every condition again;
//! - a person's ask is claimed once, so a second ask is refused while the
//!   first is live, and every row then says someone is on it;
//! - a pull request a signal carries is dropped from every other section.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use common::foryou_signals::{self as sig, ActClaim, Ctx, RepoFacts};
use common::pr_ci::MainCi;
use common::pr_overview::Sla;
use common::pr_record::PrRecord;
use serde_json::json;

const NOW: i64 = 1_800_000_000;

fn services() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("services dir")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(services().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// The source without its test module.
fn code(rel: &str) -> String {
    let src = read(rel);
    match src.find("#[cfg(test)]") {
        Some(i) => src[..i].to_string(),
        None => src,
    }
}

fn red_api() -> MainCi {
    let mut m = MainCi::new("acme/api");
    let ev = json!({"action": "completed", "repository": {"default_branch": "main"},
        "check_run": {"name": "test (api)", "head_sha": "b2b2b2b2", "status": "completed", "conclusion": "failure",
                      "completed_at": "2026-01-05T11:00:00Z", "check_suite": {"head_branch": "main", "id": 1}}});
    assert!(m.apply_event("check_run", &ev, NOW - 3600));
    m
}

fn merged_412() -> PrRecord {
    let mut r = PrRecord::new("acme/api", 412);
    r.known = true;
    r.status = "merged".into();
    r.author = "theo".into();
    r.merged_by = "mara".into();
    r.base_ref = "main".into();
    r.closed_at = m_from() - 30;
    r.head_sha = "b2b2b2b2".into();
    r.files = vec!["api/orders/model.py".into()];
    r
}

fn m_from() -> i64 {
    red_api().red_now().expect("red").from
}

fn signals_for(login: &str, claims: &[ActClaim]) -> sig::Signals {
    let mains = [red_api()];
    let recs = [merged_412()];
    let repos = [RepoFacts {
        repo: "acme/api".into(),
        owners: vec!["dana-ortiz".into()],
        codeowners: Some("* @dana-ortiz\napi/orders/ @jun\n".into()),
    }];
    let none = BTreeMap::new();
    sig::compute(&Ctx {
        login,
        is_admin: false,
        now: NOW,
        rows: &[],
        records: &recs,
        mains: &mains,
        repos: &repos,
        deploys: &[],
        worse: &[],
        alerts: &[],
        sla: Sla::default(),
        risk: &[],
        blocked: &[],
        held_update: None,
        claims,
        changed: &none,
    })
}

#[test]
fn a_red_main_reaches_the_people_it_concerns_and_nobody_else() {
    for who in ["mara", "theo", "dana-ortiz", "jun"] {
        assert!(
            sig::find(&signals_for(who, &[]), "main_red:acme/api").is_some(),
            "{who} is shown the red main"
        );
    }
    for who in ["lena", "kai", ""] {
        let s = signals_for(who, &[]);
        assert!(s.fix.is_empty(), "{who} is not shown the red main");
        assert!(!serde_json::to_string(&s.fix).unwrap().contains("acme/api"));
    }
}

#[test]
fn someone_on_it_is_shown_to_everyone_the_item_concerns() {
    let claim = ActClaim {
        key: "main_red:acme/api".into(),
        op: "revert".into(),
        by: "@mara".into(),
        at: NOW - 30,
        href: "https://github.com/acme/api/pull/415".into(),
        what: sig::claim_words("revert").into(),
    };
    let s = signals_for("jun", std::slice::from_ref(&claim));
    let item = &s.fix[0];
    assert_eq!(item["on_it"]["who"], "CoderHelm");
    assert_eq!(
        item["action"]["href"],
        "https://github.com/acme/api/pull/415"
    );
    assert!(!sig::offers(item, "revert") && !sig::offers(item, "fix"));
}

#[test]
fn the_act_route_takes_a_key_and_an_op_and_reads_the_item_again() {
    let src = code("gateway/src/routes/foryou_signals.rs");
    let body = src
        .split("pub struct ActBody {")
        .nth(1)
        .and_then(|s| s.split('}').next())
        .expect("ActBody");
    let fields: Vec<&str> = body
        .lines()
        .filter_map(|l| l.trim().strip_prefix("pub "))
        .collect();
    // The item comes from the key only. "Run on" (`where`) names a place,
    // never the item, and is checked by the same rules as every other
    // source (`local_runs::route_of_where`).
    assert_eq!(
        fields,
        ["key: String,", "op: String,", "run_where: Option<String>,"],
        "{body}"
    );
    let flat: String = src.chars().filter(|c| !c.is_whitespace()).collect();
    for needle in [
        "super::local_runs::route_of_where(&state,&claims,body.run_where.as_deref(),kind)",
        "sig::find(&signals,&body.key)",
        "sig::offers(item,&body.op)",
        "plan_of(item,&body.op,&g.mains,&recs,&g.deploys)",
        "super::prs::read_all(&state,&claims.team_id)",
    ] {
        assert!(
            flat.contains(needle),
            "the act route must read it again: {needle}"
        );
    }
    // The route is registered once, as a POST, with no path parameter.
    let main = read("gateway/src/main.rs");
    assert!(main.contains(r#".route("/foryou/act", post(routes::foryou_signals::act))"#));
}

#[test]
fn a_revert_is_never_merged_and_a_merge_goes_through_the_gate() {
    let revert = code("worker/src/passes/foryou_revert.rs");
    assert!(
        !revert.contains("merge_pull_request"),
        "a revert is never merged"
    );
    let dr = code("worker/src/passes/deploy_revert.rs");
    assert!(
        !dr.contains("merge_pull_request"),
        "a revert is never merged"
    );
    let act = code("gateway/src/routes/foryou_signals.rs");
    assert!(
        act.contains("merge_control::apply"),
        "merge re-arms the gate"
    );
    assert!(act.contains("Control::Rearm"));
    assert!(
        !act.contains("/merge\""),
        "no direct call to GitHub's merge"
    );
}

#[test]
fn a_second_ask_is_refused_while_the_first_is_live() {
    let act = code("gateway/src/routes/foryou_signals.rs");
    // The claim is a conditional write, made before anything starts, and
    // released when nothing could be started.
    let signals = code("common/src/foryou_signals.rs");
    assert!(signals.contains("attribute_not_exists(sk) OR #a < :old"));
    assert!(act.contains("sig::take_claim("));
    let flat: String = act.chars().filter(|c| !c.is_whitespace()).collect();
    assert!(flat.contains("release_claim(&state,team,key,op).await"));
}

#[test]
fn a_pull_request_a_signal_carries_is_dropped_from_the_other_sections() {
    let page = code("gateway/src/routes/foryou.rs");
    let flat: String = page.chars().filter(|c| !c.is_whitespace()).collect();
    for list in ["reviews_list", "returned", "suggested_rows", "waiting"] {
        assert!(
            flat.contains(&format!("drop_claimed(&mut{list})")),
            "{list} drops what a signal carries"
        );
    }
}
