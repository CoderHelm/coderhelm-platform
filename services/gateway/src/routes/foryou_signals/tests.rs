//! The act route's own decisions (invented data: acme/api, @mara).

use super::*;
use common::foryou_signals as sig;

const NOW: i64 = 1_800_000_000;

fn red() -> MainCi {
    let mut m = MainCi::new("acme/api");
    let ev = json!({"action": "completed", "repository": {"default_branch": "main"},
        "check_run": {"name": "test (api)", "head_sha": "b2b2b2b2", "status": "completed", "conclusion": "failure",
                      "completed_at": common::pr_view::rfc3339(NOW - 3600), "check_suite": {"head_branch": "main", "id": 1}}});
    m.apply_event("check_run", &ev, NOW - 3600);
    m
}

fn merged() -> PrRecord {
    let mut r = PrRecord::new("acme/api", 412);
    r.known = true;
    r.status = "merged".into();
    r.author = "theo".into();
    r.merged_by = "mara".into();
    r.base_ref = "main".into();
    r.closed_at = NOW - 3600 - 30;
    r.head_sha = "b2b2b2b2".into();
    r
}

fn item_for(login: &str, mains: &[MainCi], recs: &[PrRecord]) -> Option<Value> {
    let none = BTreeMap::new();
    let s = sig::compute(&sig::Ctx {
        login,
        is_admin: false,
        now: NOW,
        rows: &[],
        records: recs,
        mains,
        repos: &[],
        deploys: &[],
        worse: &[],
        alerts: &[],
        sla: common::pr_overview::Sla::default(),
        risk: &[],
        blocked: &[],
        held_update: None,
        claims: &[],
        changed: &none,
    });
    sig::find(&s, "main_red:acme/api").cloned()
}

#[test]
fn the_ops_are_read_from_the_item_and_the_teams_own_records() {
    let mains = [red()];
    let recs = [merged()];
    let item = item_for("mara", &mains, &recs).unwrap();
    assert_eq!(
        plan_of(&item, "fix", &mains, &recs, &[]),
        Some(Plan::FixMain {
            repo: "acme/api".into()
        })
    );
    // The pull request and the commit come from the records, not the request.
    assert_eq!(
        plan_of(&item, "revert", &mains, &recs, &[]),
        Some(Plan::Revert {
            repo: "acme/api".into(),
            number: 412,
            sha: "b2b2b2b2".into(),
            cause: "main_red"
        })
    );
    // A merge is not something a red main offers.
    assert_eq!(plan_of(&item, "merge", &mains, &recs, &[]), None);
}

#[test]
fn a_person_the_red_does_not_concern_has_no_item_to_act_on() {
    let mains = [red()];
    let recs = [merged()];
    assert!(item_for("lena", &mains, &recs).is_none());
}

#[test]
fn a_failed_deploy_is_reverted_at_the_commit_the_deploy_ran() {
    let item = json!({"kind": "deploy_failed", "key": "deploy:acme/api:9001", "where": "acme/api", "pr": {"repo": "acme/api", "number": 412}});
    let mut pr = merged();
    pr.merge_sha = "c3c3c3c3".into();
    let deploys = [Deploy {
        repo: "acme/api".into(),
        env: "production".into(),
        env_class: "production".into(),
        outcome: "failed".into(),
        head_sha: "c3c3c3c3".into(),
        run_id: 9001,
        at: NOW - 600,
    }];
    assert_eq!(
        plan_of(&item, "revert", &[], std::slice::from_ref(&pr), &deploys),
        Some(Plan::Revert {
            repo: "acme/api".into(),
            number: 412,
            sha: "c3c3c3c3".into(),
            cause: "deploy_failed"
        })
    );
    // A run id the team never recorded is no revert.
    let other = json!({"kind": "deploy_failed", "key": "deploy:acme/api:1", "where": "acme/api", "pr": {"repo": "acme/api", "number": 412}});
    assert_eq!(
        plan_of(&other, "revert", &[], std::slice::from_ref(&pr), &deploys),
        None
    );
    // A deploy that ran some other commit than the pull request made is no revert of it.
    pr.merge_sha = "9999999".into();
    pr.head_sha = "8888888".into();
    assert_eq!(plan_of(&item, "revert", &[], &[pr], &deploys), None);
}

#[test]
fn a_change_that_made_something_worse_offers_a_fix_and_a_revert_only() {
    let item = json!({"kind": "change_worse", "key": "worse:acme/api#412"});
    for op in ["fix", "revert"] {
        assert_eq!(
            plan_of(&item, op, &[], &[], &[]),
            Some(Plan::Worse {
                repo: "acme/api".into(),
                number: 412
            })
        );
    }
    assert_eq!(plan_of(&item, "merge", &[], &[], &[]), None);
    let odd = json!({"kind": "change_worse", "key": "worse:nothing"});
    assert_eq!(plan_of(&odd, "fix", &[], &[], &[]), None);
}

#[test]
fn a_claim_keeps_a_second_ask_from_starting_a_second_fix_and_expires() {
    let item: Item = [
        ("item_key", s("main_red:acme/api")),
        ("op", s("fix")),
        ("by", s("@mara")),
        ("what", s("a fix run is working on it")),
        ("href", s("/runs")),
        ("at", AttributeValue::N((NOW - 60).to_string())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    let live = sig::claim_from_item(&item, NOW).unwrap();
    assert_eq!(
        (live.key.as_str(), live.op.as_str()),
        ("main_red:acme/api", "fix")
    );
    assert!(sig::claim_from_item(&item, NOW + sig::CLAIM_SECS + 61).is_none());
}

#[test]
fn the_revert_evidence_names_the_checks_failing_on_the_branch() {
    assert_eq!(
        red_evidence(&red()),
        ["`test (api)` is failing on the default branch"]
    );
}
