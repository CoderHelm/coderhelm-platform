//! ww. Security, Infrastructure showed an approved operating system update
//! on an Aurora cluster as "Applied by CoderHelm" and "Approved" while the
//! line under it said AWS had refused: CoderHelm's role in the account
//! lacked the permission to apply database maintenance. The chip named the
//! kind of fix, not what happened, so it read as done. The row's reference
//! was an opaque bulletin number, its summary showed AWS's raw action name
//! in code type, and the way out was a riddle about a parameter in "the
//! role's update stack (the account's Update link)". Nothing sent the
//! approved action again once the permission arrived, short of a person
//! approving it a second time.
//!
//! Guarantee: an approved action's stage comes from what AWS answered and
//! what a later read saw, never from the approval. A refusal for the
//! permission is "blocked on access": the approval stays, the line says so
//! in plain words, and the page's one action is the account's update stack
//! with ApplyMaintenance already on, for an AWS admin of that account. The
//! action is sent again by itself, with the same approval, once a
//! permission check made after the refusal says the role may (or a day
//! after the refusal, when no check says so); the same refusal again adds
//! nothing to the timeline. AWS accepting it is "sent"; it is "applied"
//! only once a later read of the account no longer lists the action.

use chrono::{DateTime, Duration, Utc};

use common::infra_vuln::actions::Meaning;
use common::infra_vuln::inventory::Kind;
use common::infra_vuln::matching::{self, ApplyPlan, Fix, FixKind, InfraFinding, Source};
use common::infra_vuln::records::{self, ApplyStage, ApplyState, Record, Seen, Status};

use crate::passes::infra_findings;

const ACCOUNT: &str = "111122223333";
const CLUSTER: &str = "acme-orders-db";
const APPROVED: &str = "2030-04-02T10:00:00Z";

fn at(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn arn() -> String {
    format!("arn:aws:rds:us-east-1:{ACCOUNT}:cluster:{CLUSTER}")
}

/// The cluster's pending operating system update, an action CoderHelm
/// applies after one approval, as the match makes it.
fn finding() -> InfraFinding {
    InfraFinding {
        id: "wwosupdate01".into(),
        account: ACCOUNT.into(),
        region: "us-east-1".into(),
        group: CLUSTER.into(),
        kind: Some(Kind::RdsCluster),
        name: CLUSTER.into(),
        resources: vec![CLUSTER.into()],
        count: 1,
        title: format!("Aurora cluster {CLUSTER}: operating system update pending"),
        sources: vec![Source {
            id: "os-upgrade:os-upgrade".into(),
            kind: "maintenance".into(),
            ..Default::default()
        }],
        fix: Fix {
            kind: Some(FixKind::Apply),
            summary: "CoderHelm applies the operating system update in AWS after your approval"
                .into(),
            reason: "New Operating System patch is available".into(),
            meaning: Some(Meaning::OsUpdate),
            apply: Some(ApplyPlan {
                action: "os-upgrade".into(),
                arns: vec![arn()],
                permission: matching::APPLY_PERMISSION.into(),
                default_opt_in: "next-maintenance".into(),
                effect: String::new(),
            }),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn approved() -> Record {
    let mut r = Record::new(finding(), APPROVED);
    r.apply = Some(ApplyState {
        opt_in: "immediate".into(),
        approved_by: "admin@example.com".into(),
        approved_at: APPROVED.into(),
        ..Default::default()
    });
    r
}

fn denied() -> Result<(), (String, String)> {
    Err((
        "AccessDenied".into(),
        format!(
            "User: arn:aws:sts::{ACCOUNT}:assumed-role/CoderHelmLogReader/infra-apply is not authorized to perform: rds:ApplyPendingMaintenanceAction"
        ),
    ))
}

/// Everything the page reads of a record, as one string.
fn page(r: &Record) -> String {
    r.view().to_string()
}

#[test]
fn a_refusal_for_the_permission_is_blocked_on_access_never_applied() {
    let mut r = approved();
    assert_eq!(r.apply_stage(), Some(ApplyStage::Waiting));
    let refused_at = at("2030-04-02T10:00:05Z");
    let event = infra_findings::settle(&mut r, Vec::new(), denied(), "immediate", refused_at);

    assert_eq!(r.apply_stage(), Some(ApplyStage::BlockedOnAccess));
    let a = r.apply.as_ref().unwrap();
    assert!(!a.sent(), "a refusal is never recorded as sent");
    assert_eq!(a.approved_by, "admin@example.com", "the approval stays");
    assert_eq!(a.missing_permission, matching::APPLY_PERMISSION);
    assert!(
        a.note.starts_with("Approved, waiting for access"),
        "{}",
        a.note
    );
    // Plain words: no parameter, stack or IAM action names in the line.
    for code in [
        "ApplyMaintenance",
        "rds:",
        "Update link",
        "update stack",
        "`",
    ] {
        assert!(!a.note.contains(code), "{code} in {}", a.note);
    }
    let v = r.view();
    assert_eq!(v["apply"]["stage"], "blocked_on_access");
    assert!(!page(&r).contains("\"stage\":\"applied\""));
    assert!(!page(&r).contains("\"stage\":\"sent\""));
    assert!(event.is_some_and(|e| e.starts_with("Not applied: ")));
    assert_eq!(r.status, Status::Open);

    // The same refusal on a retry says nothing new on the timeline.
    let again = infra_findings::settle(
        &mut r,
        Vec::new(),
        denied(),
        "immediate",
        refused_at + Duration::hours(25),
    );
    assert!(again.is_none(), "{again:?}");
}

#[test]
fn it_is_sent_again_by_itself_once_the_role_may() {
    let mut r = approved();
    let refused_at = at("2030-04-02T10:00:05Z");
    infra_findings::settle(&mut r, Vec::new(), denied(), "immediate", refused_at);
    let a = r.apply.clone().unwrap();

    // Right after the refusal, with the role still lacking it: not sent.
    let soon = refused_at + Duration::minutes(5);
    assert!(!records::retry_blocked(
        &a,
        Some(false),
        "2030-04-02T10:04:00Z",
        soon
    ));
    // A check from before the refusal says nothing about now.
    assert!(!records::retry_blocked(
        &a,
        Some(true),
        "2030-04-02T09:00:00Z",
        soon
    ));
    // An AWS admin created the access stack; the next check says the role
    // may: sent again now, with the approval it has.
    assert!(records::retry_blocked(
        &a,
        Some(true),
        "2030-04-02T10:03:00Z",
        soon
    ));
    // With no check saying so, a day after the refusal it asks AWS again.
    assert!(records::retry_blocked(
        &a,
        None,
        "",
        refused_at + Duration::hours(records::BLOCKED_RETRY_HOURS)
    ));

    // The retry goes through the same due check as the first send: no new
    // approval is needed.
    assert_eq!(
        infra_findings::not_due(&r, std::slice::from_ref(&r), "2030-04-02"),
        None
    );

    // AWS accepts it: sent, not applied.
    let event = infra_findings::settle(
        &mut r,
        vec![arn()],
        Ok(()),
        "immediate",
        at("2030-04-02T10:06:00Z"),
    );
    assert_eq!(r.apply_stage(), Some(ApplyStage::Sent));
    let a = r.apply.as_ref().unwrap();
    assert!(a.sent() && a.missing_permission.is_empty() && a.refused_at.is_empty());
    assert!(
        !a.note.contains('`') && !a.note.contains("os-upgrade"),
        "{}",
        a.note
    );
    assert!(a.note.contains("the operating system update"), "{}", a.note);
    let event = event.unwrap();
    assert!(event.starts_with("Sent to AWS"), "{event}");
    assert!(!event.contains("Applied"), "{event}");
    assert_eq!(r.view()["apply"]["stage"], "sent");
}

#[test]
fn applied_only_after_a_read_no_longer_lists_it() {
    let mut r = approved();
    infra_findings::settle(
        &mut r,
        vec![arn()],
        Ok(()),
        "next-maintenance",
        at("2030-04-02T10:06:00Z"),
    );
    // A read that still lists the action keeps it open and sent.
    let still = records::reconcile_with(
        std::slice::from_ref(&r),
        vec![finding()],
        Seen::All,
        at("2030-04-03T10:00:00Z"),
    );
    let kept = still.first().unwrap_or(&r);
    assert_eq!(kept.status, Status::Open);
    assert_eq!(kept.apply_stage(), Some(ApplyStage::Sent));

    // The next read no longer lists it: applied, confirmed.
    let closed = records::reconcile_with(
        std::slice::from_ref(&r),
        Vec::new(),
        Seen::All,
        at("2030-04-09T10:00:00Z"),
    );
    let done = closed.first().expect("closed by the read");
    assert_eq!(done.status, Status::Fixed);
    assert_eq!(done.apply_stage(), Some(ApplyStage::Applied));
    assert!(done
        .event
        .as_deref()
        .is_some_and(|e| e.contains("no longer lists it")));
    assert_eq!(done.view()["apply"]["stage"], "applied");

    // A blocked one that a read closes (AWS applied it in its own window)
    // is never shown as applied by CoderHelm.
    let mut b = approved();
    infra_findings::settle(&mut b, Vec::new(), denied(), "immediate", at(APPROVED));
    let closed = records::reconcile_with(
        std::slice::from_ref(&b),
        Vec::new(),
        Seen::All,
        at("2030-04-09T10:00:00Z"),
    );
    let done = closed.first().unwrap();
    assert_eq!(done.status, Status::Fixed);
    assert_ne!(done.apply_stage(), Some(ApplyStage::Applied));
    assert!(!done
        .event
        .as_deref()
        .unwrap_or("")
        .contains("CoderHelm applied"));
}

/// The row speaks plain words: no raw action name in its summary or why.
#[test]
fn the_summary_and_why_name_no_raw_action() {
    let src = include_str!("../../../../common/src/infra_vuln/matching.rs");
    assert!(!src.contains("after your approval (`{}`)"));
    assert!(!src.contains("in AWS (`{}`)"));
    assert!(!src.contains("(apply-pending-maintenance-action, in the next"));
}

/// The pieces that make the retry happen are wired: the worker sends due
/// actions through the gate, a permission check that newly grants the
/// permission queues the retry, and the page gets the one access link.
#[test]
fn the_retry_and_the_access_link_are_wired() {
    let worker = include_str!("../infra_findings.rs");
    assert!(worker.contains("pub const RETRY_KIND: &str = \"infrastructure_apply_retry\";"));
    assert!(worker.contains("records::retry_blocked(a, may, checked_at, Utc::now())"));
    assert!(worker.contains("let event = settle(r, accepted, outcome, &opt_in, Utc::now());"));
    let gw = include_str!("../../../../gateway/src/routes/integrations.rs");
    assert!(gw.contains("if maintenance_granted(a.permissions.as_ref(), &perms) {"));
    assert!(gw.contains("kind: \"infrastructure_apply_retry\".into(),"));
    let infra = include_str!("../../../../gateway/src/routes/infra_security.rs");
    assert!(infra.contains("v[\"apply_access_url\"] = json!(url);"));
    assert!(infra.contains("&a.chosen().with_maintenance(true),"));
    let reader = include_str!("../../../../common/src/log_reader.rs");
    assert!(reader.contains("u.push_str(\"&param_ApplyMaintenance=on\");"));
}
