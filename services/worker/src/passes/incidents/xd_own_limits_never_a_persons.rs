//! xd. A fix run for the acme bookstore's flaky checkout test opened its
//! pull request, and CoderHelm's own review asked for twenty repeat runs.
//! The fix round couldn't run them: CoderHelm's sandbox couldn't reach the
//! bookstore's staging site or the pull request's preview. It wrote
//! "NEEDS A PERSON ... outside_reach :: add the hosts to CoderHelm's
//! sandbox network allowlist, or run the command yourself", and called a
//! repeat input on CI "a CI change outside this ticket". CoderHelm does not
//! merge over its own review, so the pull request sat.
//!
//! Guarantee: a hand-off is a typed `PersonOnly` from a closed set, made
//! only through `person_only`. A limit CoderHelm owns is an `OwnProblem`:
//! an internal alert and one run-page line, never a person's step. Its own
//! reviewer blocks only on what a route it has can satisfy, a quiet pull
//! request is diagnosed and retried after a day, and hand-offs are counted
//! by reason.

use common::person_gate::{self, Ask, Context, Kind, Outcome};
use common::person_only::{self, OwnSubject, PersonOnly};

use crate::passes::own_review_ledger::{Blocker, Ledger, NEEDS_A_PERSON};

const FINDING: &str =
    "Fix is unproven: no repeat run shows the checkout spec passes (`tests/checkout.spec.ts:12`)";

/// What the fix round and its passes wrote, invented for the bookstore.
const OWN_WORDS: &[&str] = &[
    "Add staging.acme-books.example and *.preview-shop.acme-books.example to CoderHelm's sandbox network allowlist, or run `npx playwright test tests/checkout.spec.ts --repeat-each=20 --retries=0` yourself",
    "The e2e workflow runs each test once and has no repeat input; adding one would be a CI change outside this ticket",
    "The step reached its time limit before the repeat run finished",
    "`playwright` isn't installed in CoderHelm's sandbox",
];

#[test]
fn the_fix_rounds_hand_off_is_coderhelms_own_block() {
    let mut l = Ledger::default();
    l.observe(&[FINDING.to_string()], "");
    l.start_round(&[FINDING.to_string()]);
    l.end_round(
        Vec::new(),
        &format!(
            "Every attempt failed before the page loaded.\n{NEEDS_A_PERSON} {FINDING} :: outside_reach :: {}",
            OWN_WORDS[0]
        ),
    );
    l.observe(&[FINDING.to_string()], "");
    // Said as CoderHelm's own problem (an internal alert and one run-page
    // line) when the round ends.
    let account = format!(
        "{NEEDS_A_PERSON} {FINDING} :: outside_reach :: {}",
        OWN_WORDS[0]
    );
    let own = crate::passes::own_review_ledger::own_problems_in(&account);
    assert_eq!(own.len(), 1);
    assert_eq!(own[0].subject, OwnSubject::Egress);
    let t = &l.findings[0];
    assert_eq!(t.person_claims, 0, "no person claim was counted");
    assert!(t.person_reason.is_empty());
    assert_eq!(t.last_blocked, vec![Blocker::Tooling]);
}

#[test]
fn no_coderhelm_owned_limit_ever_reaches_a_person() {
    for w in OWN_WORDS {
        assert!(person_only::own_subject(w).is_some(), "{w}");
        assert!(person_only::parse("outside_reach", w).is_err(), "{w}");
        for kind in [
            Kind::Assumption,
            Kind::OpenItem,
            Kind::Step,
            Kind::Question,
            Kind::Attempt,
        ] {
            let mut a = Ask::new(kind, w);
            a.why_not = "outside_reach: it is outside every system CoderHelm reaches".into();
            let o = person_gate::decide(&a, &Context::default());
            assert!(!matches!(o, Outcome::Human(_)), "{kind:?}: {w}");
        }
        assert_eq!(common::handback::human_only_in(w), None, "{w}");
        assert!(
            common::handback::HandBack::new(common::handback::HumanOnly::MissingAccess, w)
                .is_none(),
            "{w}"
        );
    }
    // Written as a hand-off, it becomes CoderHelm's own problem with its
    // run-page line, and it is counted by subject, not as a person's.
    let g = person_gate::gate(
        vec![Ask::new(
            Kind::Step,
            "Only a person can add staging.acme-books.example to CoderHelm's sandbox network allowlist (outside every system CoderHelm reaches)",
        )],
        &Context::default(),
    );
    assert!(g.human().is_empty());
    let counts = crate::passes::own_problems::handoff_counts(&g);
    assert!(counts.iter().all(|(k, _)| !k.starts_with("person_")));
    if let Some(p) = g.problems().first() {
        assert_eq!(p.subject, OwnSubject::Egress);
        assert!(p.line().contains("maintainers were alerted"));
    }
}

#[test]
fn what_only_a_person_has_still_reaches_them_named() {
    let p = person_only::parse(
        "credential",
        "Add the ACME_BOOKS_PAYMENTS_KEY secret in the repository's Actions secrets",
    )
    .unwrap();
    assert!(matches!(p, PersonOnly::Credential { .. }));
    assert!(p.line().contains("ACME_BOOKS_PAYMENTS_KEY"));
    let g = person_gate::gate(
        vec![Ask::new(
            Kind::OpenItem,
            "Add the ACME_BOOKS_PAYMENTS_KEY secret: a credential only a person can provide",
        )],
        &Context::default(),
    );
    let h = g.human();
    assert_eq!(h.len(), 1);
    assert_eq!(h[0].person().code(), "credential");
    let counts = crate::passes::own_problems::handoff_counts(&g);
    assert_eq!(counts, vec![("person_credential".to_string(), 1)]);
}

#[test]
fn its_own_review_blocks_only_on_what_a_route_can_satisfy() {
    use crate::passes::review_agent::Finding;
    use crate::passes::review_feasible::{apply, check, Available};
    let proof = Finding {
        file: "tests/checkout.spec.ts".into(),
        line: 12,
        severity: "blocking".into(),
        category: "testing".into(),
        title: "Fix is unproven".into(),
        body: "Prove it with 20 repeat runs (`--repeat-each=20 --retries=0`).".into(),
        evidence: Some("verified-defect".into()),
        ..Default::default()
    };
    // CI is a route even when the sandbox can't reach the sites: a block.
    assert_eq!(
        check(
            &proof,
            &Available {
                sandbox: false,
                ci: true
            }
        ),
        None
    );
    // No route at all: CoderHelm's own gap, never a block.
    let mut v = vec![proof];
    let (_, gaps) = apply(
        &mut v,
        &Available {
            sandbox: false,
            ci: false,
        },
    );
    assert_eq!(gaps.len(), 1);
    assert!(!v[0].holds_merge());
    // The reviewer calls the check on CoderHelm's own pull request.
    let src = include_str!("../review_pr.rs");
    assert!(src.contains("super::review_feasible::apply(&mut findings, &avail)"));
}

#[test]
fn a_pull_request_quiet_for_a_day_is_diagnosed_and_retried() {
    use crate::passes::own_problems::{stall, Route};
    let s = stall(
        true,
        "2030-03-01T09:00:00Z",
        "",
        "CoderHelm's review asks for changes",
        None,
        "2030-03-02T10:00:00Z",
    )
    .unwrap();
    assert_eq!(s.route, Route::Ready);
    assert!(s.diagnosis.contains("No progress on this pull request"));
    // The 15-minute sweep runs the detector on every pull request it looks at.
    let src = include_str!("../pr_watch.rs");
    assert!(src.contains("super::own_problems::check(state, &c).await;"));
}
