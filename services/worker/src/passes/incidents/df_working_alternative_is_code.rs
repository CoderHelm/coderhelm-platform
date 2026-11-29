//! df. A ticket said a title card on the storefront showed a broken cover:
//! the page used an older cover address that returned an error, while the
//! address the reporter expected was stored in our database. The trace
//! found it all: the title's own record in the publisher feed holds the
//! broken address, a second feed record of the same kind (its series)
//! holds a working one, and our catalog sync gives the title's own cover
//! priority, so the broken one is stored on the title and rendered. Many
//! other titles carried addresses of the same kind. The run decided the
//! fix is outside the code (edit the one feed record), and a later run of
//! the unchanged ticket stopped on that earlier verdict: "No new pull
//! request: the ticket is unchanged since CoderHelm learned the fix is
//! outside the code". A careful engineer makes the sync fall back to the
//! working cover, for every record.
//!
//! Guarantee: a broken source value that our code chooses over a working
//! one in its reach is a code fix. When a decision says `outside_code` and
//! its own trace shows a layer holding a working value of the same kind as
//! a wrong layer, and a layer that is code in one of our repositories, the
//! decision goes back to the planner to fix that code
//! (`fix_location::working_alternative`, read by `fix_location::gaps`),
//! and the planner's guidance says so. An earlier "outside the code"
//! conclusion is judged again under the same rule before it can stop a
//! plan (`TicketHistory::guard`).

use crate::passes::fix_location::{
    self, FixDecision, FixEvidence, FixLocation, Layer, OutsideChange, Producer, Route,
};
use crate::passes::ticket_history::{Guard, PriorRun, TicketHistory};
use crate::passes::triage::TicketIntent;

fn layer(layer: &str, where_: &str, shows: &str, state: &str) -> Layer {
    Layer {
        layer: layer.into(),
        where_: where_.into(),
        shows: shows.into(),
        state: state.into(),
    }
}

/// The decision the run reached, as its trace recorded it.
fn outside_decision() -> FixDecision {
    FixDecision {
        fix_location: FixLocation::OutsideCode,
        cause: "The title record's own cover address returns an error, and the catalog sync \
                gives the title's cover priority over its series'."
            .into(),
        intent: TicketIntent::Bug,
        evidence: FixEvidence {
            looked_up: vec!["[prod database] the title and its series".into()],
            data_shows: "The title holds the broken address; the series holds a working one."
                .into(),
            basis: "data".into(),
            producer: Producer {
                kind: "source".into(),
                where_: "publisher feed, title record T-100: cover address returns 404".into(),
            },
            scope: "One title confirmed; many active titles carry addresses of that kind.".into(),
            layers: vec![
                layer(
                    "source (title record)",
                    "publisher feed, raw copy in the warehouse",
                    "cover = legacy-covers/t100.jpg (returns 404)",
                    "wrong",
                ),
                layer(
                    "source (series record)",
                    "publisher feed, raw copy in the warehouse",
                    "cover = covers/s20.jpg (200)",
                    "ok",
                ),
                layer(
                    "pipeline",
                    "acme/catalog-sync:jobs/covers.py:40",
                    "copies the title's own cover when set, per its rule",
                    "ok",
                ),
                layer(
                    "app database",
                    "titles table",
                    "series covers/s20.jpg; title legacy-covers/t100.jpg",
                    "wrong",
                ),
                layer(
                    "page",
                    "acme/storefront via the catalog API",
                    "renders legacy-covers/t100.jpg",
                    "wrong",
                ),
            ],
            ..Default::default()
        },
        outside_change: Some(OutsideChange {
            system: "the publisher feed".into(),
            change: "Replace the title record's cover with a working one".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn a_broken_source_value_with_a_working_one_in_reach_goes_back_as_a_code_fix() {
    let d = outside_decision();
    let gaps = fix_location::gaps(Some(&d), true, 6, &[]);
    let all = gaps.join("\n");
    assert!(all.contains("working value in reach"), "{all}");
    assert!(all.contains("acme/catalog-sync:jobs/covers.py:40"), "{all}");
    assert!(all.contains("fall back to"), "{all}");
    // The same trace decided as a code fix stands.
    let mut code = d.clone();
    code.fix_location = FixLocation::Code;
    assert!(fix_location::working_alternative(&code).is_some());
    assert!(!fix_location::gaps(Some(&code), true, 6, &[])
        .join("\n")
        .contains("working value in reach"));
}

#[test]
fn a_wrong_source_with_no_working_value_in_reach_stays_outside() {
    let mut d = outside_decision();
    // No other record of that kind holds a working value: the feed
    // record is the only place to fix.
    d.evidence.layers.remove(1);
    assert!(fix_location::working_alternative(&d).is_none());
    assert!(fix_location::gaps(Some(&d), true, 6, &[]).is_empty());
}

#[test]
fn the_planner_is_told_a_working_alternative_is_a_code_fix() {
    let g = fix_location::planner_guidance(TicketIntent::Bug);
    assert!(
        g.contains("prefer or fall back to the working value"),
        "{g}"
    );
}

/// The later run of the unchanged ticket: the earlier verdict is judged
/// again and no longer stops the plan.
#[test]
fn an_earlier_outside_verdict_is_judged_again_before_it_stops_a_plan() {
    let earlier = PriorRun {
        run_id: "r1".into(),
        status: fix_location::STATUS_OUTSIDE.into(),
        fix_location: "outside_code".into(),
        fix_decision: Some(outside_decision()),
        context_hash: "h1".into(),
        ..Default::default()
    };
    let history = TicketHistory {
        runs: vec![earlier.clone()],
        ..Default::default()
    };
    let mut now = outside_decision();
    now.fix_location = FixLocation::Code;
    now.outside_change = None;
    assert_eq!(fix_location::route(Some(&now)), Route::Code);
    assert!(
        matches!(history.guard(Some(&now), "h1"), Guard::Proceed),
        "an earlier verdict whose trace shows a working value stops nothing"
    );
    // A verdict with no working value in reach still holds an unchanged
    // ticket.
    let mut held = earlier;
    let mut d = outside_decision();
    d.evidence.layers.remove(1);
    held.fix_decision = Some(d);
    let history = TicketHistory {
        runs: vec![held],
        ..Default::default()
    };
    assert!(matches!(
        history.guard(Some(&now), "h1"),
        Guard::Stop { .. }
    ));
}
