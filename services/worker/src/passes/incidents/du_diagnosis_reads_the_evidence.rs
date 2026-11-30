//! du. Chat was asked why a latency alarm kept going off. A fixed count of
//! model turns ended every answer, so the turns went to finding the alarm's
//! definition in the code, and the answer ended on a guess and a list of
//! checks it never ran (the metric and its traffic, the service's logs for
//! the window, its resource metrics). A long result was cut with no word on
//! how to read the rest, and the guess compared slow-call counts across
//! hours of different traffic instead of breaking latency down by path and
//! lining it up with request volume.
//!
//! Guarantee: an alert, an error or an incident reads as a diagnosis
//! (`common::chat_intent::Intent::Diagnosis`), whose live evidence comes
//! before the code (`common::chat_evidence::EvidenceFirst`). No count ends an
//! answer: one that lists checks it didn't run goes back to run them
//! (`says_unfinished`), a hedged diagnosis goes back to run the lookup that
//! settles it (`says_hedged`, `FIRM_UP`), and a cut-off result says what was
//! cut and how to read the rest (`fit_result`). A senior asker gets the
//! conclusion first at expert depth (`Reading::senior`). The loop and its
//! background continuation are the gateway's (`chat_agent`), replayed there
//! on the made-up bookstore's search service.

use common::chat_evidence::{
    fit_result, says_hedged, says_unfinished, was_cut, EvidenceFirst, FIRM_UP,
};
use common::chat_intent::{read, Intent, Signals};

/// A made-up alarm on the bookstore's search service, pasted as it arrives.
const ALARM: &str = "ALARM: acme-search-latency-p95 is in alarm. Threshold crossed: search response time p95 was above 1.5 s in 4 of 5 datapoints.";

/// An answer that stops short (made up): a guess, and checks left undone
/// for want of lookups.
const STOPPED_SHORT: &str = "The recommendations service looks fine: it has fewer slow calls in the quiet hours than at midday. Probably one or two slow requests.\n\nStill open, as I ran out of lookups:\n- the search p95 and request count\n- the service's CPU\n- the search logs around the alarm";

#[test]
fn a_pasted_alarm_is_a_diagnosis_that_reads_live_evidence_first() {
    let r = read(ALARM, None, Signals::default());
    assert_eq!(r.intent, Intent::Diagnosis);
    assert!(r.intent.evidence_first());
    let note = r.note();
    assert!(note.contains("break the metric down by path"), "{note}");
    assert!(note.contains("minimum request count"), "{note}");
    // Code reads past two wait for the live evidence; live reads never do.
    let e = EvidenceFirst::over(vec!["metrics_query".into(), "logs_search".into()]).unwrap();
    let made: Vec<String> = vec!["github__search_code".into(), "github__read_file".into()];
    assert!(e.holds("github__read_file", &made));
    assert!(!e.holds("metrics_query", &made));
}

#[test]
fn the_answer_that_stopped_short_is_never_kept_as_written() {
    assert!(says_unfinished(STOPPED_SHORT));
    assert!(says_hedged(STOPPED_SHORT));
    assert!(FIRM_UP.contains("line it up with request volume"));
    let firm = "One path is slow all day, and the alarm fires only when traffic is low: GET /search/suggest averages 2.6 s, and in the quiet hours searches drop to a few dozen per 5 minutes. Cache the suggestions or speed up that call, and add a minimum request count to the alarm.";
    assert!(!says_unfinished(firm) && !says_hedged(firm));
}

#[test]
fn a_cut_off_result_says_what_was_cut_and_how_to_read_the_rest() {
    let long = "03:15 p95 2.4 s on 52 searches; ".repeat(1_000);
    let fit = fit_result(&long);
    assert!(was_cut(&fit));
    assert!(fit.contains("Narrow this lookup"));
}

#[test]
fn a_senior_asker_gets_the_conclusion_first_never_more_hedging() {
    let q = format!("I'm the VP of engineering. {ALARM} Why does this keep firing?");
    let r = read(&q, None, Signals::default());
    assert_eq!(r.intent, Intent::Diagnosis);
    assert!(r.senior);
    let note = r.note();
    assert!(
        note.contains("conclusion first") && note.contains("never more hedging"),
        "{note}"
    );
}
