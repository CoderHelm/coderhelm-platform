//! xf. CoderHelm reviewed a pull request on a team whose strongest model was
//! one that thinks only when asked. Every call to the stop judge failed with
//! a 400, "`temperature` is deprecated for this model": the request builder
//! sent `temperature: 0` to every model that wasn't "always thinking", and
//! that model is not always thinking yet rejects any sampling value. The
//! judge's fallback for reversible work was to proceed, so the review's
//! proposed request for changes became an approval, and the API error was
//! pasted into the review as the approval's "assumption". The same review
//! listed several "Near-identical helpers added together" notes: each pair was
//! two helpers added in one change whose names shared words, though they
//! took other inputs and did other things, and in one pair one helper called
//! the other.
//!
//! Guarantee: which sampling parameters a model takes comes from one table
//! (`common::model_caps`, `model_caps.json`); a request carries only those,
//! whoever set them, and a model the table doesn't know gets none. A judge
//! that gets no usable answer never weakens the step's verdict: a proposed
//! request for changes stands, and what failed is reported once, as
//! CoderHelm's own problem, never in the words a person reads. Twin helpers
//! are found from their bodies and signatures, never from their names or
//! from being added together, and a helper is never paired with one it
//! calls.

use crate::agent::anthropic::json_request_body;
use crate::passes::minimal_change::{twin_helpers, Kind};
use common::stop_judge::{
    self as judge, Evidence, JudgeModel, Kind as JudgeKind, Picture, Source, JUDGE_FAILED,
};
use serde_json::{json, Value};

/// The invented team's strongest model: thinks only when asked, rejects
/// any sampling value.
const TEAM_MODEL: &str = "claude-opus-4-8";

/// The Messages API as the vendor documents it for these models: a
/// non-default sampling value is a 400.
fn messages_api(body: &str) -> Result<(), String> {
    let v: Value = serde_json::from_str(body).unwrap();
    let model = v["model"].as_str().unwrap_or("");
    let rejects = [
        "claude-opus-4-8",
        "claude-opus-4-7",
        "claude-opus-5-5",
        "claude-sonnet-5-5",
    ]
    .contains(&model);
    for p in ["temperature", "top_p", "top_k"] {
        if rejects && v.get(p).is_some() {
            return Err(format!(
                "Anthropic API error (400): invalid_request_error: `{p}` is deprecated for this model."
            ));
        }
    }
    Ok(())
}

/// The judge's model, through the worker's own request builder.
struct TeamJudge {
    model: &'static str,
    answer: Value,
}

impl JudgeModel for TeamJudge {
    async fn answer(&self, system: &str, prompt: &str, schema: &Value) -> Result<Value, String> {
        let body = json_request_body(self.model, system, "", prompt, schema, true, "high", 8_000);
        messages_api(&body)?;
        Ok(self.answer.clone())
    }
}

/// A judge whose every call fails.
struct Down;

impl JudgeModel for Down {
    async fn answer(&self, _: &str, _: &str, _: &Value) -> Result<Value, String> {
        Err("Anthropic API error (500): api_error: Internal server error".into())
    }
}

fn block_picture() -> Picture {
    let mut p = Picture::new(
        JudgeKind::Block,
        "review",
        "the review would request changes on: `src/cart/totals.ts:41` drops the discount",
    );
    p.evidence = vec![Evidence {
        source: "review finding".into(),
        finding: "the total ignores the discount line".into(),
        location: "src/cart/totals.ts:41".into(),
        checked: true,
        ..Default::default()
    }];
    p
}

fn hold() -> Value {
    json!({"verdict":"hold","assumption":"","question":"","person_only":"","tried":[],
           "options":[],"default":"","deadline_hours":0,
           "blocker":"the total ignores the discount line","evidence":["E1"],
           "category":"correctness","location":"src/cart/totals.ts:41"})
}

fn run<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn the_judge_reaches_a_model_that_rejects_sampling() {
    // Before: `temperature: 0` went to the team's model and every call 400'd.
    let body = json_request_body(TEAM_MODEL, "s", "", "u", &json!({}), true, "high", 100);
    assert!(messages_api(&body).is_ok(), "{body}");
    let m = TeamJudge {
        model: TEAM_MODEL,
        answer: hold(),
    };
    let j = run(judge::judge(&m, block_picture()));
    assert_eq!(j.source(), &Source::Model);
    assert!(j.hold().is_some());
    // Every model the table lists gets a body the API takes.
    for row in common::model_caps::table() {
        let id = if row.prefix.ends_with('-') {
            format!("{}5", row.prefix)
        } else {
            row.prefix.clone()
        };
        let body = json_request_body(&id, "s", "", "u", &json!({}), true, "high", 100);
        assert!(messages_api(&body).is_ok(), "{id}");
    }
}

#[test]
fn a_failed_judge_leaves_the_request_for_changes_standing() {
    let j = run(judge::judge(&Down, block_picture()));
    // Before: proceed, so the review approved with the API error as its
    // assumption.
    assert!(j.hold().is_some(), "{:?}", j.verdict());
    assert!(j.assumption().is_none());
    let Source::Fallback(why) = j.source() else {
        panic!("{:?}", j.source());
    };
    assert!(why.contains("Internal server error"));
    let words = j.hold_words().unwrap();
    assert!(words.contains(JUDGE_FAILED));
    assert!(!words.contains("API error"), "{words}");
    // A hold on a block is what the review's chokepoint posts a request for
    // changes on (`review_verdict::may_post`), and the review keeps its
    // findings: it demotes them only on a proceed.
    assert!(j.kind() == JudgeKind::Block && j.hold().is_some());
    let review = include_str!("../review_pr.rs");
    assert!(review.contains("if let Some(a) = judged.assumption() {"));
    assert!(include_str!("../review_verdict.rs")
        .contains("j.kind() == common::stop_judge::Kind::Block && j.hold().is_some()"));
}

/// An invented change to a bookstore's pricing module.
fn pricing_patch() -> String {
    [
        "@@ -1,4 +1,60 @@",
        " use crate::money::Cents;",
        " ",
        // A helper and the wrapper that calls it: names alike, never twins.
        "+pub fn discount_applies(code: &str) -> bool {",
        "+    let code = code.trim();",
        "+    !code.is_empty() && code.len() <= 12",
        "+}",
        "+",
        "+pub fn discount_applies_to_order(order: &Order) -> bool {",
        "+    order",
        "+        .codes",
        "+        .iter()",
        "+        .any(|c| discount_applies(c))",
        "+}",
        "+",
        // Two helpers named alike that take other inputs and do other things.
        "+pub fn total_of_the_cart(lines: &[CartLine]) -> Cents {",
        "+    let mut sum = Cents(0);",
        "+    for l in lines {",
        "+        sum = sum + l.price * l.quantity;",
        "+    }",
        "+    sum",
        "+}",
        "+",
        "+pub fn total_of_the_cart_label(total: Cents, currency: &str) -> String {",
        "+    let whole = total.0 / 100;",
        "+    let rest = total.0 % 100;",
        "+    format!(\"{currency} {whole}.{rest:02}\")",
        "+}",
        "+",
        // Two copies of one body: twins.
        "+pub fn shelf_titles(books: &[Book]) -> Vec<String> {",
        "+    let mut seen = HashSet::new();",
        "+    let mut out = Vec::new();",
        "+    for b in books {",
        "+        if seen.insert(b.title.to_lowercase()) {",
        "+            out.push(b.title.clone());",
        "+        }",
        "+    }",
        "+    out",
        "+}",
        "+",
        "+pub fn author_names(books: &[Book]) -> Vec<String> {",
        "+    let mut seen = HashSet::new();",
        "+    let mut out = Vec::new();",
        "+    for b in books {",
        "+        if seen.insert(b.author.to_lowercase()) {",
        "+            out.push(b.author.clone());",
        "+        }",
        "+    }",
        "+    out",
        "+}",
    ]
    .join("\n")
        + "\n"
}

#[test]
fn twins_are_copies_never_names_or_a_caller_and_its_callee() {
    let diff = [(
        "src/pricing.rs".to_string(),
        "modified".to_string(),
        pricing_patch(),
    )];
    let found = twin_helpers(&diff);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].kind, Kind::Twin);
    assert!(found[0]
        .what
        .contains("`author_names` next to `shelf_titles`"));
    for w in &found {
        for not in [
            "discount_applies",
            "total_of_the_cart",
            "total_of_the_cart_label",
        ] {
            assert!(!w.what.contains(&format!("`{not}`")), "{w:?}");
        }
    }
}
