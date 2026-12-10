//! Chat's answer loop: ask the model, run the tools it calls, and go round
//! again (bounded) until it answers; then check the answer doesn't hand the
//! person work its tools could have done, and finalize the citations.
//!
//! The budget fits the kind of question ([`limits_for`]): a diagnosis (an
//! alert, an error, an incident) gets more turns under the same ceiling on
//! calls, and its live evidence (the alarm's metric and traffic, the
//! service's logs for the window, its resource metrics) before the code
//! ([`EvidenceFirst`]): a code read past a small allowance, before that
//! evidence is in, is answered with where to look instead of being run. A
//! tool result too long to send whole keeps its head and tail and says what
//! was cut ([`fit_result`]); an answer given over a cut-off result it never
//! narrowed goes back once to read the rest.
//!
//! Two checks run in code before the model's check: an answer that says it
//! found nothing, to a question about the team's work (a ticket, a pull
//! request, a run, "what's the latest"), when it never looked in the
//! tickets, pull requests or runs ([`MustLook`]); and an answer that says it
//! guessed a field name instead of reading the schema. Either is sent back
//! once, like a hand-back.
//!
//! The loop knows three things only through traits, so the same code runs
//! in production and in the Chat evals: the [`Model`] (the metered model
//! calls in `model_call`), the [`Toolbox`] (Chat's tools behind the agent
//! permission gate) and the [`Sink`] (the answer stream).

use common::knowledge::answer::{finalize, finalize_reply, Final, Registry, SourceRef};
use common::model_stream::SseParser;
use common::usage::UsageMeter;
use futures::StreamExt;
use serde_json::{json, Value};
use tracing::{error, info};

pub use common::chat_evidence::{
    evidence_first_note, fit_result, read_the_rest, was_cut, EvidenceFirst,
};

/// Where the answer's events go (`text_delta`, `tool_start`, ...).
#[async_trait::async_trait]
pub trait Sink: Send + Sync {
    async fn send(&self, kind: &str, data: Value);
}

/// One model turn, as it ended.
#[derive(Debug, Clone, Default)]
pub struct Turn {
    pub content: Vec<Value>,
    pub stop: String,
}

/// The model couldn't be reached (already logged).
#[derive(Debug)]
pub struct ModelDown;

#[async_trait::async_trait]
pub trait Model: Send + Sync {
    /// One streamed turn: text deltas and tool starts go to `sink` as they
    /// arrive.
    async fn turn(&self, body: Value, sink: &dyn Sink) -> Result<Turn, ModelDown>;
    /// A small call read whole (the answer check). `None` on any failure.
    async fn ask(&self, body: Value) -> Option<String>;
    /// The model answers are written with.
    fn id(&self) -> &str;
    /// The model small checks use.
    fn check_id(&self) -> &str;
}

/// What one tool call came to.
pub enum Called {
    Done {
        /// What the model reads.
        text: String,
        /// The step's label and summary.
        label: String,
        summary: String,
        is_error: bool,
        /// The source kind (`code`, `knowledge`, ...).
        kind: String,
    },
    /// Stop the answer with this note (agents are paused).
    Stop(String),
}

#[async_trait::async_trait]
pub trait Toolbox: Send + Sync {
    fn defs(&self) -> &[Value];
    async fn call(
        &mut self,
        reg: &mut Registry,
        sink: &dyn Sink,
        name: &str,
        input: &Value,
    ) -> Called;

    /// Whether this call may run beside the turn's other independent
    /// lookups: it only reads, and needs nothing the calls before it set.
    fn runs_beside(&self, _name: &str) -> bool {
        false
    }

    /// A call that [`Toolbox::runs_beside`] allowed, with a registry of its
    /// own (merged afterwards in the turn's order).
    async fn call_beside(
        &self,
        _reg: &mut Registry,
        _sink: &dyn Sink,
        name: &str,
        _input: &Value,
    ) -> Called {
        Called::Done {
            text: format!("Error: {name} can't run beside other lookups."),
            label: name.replace('_', " "),
            summary: "Not run".into(),
            is_error: true,
            kind: String::new(),
        }
    }

    /// Notes the result of a call that ran beside others (what `call` notes
    /// for itself), in the turn's order.
    fn record(&mut self, _name: &str, _kind: &str, _text: &str, _is_error: bool) {}
}

/// How far one answer may go. No count decides when an answer stops: it
/// stops when the model answers and the checks in code pass. These are a
/// ceiling on cost and time that a normal question, a diagnosis included,
/// never reaches.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Model turns, at most.
    pub turns: usize,
    /// Tool calls, all turns together, at most: the hard cap.
    pub tool_calls: usize,
    /// Tool calls an answer starts with. A turn whose lookups found
    /// something new earns [`Limits::earn`] more, up to `tool_calls`, the
    /// way a run earns more room while it makes progress; an answer going
    /// round without finding anything stops at what it started with.
    pub base_calls: usize,
    /// Calls earned by one productive turn.
    pub earn: usize,
    /// How hard the model thinks on each turn (`low`, `medium`). Choosing
    /// a lookup or reading a record needs little; a judgement or a
    /// diagnosis needs more. Thinking time is most of a turn's time.
    pub effort: &'static str,
    /// Times an answer that handed work back (or left a result cut off) is
    /// sent back to the tools.
    pub retries: usize,
    /// After this long the answer goes on in the background: the asker is
    /// told it is still being checked and the answer is kept as pending, to
    /// be replaced in place when it finishes ([`Background`]).
    pub foreground: std::time::Duration,
    /// No lookup starts after this, and one running is stopped here: the
    /// next turn answers from what was read.
    pub ceiling: std::time::Duration,
    /// The whole answer's time, at most, the answering turn included: every
    /// model call gets only what is left of it. Under the streaming
    /// function's own limit with room to keep the answer, so the finished
    /// answer is always kept.
    pub hard_stop: std::time::Duration,
}

/// The streaming function's own limit (infra: the streaming stack).
pub const FUNCTION_LIMIT: std::time::Duration = std::time::Duration::from_secs(300);

pub const LIMITS: Limits = Limits {
    turns: 60,
    tool_calls: 120,
    base_calls: 120,
    earn: 0,
    effort: "low",
    retries: 1,
    foreground: std::time::Duration::from_secs(90),
    ceiling: std::time::Duration::from_secs(230),
    hard_stop: std::time::Duration::from_secs(265),
};

/// The tool calls an answer may have made by now: what it started with and
/// what its productive turns earned, never past the hard cap.
pub fn calls_cap(limits: &Limits, earned: usize) -> usize {
    limits
        .tool_calls
        .min(limits.base_calls.saturating_add(earned))
}

/// Times one answer is sent back to run checks it listed as not done.
pub const FINISH_TRIES: usize = 2;

/// What the answer says when the model's time ran out before it answered
/// and nothing had been said yet.
pub const OUT_OF_TIME: &str = "I couldn't finish this answer in the time one answer has. Ask again with a narrower question (one service, one time window) and I'll pick it up from there.";

/// A lookup stopped because the answer's time for lookups ran out.
pub const LOOKUP_OUT_OF_TIME: &str =
    "Not run to the end: this answer's time for lookups ran out. Answer from what you read.";

/// A diagnosis: one more send-back covers a result left cut off.
pub const DIAGNOSIS_LIMITS: Limits = Limits {
    base_calls: 36,
    earn: 24,
    effort: "medium",
    retries: 2,
    ..LIMITS
};

/// The budget for a kind of question.
pub fn limits_for(intent: common::chat_intent::Intent) -> Limits {
    use common::chat_intent::Intent;
    match intent {
        common::chat_intent::Intent::Diagnosis => DIAGNOSIS_LIMITS,
        // Reasoning about code, a verdict or a disputed point: more thought.
        Intent::HowTo | Intent::Judgement | Intent::Correction => Limits {
            effort: "medium",
            ..LIMITS
        },
        _ => LIMITS,
    }
}

/// Where an answer that outlasts [`Limits::foreground`] goes on: told once,
/// with the holding line the asker sees, so it can keep the answer as
/// pending; the finished answer replaces it in place.
#[async_trait::async_trait]
pub trait Background: Send + Sync {
    async fn started(&self, holding: &str);
}

/// What the asker sees while the answer goes on in the background.
pub const STILL_CHECKING: &str = "Still checking: the lookups that decide this are running. This answer updates here when they finish.";

/// The note sent back when an answer stops short of checks it can still run.
pub const FINISH_THE_CHECKS: &str = "<check>Your answer lists checks you didn't run. Lookups aren't counted against you: run those checks now with your tools (together in one turn when they are independent), then answer from what they show, with citations. Name a check as not done only when it ran and failed, with the reason it gave.</check>";

/// One question for the loop.
pub struct Ask<'a> {
    pub system: String,
    pub messages: Vec<Value>,
    pub question: &'a str,
    pub limits: Limits,
    /// Where this question's answer would be, when the question says so.
    pub must_look: Option<MustLook>,
    /// A reply that cites nothing is kept as written (small talk only).
    pub uncited_ok: bool,
    /// A diagnosis: the live evidence before the code.
    pub evidence: Option<EvidenceFirst>,
    /// Where an answer that outlasts the foreground goes on.
    pub background: Option<&'a dyn Background>,
    /// A diagnosis: an answer that hedges instead of concluding goes back
    /// to run the lookup that settles it.
    pub firm: bool,
}

/// The tools a question's answer lives in (a status question: the tickets,
/// pull requests and runs). An answer that says it found nothing without
/// calling any of them is sent back once; with `always`, any answer that
/// didn't call one is ("what needs me" is only ever answered from its tool);
/// with `if_called`, any answer that called one of those and none of these
/// is (an answer read from the code that never opened the app map).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MustLook {
    pub tools: Vec<String>,
    /// Where to look, in a few words ("the ticket, its pull requests and runs").
    pub what: String,
    /// Send back any answer that didn't look there, found or not.
    pub always: bool,
    /// Send back any answer that called one of these and didn't look there:
    /// the look is owed once the answer reaches for these tools.
    pub if_called: Vec<String>,
    /// An answer that says it found nothing must first have made at least
    /// this many calls among `tools` (a broad search, not one narrow try).
    pub min_looks: usize,
}

impl MustLook {
    /// The look is owed whatever the answer says, given the calls made.
    fn owed(&self, calls: &[String]) -> bool {
        self.always || calls.iter().any(|c| self.if_called.contains(c))
    }
}

/// The note sent back when an answer found nothing without looking where
/// the answer would be.
pub fn look_there(what: &str, tools: &[String]) -> String {
    format!(
        "<check>Your answer says nothing was found, but you didn't look where the answer would \
         be: {what}. Look there now with {}, then answer with citations. If those don't have it \
         either, say which places you searched.</check>",
        tools.join(", ")
    )
}

/// The note sent back when an answer says nothing exists after a search too
/// narrow to show it.
pub fn look_broader(what: &str, tools: &[String], looks: usize, min: usize) -> String {
    format!(
        "<check>Your answer says nothing exists, after {looks} of the {min} or more lookups that settle it ({what}). \
         A lookup that comes back empty only says those exact words matched nothing: the app map's \
         search needs every word of a query to match, so a long query finds nothing even when the \
         thing is there under other words. Search again with {}: one distinctive word at a time \
         (the service or vendor's name alone, then each of its everyday names, such as payment, \
         checkout, billing, membership), read the overview's list of journeys and parts, and open \
         the closest with the detail lookups. Say nothing exists only when those broad searches \
         came back empty, and name the words you searched.</check>",
        tools.join(", ")
    )
}

/// The note sent back when an answer didn't read the one place its answer
/// comes from.
pub fn answer_from(what: &str, tools: &[String]) -> String {
    format!(
        "<check>This question is answered from {what}, and you didn't look there. Call {} now, \
         then answer the question that was asked, with citations.</check>",
        tools.join(", ")
    )
}

/// The note sent back when an answer cites nothing it read this turn.
pub fn cite_something(defs: &[Value]) -> String {
    let setup = if defs.iter().any(|d| d["name"] == super::chat_setup::SETUP) {
        " If the question is about CoderHelm itself (what it does, what is connected, what you can do), call coderhelm_setup and cite it."
    } else {
        ""
    };
    format!(
        "<check>Your answer cites nothing read in this answer, so it can't be shown as written. \
         Look up what the answer rests on with your tools and cite it.{setup} Then answer the \
         question that was asked, first, sized to it. If nothing your tools reach holds the \
         answer, say exactly where you looked.</check>"
    )
}

/// The note sent back when an answer guessed a field or type name.
pub const READ_THE_SCHEMA: &str = "<check>Your answer says it guessed a field, column or type \
name. Don't guess: read the source's schema first (its describe, schema or mapping tool), then \
query with the names it lists, and answer with citations.</check>";

/// The checks made in code: `Some(note)` when the answer must look again.
pub fn checked_in_code(
    answer: &str,
    must_look: Option<&MustLook>,
    calls: &[String],
    defs: &[Value],
) -> Option<String> {
    use super::chat_hints::{says_it_guessed, says_none_exists, says_nothing_found};
    if let Some(m) = must_look {
        let offered: Vec<String> = m
            .tools
            .iter()
            .filter(|t| defs.iter().any(|d| d["name"] == t.as_str()))
            .cloned()
            .collect();
        let looked = calls.iter().any(|c| m.tools.contains(c));
        if !offered.is_empty() && !looked && m.owed(calls) {
            return Some(answer_from(&m.what, &offered));
        }
        if !offered.is_empty() && !looked && says_nothing_found(answer) {
            return Some(look_there(&m.what, &offered));
        }
        let looks = calls.iter().filter(|c| m.tools.contains(c)).count();
        if !offered.is_empty() && looks < m.min_looks && says_none_exists(answer) {
            return Some(look_broader(&m.what, &offered, looks, m.min_looks));
        }
    }
    says_it_guessed(answer).then(|| READ_THE_SCHEMA.to_string())
}

/// What the loop gives back.
pub struct Answered {
    pub fin: Final,
    /// The steps taken (`{kind, label}`), as kept on the message.
    pub used: Vec<Value>,
    /// The answer was sent back once because it handed work to the person.
    pub rechecked: bool,
    /// Every tool call made, by name.
    pub calls: Vec<String>,
}

/// What the model is told on the turn it must answer: only at the ceiling
/// on cost and time, which a normal question never reaches.
pub const ANSWER_NOW: &str =
    "Answer now, from what you read, with citations: lead with the conclusion the evidence supports. For a check that ran and failed, name it with the reason it gave.";

/// The note added when an answer handed work back.
pub fn nudge(what: &str) -> String {
    format!(
        "<check>Your answer asks the person to do something your tools can do ({what}). \
         Don't hand it back. Use your tools now (look the repository over, list and read the \
         files, search the code, search knowledge) until you can answer from what you read, \
         then answer with citations. Only say something isn't there after you looked.</check>"
    )
}

const CHECK_SYSTEM: &str = "You check answers written by a team's Chat assistant before the person sees them. \
The assistant had the tools listed below. Decide whether the answer hands the person work the assistant could \
have done itself with those tools: for example asking them to open, read, paste or attach a file or README, \
to look something up in the code or the docs, to say which repository or who owns it, or to search somewhere \
the tools reach. Asking the person to make a decision, give a preference, or provide information no tool can \
reach is fine, and so is suggesting a next step after a complete answer. Reply with JSON only: \
{\"hands_back\": true or false, \"what\": \"the work handed back, in a few words\"}.";

/// The body of the answer check.
pub fn check_body(model_id: &str, question: &str, answer: &str, tools: &[Value]) -> Value {
    let list: Vec<String> = tools
        .iter()
        .filter_map(|t| {
            let name = t["name"].as_str()?;
            let about = t["description"].as_str().unwrap_or("");
            Some(format!("- {name}: {}", common::truncate_str(about, 160)))
        })
        .collect();
    json!({
        "model": model_id,
        "max_tokens": 200,
        "system": format!("{CHECK_SYSTEM}\n\nTools:\n{}", list.join("\n")),
        "messages": [{"role": "user", "content": [{"type": "text", "text":
            format!("Question:\n{question}\n\nAnswer:\n{answer}")
        }]}],
    })
}

/// The check's verdict: `Some(what)` when the answer handed work back.
pub fn read_check(reply: &str) -> Option<String> {
    let start = reply.find('{')?;
    let end = reply.rfind('}')?;
    let v: Value = serde_json::from_str(reply.get(start..=end)?).ok()?;
    if v["hands_back"] == true {
        let what = v["what"].as_str().unwrap_or("").trim();
        Some(if what.is_empty() {
            "work the tools can do".to_string()
        } else {
            common::truncate_str(what, 200).to_string()
        })
    } else {
        None
    }
}

fn text_of(content: &[Value]) -> String {
    content
        .iter()
        .filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str())
        .collect()
}

/// Asks, runs tools and checks until there's an answer. `Err` only when the
/// model couldn't be reached (the error event was sent).
pub async fn run(
    model: &dyn Model,
    tools: &mut dyn Toolbox,
    sink: &dyn Sink,
    reg: &mut Registry,
    ask: Ask<'_>,
) -> Result<Answered, ModelDown> {
    let Ask {
        system,
        mut messages,
        question,
        limits,
        must_look,
        uncited_ok,
        evidence,
        background,
        firm,
    } = ask;
    let mut firmed = 0;
    let mut finished_tries = 0;
    // Calls earned by turns that found something new (see `Limits::earn`).
    let mut earned = 0usize;
    let mut seen_results: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let started = tokio::time::Instant::now();
    // Lookups stop at the ceiling; model calls at the hard stop.
    let lookups_until = started + limits.ceiling;
    let answer_until = started + limits.hard_stop.max(limits.ceiling).min(FUNCTION_LIMIT);
    let mut handed_back = false;
    let mut used: Vec<Value> = Vec::new();
    let mut calls: Vec<String> = Vec::new();
    // A result that came back cut off and no later call of the same tool
    // narrowed: `(tool, label)`.
    let mut cut: Vec<(String, String)> = Vec::new();
    let mut last_text = String::new();
    let mut retries = 0;
    let has_tools = !tools.defs().is_empty();
    // Reads a lookup was refused, for the guard on the answer: a claim the
    // code can't be read stands only beside one of them (`repo_reach`).
    // With no GitHub access at all the prompt says so, and so may Chat.
    let mut refusals: Vec<common::repo_reach::Refusal> = Vec::new();
    let blind = system.contains(super::brain::NO_CODE);
    let guarded = |text: &str, refusals: &[common::repo_reach::Refusal]| {
        if blind {
            text.to_string()
        } else {
            common::repo_reach::strip(text, refusals)
        }
    };

    for turn in 0..limits.turns {
        let elapsed = started.elapsed();
        // Past the foreground, the answer goes on in the background: the
        // asker is told once and the answer is kept as pending.
        if turn > 0 && !handed_back && elapsed >= limits.foreground {
            if let Some(b) = background {
                handed_back = true;
                info!("Chat: the answer goes on in the background");
                sink.send("pending", json!({ "text": STILL_CHECKING }))
                    .await;
                b.started(STILL_CHECKING).await;
            }
        }
        // Only at the ceiling on cost and time must the turn answer. The
        // tools stay defined (the history holds tool calls), and the model
        // is told to answer now; a tool call on this turn is not run.
        let cap = calls_cap(&limits, earned);
        let must_answer =
            turn + 1 == limits.turns || calls.len() >= cap || elapsed >= limits.ceiling;
        if must_answer && turn > 0 {
            if let Some(content) = messages
                .last_mut()
                .filter(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_array_mut())
            {
                content.push(json!({"type": "text", "text": ANSWER_NOW}));
            }
        }
        let mut body = json!({
            "model": model.id(),
            "max_tokens": 8192,
            "stream": true,
            "system": [{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
            "messages": messages,
        });
        if common::is_always_thinking_model(model.id()) {
            body["output_config"] = json!({"effort": limits.effort});
        }
        if has_tools {
            body["tools"] = json!(tools.defs());
        }
        // The turn gets only what is left of the answer's time: past it the
        // answer is what was said so far.
        let t = match tokio::time::timeout_at(answer_until, model.turn(body, sink)).await {
            Ok(t) => t?,
            Err(_) => {
                info!("Chat: the answer's time ran out during a model turn");
                let text = if last_text.trim().is_empty() {
                    OUT_OF_TIME.to_string()
                } else {
                    last_text.clone()
                };
                let text = guarded(&text, &refusals);
                sink.send("text_reset", json!({})).await;
                sink.send("text_delta", json!({ "text": text })).await;
                return Ok(Answered {
                    fin: finalize_reply(&text, reg, true),
                    used,
                    rechecked: retries > 0,
                    calls,
                });
            }
        };
        let text = text_of(&t.content);
        if !text.trim().is_empty() {
            last_text = text.clone();
        }
        if !t.content.is_empty() {
            messages.push(json!({ "role": "assistant", "content": t.content }));
        }
        let tool_uses: Vec<Value> = t
            .content
            .iter()
            .filter(|b| b["type"] == "tool_use")
            .cloned()
            .collect();
        if t.stop != "tool_use" || tool_uses.is_empty() || must_answer {
            // An answer that stops short of checks it can still run goes
            // back to run them: no count ends an answer early.
            if has_tools
                && !must_answer
                && finished_tries < FINISH_TRIES
                && super::chat_hints::says_unfinished(&text)
            {
                finished_tries += 1;
                info!("Chat: the answer stopped short, it runs the checks it listed");
                messages.push(
                    json!({ "role": "user", "content": [{"type": "text", "text": FINISH_THE_CHECKS}] }),
                );
                sink.send("text_reset", json!({})).await;
                continue;
            }
            // A diagnosis that hedges runs the lookup that settles it.
            if has_tools
                && firm
                && !must_answer
                && firmed < 2
                && common::chat_evidence::says_hedged(&text)
            {
                firmed += 1;
                info!("Chat: the diagnosis hedged, it runs the lookup that settles it");
                messages.push(json!({ "role": "user", "content": [{"type": "text", "text": common::chat_evidence::FIRM_UP}] }));
                sink.send("text_reset", json!({})).await;
                continue;
            }
            // An answer that says it can't see something it never tried to
            // read looks first.
            if has_tools && !blind && retries < limits.retries && !must_answer {
                if let Err(sentence) = common::repo_reach::allowed(&text, &refusals) {
                    retries += 1;
                    info!("Chat: the answer claimed it couldn't see something; it looks first");
                    messages.push(json!({ "role": "user", "content": [{"type": "text", "text": common::repo_reach::look_first(&sentence)}] }));
                    sink.send("text_reset", json!({})).await;
                    continue;
                }
            }
            // An answer. Check it doesn't hand back work the tools can do.
            if has_tools && retries < limits.retries && !must_answer && !text.trim().is_empty() {
                // In code first; the model's check only when that passes;
                // then an answer that cites nothing (it would be replaced by
                // the plain no-source line) looks once with its tools.
                let cited = uncited_ok || finalize(&text, reg).grounded;
                let left_cut = cut.first().map(|(_, label)| read_the_rest(label));
                let in_code = checked_in_code(&text, must_look.as_ref(), &calls, tools.defs());
                let note = match in_code.or(left_cut) {
                    Some(note) => Some(note),
                    None => tokio::time::timeout_at(
                        answer_until,
                        model.ask(check_body(model.check_id(), question, &text, tools.defs())),
                    )
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| read_check(&r))
                    .map(|what| nudge(&what))
                    .or_else(|| (!cited).then(|| cite_something(tools.defs()))),
                };
                if let Some(note) = note {
                    retries += 1;
                    info!(note = %common::truncate_str(&note, 120), "Chat: the answer looks again");
                    messages.push(
                        json!({ "role": "user", "content": [{"type": "text", "text": note}] }),
                    );
                    sink.send("text_reset", json!({})).await;
                    sink.send(
                        "step",
                        json!({ "id": format!("check-{retries}"), "label": "Looked further before answering", "status": "success" }),
                    )
                    .await;
                    continue;
                }
            }
            break;
        }
        let mut progress = false;
        // What one call came to: its text, step label, summary, whether it
        // failed and the kind of source.
        type Outcome = (String, String, String, bool, String);
        enum Plan {
            /// Decided without running: over the ceiling, or evidence first.
            Ready(Outcome),
            /// Runs beside the turn's other independent lookups.
            Beside,
            /// Runs in its turn's order.
            InOrder,
        }
        let out_of_time = |name: &str| -> Outcome {
            (
                LOOKUP_OUT_OF_TIME.to_string(),
                name.replace('_', " "),
                "Out of time".to_string(),
                true,
                String::new(),
            )
        };
        let mut plans: Vec<Plan> = Vec::new();
        for tu in &tool_uses {
            let name = tu["name"].as_str().unwrap_or("");
            let held = evidence.as_ref().is_some_and(|e| e.holds(name, &calls));
            calls.push(name.to_string());
            // Another call of the same tool follows a cut-off result up.
            cut.retain(|(t, _)| t != name);
            plans.push(if calls.len() > cap {
                Plan::Ready((
                    "Not run: this answer is at its ceiling on cost and time. Answer from what you read."
                        .to_string(),
                    name.replace('_', " "),
                    "Skipped".to_string(),
                    true,
                    String::new(),
                ))
            } else if let Some(e) = evidence.as_ref().filter(|_| held) {
                Plan::Ready((
                    evidence_first_note(&e.live),
                    name.replace('_', " "),
                    "Live evidence first".to_string(),
                    true,
                    String::new(),
                ))
            } else if tools.runs_beside(name) {
                Plan::Beside
            } else {
                Plan::InOrder
            });
        }
        let n = tool_uses.len();
        let mut outcomes: Vec<Option<(Outcome, Vec<SourceRef>)>> = (0..n).map(|_| None).collect();
        let mut beside: Vec<usize> = Vec::new();
        for (i, p) in plans.into_iter().enumerate() {
            match p {
                Plan::Ready(o) => outcomes[i] = Some((o, Vec::new())),
                Plan::Beside => beside.push(i),
                Plan::InOrder => {}
            }
        }
        // Independent lookups of one turn run together, each with a
        // registry of its own that is merged in the turn's order.
        if beside.len() > 1 {
            if tokio::time::Instant::now() >= lookups_until {
                for &i in &beside {
                    outcomes[i] = Some((
                        out_of_time(tool_uses[i]["name"].as_str().unwrap_or("")),
                        Vec::new(),
                    ));
                }
            } else {
                let shared: &dyn Toolbox = &*tools;
                let uses = &tool_uses;
                let futs = beside.iter().map(|&i| async move {
                    let name = uses[i]["name"].as_str().unwrap_or("");
                    let mut fork = Registry::forked(&format!("ZQ{turn}x{i}x"));
                    let called = shared
                        .call_beside(&mut fork, sink, name, &uses[i]["input"])
                        .await;
                    (i, fork, called)
                });
                let done = tokio::time::timeout_at(lookups_until, futures::future::join_all(futs))
                    .await
                    .ok();
                match done {
                    None => {
                        for &i in &beside {
                            outcomes[i] = Some((
                                out_of_time(tool_uses[i]["name"].as_str().unwrap_or("")),
                                Vec::new(),
                            ));
                        }
                    }
                    Some(done) => {
                        for (i, fork, called) in done {
                            let name = tool_uses[i]["name"].as_str().unwrap_or("");
                            match called {
                                Called::Done {
                                    mut text,
                                    label,
                                    summary,
                                    is_error,
                                    kind,
                                } => {
                                    let before = reg.len();
                                    reg.absorb(fork, &mut text);
                                    let found = (before + 1..=reg.len())
                                        .filter_map(|k| reg.get(&format!("S{k}")).cloned())
                                        .collect();
                                    tools.record(name, &kind, &text, is_error);
                                    outcomes[i] =
                                        Some(((text, label, summary, is_error, kind), found));
                                }
                                Called::Stop(note) => {
                                    sink.send("text_delta", json!({ "text": note })).await;
                                    return Ok(Answered {
                                        fin: finalize_reply(&note, reg, true),
                                        used,
                                        rechecked: retries > 0,
                                        calls,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
        // Those that ran beside each other report first, then the rest in order.
        let mut order: Vec<usize> = (0..n).filter(|i| outcomes[*i].is_some()).collect();
        order.extend((0..n).filter(|i| outcomes[*i].is_none()));
        let mut slots: Vec<Option<Value>> = (0..n).map(|_| None).collect();
        for i in order {
            let tu = &tool_uses[i];
            let name = tu["name"].as_str().unwrap_or("");
            let input = &tu["input"];
            let ((text, label, summary, is_error, kind), found) = match outcomes[i].take() {
                Some(done) => done,
                None => {
                    let before = reg.len();
                    // A lookup gets only what is left of the time for
                    // lookups, so the answering turn always has its own.
                    let called = if tokio::time::Instant::now() >= lookups_until {
                        None
                    } else {
                        tokio::time::timeout_at(lookups_until, tools.call(reg, sink, name, input))
                            .await
                            .ok()
                    };
                    let outcome = match called {
                        None => out_of_time(name),
                        Some(Called::Done {
                            text,
                            label,
                            summary,
                            is_error,
                            kind,
                        }) => (text, label, summary, is_error, kind),
                        Some(Called::Stop(note)) => {
                            sink.send("text_delta", json!({ "text": note })).await;
                            return Ok(Answered {
                                fin: finalize_reply(&note, reg, true),
                                used,
                                rechecked: retries > 0,
                                calls,
                            });
                        }
                    };
                    // What this call registered, so the answer's citations
                    // show as it streams.
                    let found = (before + 1..=reg.len())
                        .filter_map(|k| reg.get(&format!("S{k}")).cloned())
                        .collect();
                    (outcome, found)
                }
            };
            if !is_error && was_cut(&text) {
                cut.push((name.to_string(), label.clone()));
            }
            if is_error {
                refusals.extend(common::repo_reach::refusal_in(name, input, &text));
            }
            let found: Vec<SourceRef> = found;
            let repo = input["repo"]
                .as_str()
                .map(|r| r.rsplit('/').next().unwrap_or(r).trim())
                .unwrap_or("");
            sink.send(
                "tool_result",
                json!({
                    "id": tu["id"], "name": name, "label": label, "kind": kind, "repo": repo,
                    "status": if is_error { "error" } else { "success" }, "summary": summary,
                    "sources": found,
                }),
            )
            .await;
            let mut step = json!({ "kind": kind, "label": label, "name": name, "repo": repo, "summary": summary });
            // A saved answer shows its failed lookups the way the live one did.
            if is_error {
                step["status"] = json!("error");
            }
            used.push(step);
            // A result that read something not read before is progress.
            if !is_error && text.len() > 40 {
                use std::hash::{Hash, Hasher};
                let mut h = std::collections::hash_map::DefaultHasher::new();
                text.hash(&mut h);
                progress |= seen_results.insert(h.finish());
            }
            let mut r = json!({ "type": "tool_result", "tool_use_id": tu["id"], "content": text });
            if is_error {
                r["is_error"] = json!(true);
            }
            slots[i] = Some(r);
        }
        let results: Vec<Value> = slots.into_iter().flatten().collect();
        // A turn whose lookups read something new earns more of them.
        if limits.earn > 0 && progress {
            earned += limits.earn;
        }
        messages.push(json!({ "role": "user", "content": results }));
        // The next turn's text replaces what was said before the tools.
        sink.send("text_reset", json!({})).await;
    }
    let last_text = guarded(&last_text, &refusals);
    Ok(Answered {
        fin: finalize_reply(&last_text, reg, uncited_ok),
        used,
        rechecked: retries > 0,
        calls,
    })
}

// ── The production model ────────────────────────────────────────────────────

/// The team's model, every call metered under feature `brain`.
pub struct ApiModel {
    pub http: reqwest::Client,
    pub api_key: String,
    pub meter: UsageMeter,
    pub model_id: String,
    pub check_model_id: String,
    /// Tells the dashboard which kind of source a tool reads.
    pub kind_of: fn(&str) -> &'static str,
}

#[async_trait::async_trait]
impl Model for ApiModel {
    async fn turn(&self, body: Value, sink: &dyn Sink) -> Result<Turn, ModelDown> {
        let (mut stream, mut flight) = match crate::model_call::open_brain_stream(
            &self.http,
            &self.api_key,
            &body,
            &self.meter,
            &self.model_id,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                error!(transient = e.is_transient(), "Chat model call failed: {e}");
                sink.send(
                    "error",
                    json!({ "message": "The model couldn't be reached. Try again in a moment." }),
                )
                .await;
                return Err(ModelDown);
            }
        };
        let mut parser = SseParser::default();
        while let Some(chunk) = stream.next().await {
            let Ok(chunk) = chunk else { break };
            for ev in parser.push(&chunk) {
                flight.acc.feed(&ev);
                match ev["type"].as_str() {
                    Some("content_block_delta") if ev["delta"]["type"] == "text_delta" => {
                        if let Some(t) = ev["delta"]["text"].as_str() {
                            sink.send("text_delta", json!({ "text": t })).await;
                        }
                    }
                    Some("content_block_start") if ev["content_block"]["type"] == "tool_use" => {
                        let name = ev["content_block"]["name"].as_str().unwrap_or("");
                        sink.send(
                            "tool_start",
                            json!({ "id": ev["content_block"]["id"], "name": name, "kind": (self.kind_of)(name) }),
                        )
                        .await;
                    }
                    _ => {}
                }
            }
        }
        flight.finish().await;
        let message = std::mem::take(&mut flight.acc).into_message();
        Ok(Turn {
            content: message["content"].as_array().cloned().unwrap_or_default(),
            stop: message["stop_reason"].as_str().unwrap_or("").to_string(),
        })
    }

    async fn ask(&self, body: Value) -> Option<String> {
        let m = crate::model_call::brain_turn(
            &self.http,
            &self.api_key,
            &body,
            &self.meter,
            &self.check_model_id,
        )
        .await
        .inspect_err(|e| tracing::warn!("Chat answer check failed: {e}"))
        .ok()?;
        Some(text_of(
            m["content"].as_array().map(Vec::as_slice).unwrap_or(&[]),
        ))
    }

    fn id(&self) -> &str {
        &self.model_id
    }

    fn check_id(&self) -> &str {
        &self.check_model_id
    }
}

/// The answer stream as a [`Sink`].
pub struct ChannelSink(
    pub tokio::sync::mpsc::Sender<Result<axum::response::sse::Event, std::convert::Infallible>>,
);

#[async_trait::async_trait]
impl Sink for ChannelSink {
    async fn send(&self, kind: &str, data: Value) {
        let _ = self.0.send(super::plans::sse_event(kind, data)).await;
    }
}

#[cfg(test)]
pub(crate) mod testing {
    //! A scripted model, a recording sink, and Chat's code tools over an
    //! in-memory repository: what the evals run the real loop with.

    use super::*;
    use crate::routes::chat_code;
    use common::repo_read::{CodeReader, RepoInfo};
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct Recorder(pub Mutex<Vec<(String, Value)>>);

    #[async_trait::async_trait]
    impl Sink for Recorder {
        async fn send(&self, kind: &str, data: Value) {
            self.0.lock().unwrap().push((kind.to_string(), data));
        }
    }

    impl Recorder {
        pub fn kinds(&self) -> Vec<String> {
            self.0
                .lock()
                .unwrap()
                .iter()
                .map(|(k, _)| k.clone())
                .collect()
        }
    }

    /// A model that plays back turns. A turn is a function of the request,
    /// so it can answer from what the tools returned.
    pub type Step = Box<dyn Fn(&Value) -> Turn + Send + Sync>;

    pub struct Scripted {
        pub steps: Mutex<std::collections::VecDeque<Step>>,
        pub checks: Mutex<std::collections::VecDeque<String>>,
        pub bodies: Mutex<Vec<Value>>,
    }

    impl Scripted {
        pub fn new(steps: Vec<Step>, checks: Vec<&str>) -> Self {
            Scripted {
                steps: Mutex::new(steps.into()),
                checks: Mutex::new(checks.into_iter().map(str::to_string).collect()),
                bodies: Mutex::new(Vec::new()),
            }
        }
    }

    pub fn calls(id: &str, name: &str, input: Value) -> Turn {
        Turn {
            content: vec![json!({"type": "tool_use", "id": id, "name": name, "input": input})],
            stop: "tool_use".into(),
        }
    }

    pub fn say(text: &str) -> Turn {
        Turn {
            content: vec![json!({"type": "text", "text": text})],
            stop: "end_turn".into(),
        }
    }

    #[async_trait::async_trait]
    impl Model for Scripted {
        async fn turn(&self, body: Value, sink: &dyn Sink) -> Result<Turn, ModelDown> {
            self.bodies.lock().unwrap().push(body.clone());
            let step = self.steps.lock().unwrap().pop_front();
            let t = step.map(|s| s(&body)).unwrap_or_else(|| say(""));
            for b in &t.content {
                if b["type"] == "text" {
                    sink.send("text_delta", json!({ "text": b["text"] })).await;
                }
            }
            Ok(t)
        }
        async fn ask(&self, _body: Value) -> Option<String> {
            self.checks.lock().unwrap().pop_front()
        }
        fn id(&self) -> &str {
            "claude-test"
        }
        fn check_id(&self) -> &str {
            "claude-test-small"
        }
    }

    /// Chat's code tools over a reader, as a toolbox.
    pub struct CodeBox<'a> {
        pub reader: CodeReader<'a>,
        pub defs: Vec<Value>,
    }

    impl<'a> CodeBox<'a> {
        pub fn new(host: &'a dyn common::repo_read::RepoHost, repos: Vec<RepoInfo>) -> Self {
            let defs = chat_code::defs(&repos);
            CodeBox {
                reader: CodeReader::new(host, repos),
                defs,
            }
        }
    }

    #[async_trait::async_trait]
    impl Toolbox for CodeBox<'_> {
        fn defs(&self) -> &[Value] {
            &self.defs
        }
        async fn call(
            &mut self,
            reg: &mut Registry,
            _sink: &dyn Sink,
            name: &str,
            input: &Value,
        ) -> Called {
            // The evals read code through the same layer Chat and /mcp do.
            let (text, summary, is_error) =
                crate::lookups::code(&self.reader, reg, name, input).await;
            Called::Done {
                text,
                label: chat_code::label(name, input),
                summary,
                is_error,
                kind: "code".into(),
            }
        }
    }

    /// The last tool result the model was sent, as text.
    pub fn last_result(body: &Value) -> String {
        body["messages"]
            .as_array()
            .and_then(|m| m.last())
            .and_then(|m| m["content"].as_array())
            .map(|c| {
                c.iter()
                    .filter_map(|b| b["content"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default()
    }

    /// The source ids (`S3`) in a block of rendered sources whose title is `path`.
    pub fn id_for(text: &str, path: &str) -> Option<String> {
        let needle = format!("title=\"{path}\"");
        text.lines().find(|l| l.contains(&needle)).and_then(|l| {
            let at = l.find("id=\"")? + 4;
            Some(l[at..].split('"').next()?.to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use crate::routes::chat_code::{OVERVIEW, READ_FILE, SEARCH_CODE};
    use common::repo_read::{MemHost, RepoInfo};
    use std::sync::Mutex;

    fn host() -> MemHost {
        MemHost::default().with_repo(
            "acme/shop-web",
            "c0ffee12",
            &[
                ("README.md", "# Shop web\nThe storefront, a Next.js app.\n"),
                (
                    "package.json",
                    "{\"name\":\"shop-web\",\"dependencies\":{\"next\":\"15\"}}",
                ),
                (
                    "src/pay.ts",
                    "export function pay() {\n  return charge();\n}\n",
                ),
            ],
        )
    }

    fn ask(q: &str) -> Ask<'_> {
        Ask {
            system: "test".into(),
            messages: vec![json!({"role": "user", "content": [{"type": "text", "text": q}]})],
            question: q,
            limits: LIMITS,
            must_look: None,
            uncited_ok: false,
            evidence: None,
            background: None,
            firm: false,
        }
    }

    /// A tool that runs beside others, with sources of its own.
    struct Beside {
        defs: Vec<Value>,
        recorded: Vec<String>,
    }

    #[async_trait::async_trait]
    impl Toolbox for Beside {
        fn defs(&self) -> &[Value] {
            &self.defs
        }
        async fn call(
            &mut self,
            _r: &mut Registry,
            _s: &dyn Sink,
            name: &str,
            _i: &Value,
        ) -> Called {
            Called::Done {
                text: format!("in order: {name}"),
                label: name.into(),
                summary: "ok".into(),
                is_error: false,
                kind: "work".into(),
            }
        }
        fn runs_beside(&self, name: &str) -> bool {
            name.starts_with("look_")
        }
        async fn call_beside(
            &self,
            reg: &mut Registry,
            _s: &dyn Sink,
            name: &str,
            input: &Value,
        ) -> Called {
            // The slower lookup is the first one asked: it finishes last.
            if name == "look_a" {
                tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            }
            let id = reg.add(SourceRef {
                kind: "doc".into(),
                title: input["t"].as_str().unwrap_or("").into(),
                passage: format!("passage of {name}"),
                ..Default::default()
            });
            Called::Done {
                text: reg.render(&[id]),
                label: name.into(),
                summary: "ok".into(),
                is_error: false,
                kind: "work".into(),
            }
        }
        fn record(&mut self, name: &str, _k: &str, _t: &str, _e: bool) {
            self.recorded.push(name.to_string());
        }
    }

    /// Two independent lookups in one turn run together; their sources are
    /// numbered in the turn's order whichever finishes first, the results
    /// go back in that order, and each is noted once.
    #[tokio::test]
    async fn independent_lookups_of_one_turn_run_together_and_number_in_order() {
        let mut tb = Beside {
            defs: vec![
                json!({"name": "look_a"}),
                json!({"name": "look_b"}),
                json!({"name": "later"}),
            ],
            recorded: Vec::new(),
        };
        let model = Scripted::new(
            vec![
                Box::new(|_| Turn {
                    content: vec![
                        json!({"type": "tool_use", "id": "u1", "name": "look_a", "input": {"t": "Alpha"}}),
                        json!({"type": "tool_use", "id": "u2", "name": "look_b", "input": {"t": "Beta"}}),
                        json!({"type": "tool_use", "id": "u3", "name": "later", "input": {}}),
                    ],
                    stop: "tool_use".into(),
                }),
                Box::new(|b| {
                    let blocks =
                        b["messages"].as_array().unwrap().last().unwrap()["content"].clone();
                    let blocks = blocks.as_array().unwrap();
                    let text = |i: usize| blocks[i]["content"].as_str().unwrap().to_string();
                    assert_eq!(blocks[0]["tool_use_id"], "u1");
                    assert!(
                        text(0).contains("id=\"S1\"") && text(0).contains("title=\"Alpha\""),
                        "{}",
                        text(0)
                    );
                    assert!(
                        text(1).contains("id=\"S2\"") && text(1).contains("title=\"Beta\""),
                        "{}",
                        text(1)
                    );
                    assert_eq!(text(2), "in order: later");
                    say("Alpha and beta [S1][S2].")
                }),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(&model, &mut tb, &sink, &mut reg, ask("two lookups"))
            .await
            .unwrap();
        assert_eq!(out.calls, ["look_a", "look_b", "later"]);
        assert_eq!(out.fin.citations.len(), 2);
        assert_eq!(reg.len(), 2);
        let mut noted = tb.recorded.clone();
        noted.sort();
        assert_eq!(noted, ["look_a", "look_b"]);
    }

    /// A diagnosis starts with a few lookups and earns more only while its
    /// lookups read something new, under the hard cap; other questions keep
    /// their flat allowance.
    #[test]
    fn a_diagnosis_earns_lookups_under_a_hard_cap() {
        assert_eq!(calls_cap(&DIAGNOSIS_LIMITS, 0), 36);
        assert_eq!(calls_cap(&DIAGNOSIS_LIMITS, DIAGNOSIS_LIMITS.earn), 60);
        assert_eq!(
            calls_cap(&DIAGNOSIS_LIMITS, 1_000),
            DIAGNOSIS_LIMITS.tool_calls
        );
        assert_eq!(calls_cap(&LIMITS, 0), LIMITS.tool_calls);
        const { assert!(DIAGNOSIS_LIMITS.base_calls < DIAGNOSIS_LIMITS.tool_calls) };
        assert_eq!(
            limits_for(common::chat_intent::Intent::Status).effort,
            "low"
        );
        assert_eq!(
            limits_for(common::chat_intent::Intent::Diagnosis).effort,
            "medium"
        );
    }

    /// A diagnosis whose lookups keep reading new things goes past its
    /// starting allowance; one that only repeats itself stops at it.
    #[tokio::test]
    async fn a_diagnosis_going_nowhere_stops_at_its_starting_allowance() {
        struct Echo(Vec<Value>, usize);
        #[async_trait::async_trait]
        impl Toolbox for Echo {
            fn defs(&self) -> &[Value] {
                &self.0
            }
            async fn call(
                &mut self,
                _r: &mut Registry,
                _s: &dyn Sink,
                name: &str,
                _i: &Value,
            ) -> Called {
                self.1 += 1;
                Called::Done {
                    text: "the same reading, nothing new in it at all, every time".into(),
                    label: name.into(),
                    summary: "ok".into(),
                    is_error: false,
                    kind: "data_sources".into(),
                }
            }
        }
        let mut tb = Echo(vec![json!({"name": "metrics"})], 0);
        let limits = Limits {
            base_calls: 3,
            earn: 3,
            tool_calls: 12,
            ..DIAGNOSIS_LIMITS
        };
        let mut steps: Vec<Step> = Vec::new();
        for i in 0..10 {
            steps.push(Box::new(move |_| {
                calls(&format!("t{i}"), "metrics", json!({}))
            }));
        }
        steps.push(Box::new(|_| say("It's a quiet alarm [S1].")));
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let mut a = ask("diagnose");
        a.limits = limits;
        let out = run(&model, &mut tb, &sink, &mut reg, a).await.unwrap();
        // One new reading earned 3 more; the repeats earned nothing.
        assert!(tb.1 <= 3 + 3 + 1, "ran {} lookups", tb.1);
        assert!(out.calls.len() >= 3);
    }

    #[tokio::test]
    async fn tools_run_over_several_turns_until_it_answers() {
        let h = host();
        let mut tb = CodeBox::new(&h, vec![RepoInfo::new("acme/shop-web", "main")]);
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("t1", OVERVIEW, json!({"repo": "shop-web"}))),
                Box::new(|_| {
                    calls(
                        "t2",
                        READ_FILE,
                        json!({"repo": "shop-web", "path": "src/pay.ts"}),
                    )
                }),
                Box::new(|b| {
                    let id = id_for(&last_result(b), "src/pay.ts").unwrap();
                    say(&format!("Payments start in `pay` [{id}]."))
                }),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(
            &model,
            &mut tb,
            &sink,
            &mut reg,
            ask("Where is paying handled?"),
        )
        .await
        .unwrap();
        assert!(out.fin.grounded);
        assert_eq!(out.calls, [OVERVIEW, READ_FILE]);
        assert_eq!(out.fin.citations[0].title, "src/pay.ts");
        assert!(sink.kinds().iter().filter(|k| *k == "tool_result").count() == 2);
        assert!(!out.rechecked);
    }

    #[tokio::test]
    async fn an_answer_that_hands_work_back_is_sent_back_to_the_tools() {
        let h = host();
        let mut tb = CodeBox::new(&h, vec![RepoInfo::new("acme/shop-web", "main")]);
        let model = Scripted::new(
            vec![
                Box::new(|_| {
                    say("I couldn't find it. Open src/pay.ts yourself and tell me what it says.")
                }),
                Box::new(|_| {
                    calls(
                        "t1",
                        READ_FILE,
                        json!({"repo": "shop-web", "path": "src/pay.ts"}),
                    )
                }),
                Box::new(|b| {
                    let id = id_for(&last_result(b), "src/pay.ts").unwrap();
                    say(&format!("`pay` calls `charge` [{id}]."))
                }),
            ],
            vec![
                r#"{"hands_back": true, "what": "open a file"}"#,
                r#"{"hands_back": false}"#,
            ],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(&model, &mut tb, &sink, &mut reg, ask("What does pay do?"))
            .await
            .unwrap();
        assert!(out.rechecked);
        assert!(out.fin.text.contains("charge"), "{}", out.fin.text);
        let bodies = model.bodies.lock().unwrap();
        let nudged = bodies[1]["messages"].to_string();
        assert!(nudged.contains("open a file") && nudged.contains("<check>"));
        assert!(sink.kinds().contains(&"text_reset".to_string()));
    }

    #[tokio::test]
    async fn the_check_runs_once_and_never_loops() {
        let h = host();
        let mut tb = CodeBox::new(&h, vec![RepoInfo::new("acme/shop-web", "main")]);
        let model = Scripted::new(
            vec![
                Box::new(|_| say("Open it yourself.")),
                Box::new(|_| say("Still, open it yourself.")),
            ],
            vec![
                r#"{"hands_back": true, "what": "open a file"}"#,
                r#"{"hands_back": true}"#,
            ],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(&model, &mut tb, &sink, &mut reg, ask("q"))
            .await
            .unwrap();
        assert_eq!(model.bodies.lock().unwrap().len(), 2);
        // Nothing cited: the plain no-source answer, never the hand-back.
        assert!(!out.fin.grounded);
    }

    #[tokio::test]
    async fn the_budget_ends_with_an_answer_and_no_more_tools() {
        let h = host();
        let mut tb = CodeBox::new(&h, vec![RepoInfo::new("acme/shop-web", "main")]);
        let steps: Vec<Step> = (0..20)
            .map(|i| -> Step {
                Box::new(move |_| calls(&format!("t{i}"), SEARCH_CODE, json!({"query": "pay"})))
            })
            .collect();
        let model = Scripted::new(steps, vec![]);
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let limits = Limits { turns: 4, ..LIMITS };
        let a = Ask { limits, ..ask("q") };
        run(&model, &mut tb, &sink, &mut reg, a).await.unwrap();
        let bodies = model.bodies.lock().unwrap();
        assert_eq!(bodies.len(), 4);
        // The last turn is told to answer; the tools stay defined for the history.
        assert!(bodies[3]["messages"].to_string().contains(ANSWER_NOW));
        assert!(bodies[3]["tools"].is_array());
        assert!(!bodies[2]["messages"].to_string().contains(ANSWER_NOW));
    }

    // ── A diagnosis finishes ────────────────────────────────────────────────

    const METRICS: &str = "metrics_query";
    const LOGS: &str = "logs_search";

    /// A made-up service's live tools and its code: metrics, logs, and a
    /// code search. A metrics read asked with `"big": true` comes back long.
    struct DiagBox {
        defs: Vec<Value>,
    }

    impl DiagBox {
        fn new() -> Self {
            let def =
                |n: &str| json!({"name": n, "description": n, "input_schema": {"type": "object"}});
            DiagBox {
                defs: vec![def(METRICS), def(LOGS), def(SEARCH_CODE)],
            }
        }
    }

    #[async_trait::async_trait]
    impl Toolbox for DiagBox {
        fn defs(&self) -> &[Value] {
            &self.defs
        }
        async fn call(
            &mut self,
            reg: &mut Registry,
            _sink: &dyn Sink,
            name: &str,
            input: &Value,
        ) -> Called {
            let body = match name {
                METRICS if input["big"] == true => {
                    format!(
                        "p95 by minute: {}",
                        "03:15 2.4s 52 searches; ".repeat(1_000)
                    )
                }
                METRICS => format!("acme-search p95 {} (sample)", input["what"]),
                LOGS => "03:15 GET /search/suggest 2.5s upstream=recommendations".to_string(),
                _ => "alarms: p95 > 1.5s for 4 of 5 periods".to_string(),
            };
            let id = reg.add(common::knowledge::answer::SourceRef {
                kind: "data_source".into(),
                title: format!("{name} {}", input["what"]),
                passage: body.clone(),
                ..Default::default()
            });
            let text = fit_result(&reg.render_with(&id, &body));
            Called::Done {
                text,
                label: name.replace('_', " "),
                summary: "Read".into(),
                is_error: false,
                kind: "data_sources".into(),
            }
        }
    }

    fn diagnosis(q: &str) -> Ask<'_> {
        Ask {
            evidence: EvidenceFirst::over(vec![METRICS.into(), LOGS.into()]),
            firm: true,
            limits: DIAGNOSIS_LIMITS,
            ..ask(q)
        }
    }

    /// The case that went wrong: an alert that needs more lookups than the
    /// old fixed count (12 turns) still ends with a conclusion, and the
    /// model is never told to stop.
    #[tokio::test]
    async fn an_alert_diagnosis_past_the_old_count_finishes_with_a_conclusion() {
        let mut tb = DiagBox::new();
        let mut steps: Vec<Step> = (0..16)
            .map(|i| -> Step {
                Box::new(move |_| {
                    calls(
                        &format!("m{i}"),
                        METRICS,
                        json!({"what": format!("window {i}")}),
                    )
                })
            })
            .collect();
        steps.push(Box::new(|_| {
            say("One path is slow all day and the alarm fires only when traffic is low [S1, S16].")
        }));
        let model = Scripted::new(steps, vec![r#"{"hands_back": false}"#]);
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(
            &model,
            &mut tb,
            &sink,
            &mut reg,
            diagnosis("why is the p95 alarm firing?"),
        )
        .await
        .unwrap();
        assert_eq!(out.calls.len(), 16);
        assert!(
            out.fin.text.starts_with("One path is slow all day"),
            "{}",
            out.fin.text
        );
        let bodies = model.bodies.lock().unwrap();
        assert!(bodies
            .iter()
            .all(|b| !b["messages"].to_string().contains(ANSWER_NOW)));
    }

    /// No answer lists checks it didn't run while it could still run them:
    /// "Still open, as I ran out of lookups" goes back to run them.
    #[tokio::test]
    async fn an_answer_that_stops_short_runs_the_checks_it_listed() {
        let mut tb = DiagBox::new();
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("m", METRICS, json!({"what": "p99 and requests"}))),
                Box::new(|_| {
                    say("Likely a slow upstream [S1].\n\nStill open, as I ran out of lookups:\n- the search logs around 03:15")
                }),
                Box::new(|b| {
                    assert!(b["messages"]
                        .to_string()
                        .contains("Lookups aren't counted against you"));
                    calls("l", LOGS, json!({"what": "03:05-03:25"}))
                }),
                Box::new(|_| {
                    say("The suggest call is slow at 03:15 [S2], and searches are few then [S1].")
                }),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let a = Ask {
            limits: Limits {
                retries: 0,
                ..LIMITS
            },
            ..diagnosis("why did it fire?")
        };
        let out = run(&model, &mut tb, &sink, &mut reg, a).await.unwrap();
        assert_eq!(out.calls, [METRICS, LOGS]);
        assert!(
            !common::chat_evidence::says_unfinished(&out.fin.text),
            "{}",
            out.fin.text
        );
        assert!(out.fin.text.starts_with("The suggest call is slow"));
    }

    /// A diagnosis reads its live evidence before more code: the third code
    /// read waits, and is told where to look.
    #[tokio::test]
    async fn a_diagnosis_reads_the_live_evidence_before_more_code() {
        let mut tb = DiagBox::new();
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("c1", SEARCH_CODE, json!({"query": "alarm"}))),
                Box::new(|_| calls("c2", SEARCH_CODE, json!({"query": "p95"}))),
                Box::new(|_| calls("c3", SEARCH_CODE, json!({"query": "threshold"}))),
                Box::new(|b| {
                    let r = last_result(b);
                    assert!(
                        r.contains("Not run: this is a diagnosis") && r.contains(METRICS),
                        "{r}"
                    );
                    calls("m", METRICS, json!({"what": "p95"}))
                }),
                Box::new(|_| say("The p95 crossed 1.5 s at 03:15 on 52 searches [S3].")),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(
            &model,
            &mut tb,
            &sink,
            &mut reg,
            diagnosis("why did the alarm fire?"),
        )
        .await
        .unwrap();
        assert_eq!(out.calls, [SEARCH_CODE, SEARCH_CODE, SEARCH_CODE, METRICS]);
        assert_eq!(out.used[2]["summary"], "Live evidence first");
    }

    /// A cut-off result is narrowed and read, never answered from in part.
    #[tokio::test]
    async fn a_cut_off_result_is_narrowed_before_the_answer() {
        let mut tb = DiagBox::new();
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("m1", METRICS, json!({"what": "all night", "big": true}))),
                Box::new(|b| {
                    assert!(last_result(b).contains("[cut off:"));
                    say("The p95 was high overnight [S1].")
                }),
                Box::new(|b| {
                    assert!(b["messages"].to_string().contains("was cut off"));
                    calls("m2", METRICS, json!({"what": "03:05-03:25"}))
                }),
                Box::new(|_| say("The p95 crossed 1.5 s at 03:15 on 52 searches [S2].")),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(
            &model,
            &mut tb,
            &sink,
            &mut reg,
            diagnosis("why did the alarm fire?"),
        )
        .await
        .unwrap();
        assert_eq!(out.calls, [METRICS, METRICS]);
        assert!(out.rechecked);
        assert!(out.fin.text.contains("03:15"));
    }

    /// A diagnosis that hedges runs the lookup that settles it.
    #[tokio::test]
    async fn a_hedged_diagnosis_runs_the_lookup_that_settles_it() {
        let mut tb = DiagBox::new();
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("m1", METRICS, json!({"what": "p95"}))),
                Box::new(|_| say("Probably one or two slow requests at night [S1].")),
                Box::new(|b| {
                    assert!(b["messages"]
                        .to_string()
                        .contains("break the metric down by path"));
                    calls("m2", METRICS, json!({"what": "by path"}))
                }),
                Box::new(|_| say("GET /search/suggest is slow all day [S2].")),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let out = run(
            &model,
            &mut tb,
            &sink,
            &mut reg,
            diagnosis("why did the alarm fire?"),
        )
        .await
        .unwrap();
        assert_eq!(out.calls, [METRICS, METRICS]);
        assert!(!common::chat_evidence::says_hedged(&out.fin.text));
    }

    #[derive(Default)]
    struct Kept(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl Background for Kept {
        async fn started(&self, holding: &str) {
            self.0.lock().unwrap().push(holding.to_string());
        }
    }

    /// Past the foreground the answer goes on: the asker is told once, the
    /// answer is kept as pending, and it still finishes with the conclusion.
    #[tokio::test]
    async fn past_the_foreground_the_answer_goes_on_and_finishes() {
        let mut tb = DiagBox::new();
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("m1", METRICS, json!({"what": "p95"}))),
                Box::new(|_| calls("m2", METRICS, json!({"what": "requests"}))),
                Box::new(|_| calls("l", LOGS, json!({"what": "window"}))),
                Box::new(|_| {
                    say("The suggest path is slow all day; in the quiet hours it sets the p95 [S1, S2, S3].")
                }),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let kept = Kept::default();
        let a = Ask {
            limits: Limits {
                foreground: std::time::Duration::ZERO,
                ..DIAGNOSIS_LIMITS
            },
            background: Some(&kept),
            ..diagnosis("why did the alarm fire?")
        };
        let out = run(&model, &mut tb, &sink, &mut reg, a).await.unwrap();
        assert_eq!(*kept.0.lock().unwrap(), [STILL_CHECKING]);
        assert_eq!(sink.kinds().iter().filter(|k| *k == "pending").count(), 1);
        assert_eq!(out.calls, [METRICS, METRICS, LOGS]);
        assert!(out.fin.text.starts_with("The suggest path is slow all day"));
    }

    /// Lookups that never come back in time: one search of the logs runs
    /// longer than the whole answer may.
    struct SlowBox {
        defs: Vec<Value>,
    }

    #[async_trait::async_trait]
    impl Toolbox for SlowBox {
        fn defs(&self) -> &[Value] {
            &self.defs
        }
        async fn call(
            &mut self,
            _reg: &mut Registry,
            _sink: &dyn Sink,
            _name: &str,
            _input: &Value,
        ) -> Called {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            Called::Done {
                text: "too late".into(),
                label: "logs".into(),
                summary: "Read".into(),
                is_error: false,
                kind: "data_sources".into(),
            }
        }
    }

    /// Short limits for the time tests: lookups stop at 150 ms, the answer
    /// at 1.5 s.
    fn short_limits() -> Limits {
        Limits {
            foreground: std::time::Duration::from_secs(60),
            ceiling: std::time::Duration::from_millis(150),
            hard_stop: std::time::Duration::from_millis(1_500),
            ..LIMITS
        }
    }

    /// A turn whose lookup would run past the answer's time: the lookup is
    /// stopped when the time for lookups runs out, the next turn is told to
    /// answer, and the answer comes in well before the hard stop.
    #[tokio::test]
    async fn a_lookup_that_would_overrun_is_stopped_and_the_answer_comes_in_time() {
        let mut tb = SlowBox {
            defs: vec![
                json!({"name": LOGS, "description": LOGS, "input_schema": {"type": "object"}}),
            ],
        };
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("l", LOGS, json!({"what": "03:05-03:25"}))),
                Box::new(|b| {
                    let r = last_result(b);
                    assert!(r.contains("time for lookups ran out"), "{r}");
                    assert!(b["messages"].to_string().contains(ANSWER_NOW));
                    say("The search p95 couldn't be read in time; the logs search didn't finish.")
                }),
            ],
            vec![],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let started = std::time::Instant::now();
        // The answer cites nothing (nothing came back), so it stands as written.
        let a = Ask {
            limits: short_limits(),
            uncited_ok: true,
            ..ask("why did the search alarm fire?")
        };
        let out = run(&model, &mut tb, &sink, &mut reg, a).await.unwrap();
        assert!(started.elapsed() < std::time::Duration::from_millis(1_500));
        assert_eq!(out.used[0]["summary"], "Out of time");
        assert!(out.fin.text.contains("didn't finish"), "{}", out.fin.text);
    }

    /// A model that never finishes its turn.
    struct StuckModel;

    #[async_trait::async_trait]
    impl Model for StuckModel {
        async fn turn(&self, _body: Value, _sink: &dyn Sink) -> Result<Turn, ModelDown> {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            Ok(Turn {
                content: vec![],
                stop: "end_turn".into(),
            })
        }
        async fn ask(&self, _body: Value) -> Option<String> {
            None
        }
        fn id(&self) -> &str {
            "test-model"
        }
        fn check_id(&self) -> &str {
            "test-model"
        }
    }

    /// A model turn that would run past the hard stop is cut there: the
    /// answer says it couldn't finish, in time to be kept.
    #[tokio::test]
    async fn a_model_turn_that_would_overrun_ends_at_the_hard_stop() {
        let mut tb = SlowBox { defs: vec![] };
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let started = std::time::Instant::now();
        let a = Ask {
            limits: short_limits(),
            ..ask("why did the search alarm fire?")
        };
        let out = run(&StuckModel, &mut tb, &sink, &mut reg, a).await.unwrap();
        let took = started.elapsed();
        assert!(took >= std::time::Duration::from_millis(1_400), "{took:?}");
        assert!(took < std::time::Duration::from_secs(5), "{took:?}");
        assert_eq!(out.fin.text, OUT_OF_TIME);
    }

    /// An answer that keeps saying it didn't check something is sent back
    /// a bounded number of times, then kept as written.
    #[tokio::test]
    async fn an_answer_that_keeps_saying_it_stopped_short_is_sent_back_only_so_often() {
        let mut tb = DiagBox::new();
        let short = "The p95 is high at 03:15 [S1]. I didn't get to check the logs.";
        let model = Scripted::new(
            vec![
                Box::new(|_| calls("m", METRICS, json!({"what": "p95"}))),
                Box::new(move |_| say(short)),
                Box::new(move |_| say(short)),
                Box::new(move |_| say(short)),
            ],
            vec![r#"{"hands_back": false}"#],
        );
        let sink = Recorder::default();
        let mut reg = Registry::default();
        let a = Ask {
            limits: Limits {
                retries: 0,
                ..LIMITS
            },
            ..ask("why did the search alarm fire?")
        };
        let out = run(&model, &mut tb, &sink, &mut reg, a).await.unwrap();
        assert_eq!(model.bodies.lock().unwrap().len(), 2 + FINISH_TRIES);
        assert!(out.fin.text.starts_with("The p95 is high"));
    }

    #[test]
    fn no_count_ends_an_answer_and_a_diagnosis_has_room_to_finish() {
        use common::chat_intent::Intent;
        // The ceiling is far past what a diagnosis takes, and the same for
        // every kind of question; a diagnosis gets one more send-back.
        // The answering turn has its own time after the lookups stop, and
        // the answer is kept with room to spare.
        const {
            assert!(LIMITS.turns >= 50 && LIMITS.tool_calls >= 100);
            assert!(LIMITS.ceiling.as_secs() > LIMITS.foreground.as_secs());
            assert!(LIMITS.hard_stop.as_secs() >= LIMITS.ceiling.as_secs() + 30);
            assert!(LIMITS.hard_stop.as_secs() + 30 <= FUNCTION_LIMIT.as_secs());
        }
        assert_eq!(limits_for(Intent::Diagnosis).retries, 2);
        assert_eq!(limits_for(Intent::Lookup).turns, LIMITS.turns);
        assert!(!ANSWER_NOW.contains("didn't get to"));
        assert!(!ANSWER_NOW.to_lowercase().contains("lookups"));
    }

    #[test]
    fn the_check_reads_json_even_with_words_around_it() {
        assert_eq!(
            read_check("Sure: {\"hands_back\": true, \"what\": \"paste the README\"}"),
            Some("paste the README".into())
        );
        assert_eq!(read_check("{\"hands_back\": false}"), None);
        assert_eq!(read_check("not json"), None);
        let b = check_body(
            "m",
            "q?",
            "a.",
            &[json!({"name": "github__read_file", "description": "Read a file"})],
        );
        assert!(b["system"]
            .as_str()
            .unwrap()
            .contains("github__read_file: Read a file"));
    }
}
